//! Shape conditions for MongoDB: a query filter (MQL), with one extension for rules that read another
//! collection:
//!
//! ```json
//! { "list_id": { "$inSelect": { "from": "members", "select": "list_id", "where": { "user_id": "$1" } } } }
//! ```
//!
//! "todos whose `list_id` is the `list_id` of a `members` document with `user_id` = $1". A string `"$n"`
//! anywhere in the filter is the request's `params[n]`; Extended JSON gives other types (`{"$oid": "$1"}`).
//!
//! Filters are evaluated here when they use the part of MQL whose meaning is simple to reproduce: `$eq`, `$ne`,
//! `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$not`, `$and`, `$or`, `$nor`, dotted paths through
//! subdocuments and arrays, on numbers, strings, booleans, dates, ObjectIds and null. Anything else (`$regex`,
//! `$expr`, `$elemMatch`, document equality, ordering of strings in a collection with a collation) is left to
//! MongoDB, which evaluates the change's own document with `$documents`.

use std::cmp::Ordering;
use std::collections::HashMap;

use anyhow::{bail, Context, Result};
use mongodb::bson::{doc, Bson, Document};
use serde_json::Value;

/// A rule's subquery: the values of `select` in the documents of `from` that match `where_`.
#[derive(Debug, Clone, PartialEq)]
pub struct Select {
    pub from: String,
    pub select: String,
    pub where_: Document,
}

/// The filter of a request with its params in it, as a document.
pub fn parse(text: &str, params: &[String]) -> Result<Document> {
    if text.trim().is_empty() {
        return Ok(Document::new());
    }
    let mut v: Value = serde_json::from_str(text).context("where must be a JSON query filter for a MongoDB collection")?;
    substitute(&mut v, params)?;
    let Value::Object(_) = v else { bail!("where must be a JSON object") };
    match Bson::try_from(v).context("where is not valid Extended JSON")? {
        Bson::Document(d) => {
            check(&d)?;
            Ok(d)
        }
        _ => bail!("where must be a JSON object"),
    }
}

/// The canonical text of a filter: the same filter always has the same text.
pub fn canonical(d: &Document) -> String {
    Bson::Document(d.clone()).into_canonical_extjson().to_string()
}

/// A filter from its canonical text.
pub fn from_canonical(text: &str) -> Result<Document> {
    if text.is_empty() {
        return Ok(Document::new());
    }
    let v: Value = serde_json::from_str(text)?;
    match Bson::try_from(v)? {
        Bson::Document(d) => Ok(d),
        _ => bail!("not a filter"),
    }
}

fn substitute(v: &mut Value, params: &[String]) -> Result<()> {
    match v {
        Value::String(s) => {
            if let Some(n) = s.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()) {
                let p = params
                    .get(n.wrapping_sub(1))
                    .with_context(|| format!("where uses ${n}, and there is no params[{n}]"))?;
                *s = p.clone();
            }
        }
        Value::Array(a) => a.iter_mut().try_for_each(|x| substitute(x, params))?,
        Value::Object(o) => o.values_mut().try_for_each(|x| substitute(x, params))?,
        _ => {}
    }
    Ok(())
}

/// Rejects what can't run anywhere: `$where` (JavaScript) and misplaced `$inSelect`.
fn check(d: &Document) -> Result<()> {
    for (k, v) in d {
        match k.as_str() {
            "$where" | "$function" | "$accumulator" => bail!("{k} is not allowed in a shape's filter"),
            "$and" | "$or" | "$nor" => {
                let Bson::Array(a) = v else { bail!("{k} takes a list of filters") };
                for x in a {
                    let Bson::Document(x) = x else { bail!("{k} takes a list of filters") };
                    check(x)?;
                }
            }
            _ if k.starts_with('$') => {
                if contains_in_select(v) {
                    bail!("$inSelect can only be a field's condition, as {{\"field\": {{\"$inSelect\": ...}}}}");
                }
            }
            _ => {
                if let Bson::Document(ops) = v {
                    if let Some(s) = ops.get("$inSelect") {
                        if ops.len() != 1 {
                            bail!("$inSelect must be the field's only condition (use $and for more)");
                        }
                        select_of(s)?;
                    } else if ops.values().any(contains_in_select) {
                        bail!("$inSelect can only be a field's condition, as {{\"field\": {{\"$inSelect\": ...}}}}");
                    }
                }
            }
        }
    }
    Ok(())
}

fn contains_in_select(v: &Bson) -> bool {
    match v {
        Bson::Document(d) => d.iter().any(|(k, v)| k == "$inSelect" || contains_in_select(v)),
        Bson::Array(a) => a.iter().any(contains_in_select),
        _ => false,
    }
}

fn select_of(v: &Bson) -> Result<Select> {
    let Bson::Document(s) = v else {
        bail!("$inSelect takes {{from, select, where}}")
    };
    let from = s.get_str("from").context("$inSelect needs from (a collection)")?.to_owned();
    let select = s.get_str("select").context("$inSelect needs select (a field of from)")?.to_owned();
    let where_ = match s.get("where") {
        None => Document::new(),
        Some(Bson::Document(w)) => w.clone(),
        Some(_) => bail!("$inSelect's where must be a filter"),
    };
    if contains_in_select(&Bson::Document(where_.clone())) {
        bail!("$inSelect can't be nested in another $inSelect");
    }
    Ok(Select { from, select, where_ })
}

/// The subqueries of a filter, in order of appearance (their index is how `Filter` refers to them).
pub fn selects(d: &Document) -> Vec<Select> {
    let mut out = vec![];
    visit_selects(d, &mut |_, s| out.push(s.clone()));
    out
}

/// For each subquery, in the order of `selects`: whether the filter only matches more documents as the subquery
/// gives more values (it isn't under a `$nor`). Such a subquery's values can be split into parts, and the
/// documents matched with each part joined.
pub fn select_grows(d: &Document) -> Vec<bool> {
    let mut out = vec![];
    grows_in(d, true, &mut out);
    out
}

fn grows_in(d: &Document, positive: bool, out: &mut Vec<bool>) {
    for (k, v) in d {
        match (k.as_str(), v) {
            ("$and" | "$or" | "$nor", Bson::Array(a)) => {
                for x in a {
                    if let Bson::Document(x) = x {
                        grows_in(x, positive && k != "$nor", out);
                    }
                }
            }
            (k, Bson::Document(ops)) if !k.starts_with('$') && ops.contains_key("$inSelect") => out.push(positive),
            _ => {}
        }
    }
}

fn visit_selects(d: &Document, f: &mut impl FnMut(&str, &Select)) {
    for (k, v) in d {
        match (k.as_str(), v) {
            ("$and" | "$or" | "$nor", Bson::Array(a)) => {
                for x in a {
                    if let Bson::Document(x) = x {
                        visit_selects(x, f);
                    }
                }
            }
            (k, Bson::Document(ops)) if !k.starts_with('$') => {
                if let Some(Ok(s)) = ops.get("$inSelect").map(select_of) {
                    f(k, &s);
                }
            }
            _ => {}
        }
    }
}

/// The filter with each subquery replaced: by `$in` of the given values (a first load), or by what `f` returns.
pub fn replace_selects(d: &Document, f: &mut impl FnMut(usize, &str, &Select) -> Document) -> Document {
    let mut n = 0;
    replace_in(d, &mut n, f)
}

fn replace_in(d: &Document, n: &mut usize, f: &mut impl FnMut(usize, &str, &Select) -> Document) -> Document {
    let mut out = Document::new();
    let mut extra: Vec<Bson> = vec![];
    for (k, v) in d {
        match (k.as_str(), v) {
            ("$and" | "$or" | "$nor", Bson::Array(a)) => {
                let a = a
                    .iter()
                    .map(|x| match x {
                        Bson::Document(x) => Bson::Document(replace_in(x, n, f)),
                        x => x.clone(),
                    })
                    .collect();
                out.insert(k, Bson::Array(a));
            }
            (k, Bson::Document(ops)) if !k.starts_with('$') && ops.contains_key("$inSelect") => {
                let s = select_of(ops.get("$inSelect").unwrap()).expect("checked by parse");
                extra.push(Bson::Document(f(*n, k, &s)));
                *n += 1;
            }
            _ => {
                out.insert(k, v.clone());
            }
        }
    }
    if !extra.is_empty() {
        if out.is_empty() && extra.len() == 1 {
            return match extra.pop() {
                Some(Bson::Document(d)) => d,
                _ => unreachable!(),
            };
        }
        let mut all = vec![Bson::Document(out)];
        all.extend(extra);
        return doc! { "$and": all };
    }
    out
}

// ---- evaluation ----

/// A comparable, hashable form of a value, with MongoDB's equality: numbers of any type are equal by value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    Null,
    Bool(bool),
    Int(i64),
    /// The bits of a float that isn't a whole number.
    Float(u64),
    Str(String),
    Oid([u8; 12]),
    Date(i64),
    /// Anything else, by its canonical Extended JSON.
    Other(String),
}

impl Key {
    /// A hash of the key, for routing changes to the shapes that want their values.
    pub fn hash64(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        self.hash(&mut h);
        h.finish()
    }

    pub fn of(v: &Bson) -> Key {
        match v {
            Bson::Null | Bson::Undefined => Key::Null,
            Bson::Boolean(b) => Key::Bool(*b),
            Bson::Int32(i) => Key::Int(*i as i64),
            Bson::Int64(i) => Key::Int(*i),
            Bson::Double(f) => {
                if f.fract() == 0.0 && f.abs() < 9.0e15 {
                    Key::Int(*f as i64)
                } else {
                    Key::Float(f.to_bits())
                }
            }
            Bson::String(s) => Key::Str(s.clone()),
            Bson::ObjectId(o) => Key::Oid(o.bytes()),
            Bson::DateTime(d) => Key::Date(d.timestamp_millis()),
            other => Key::Other(other.clone().into_canonical_extjson().to_string()),
        }
    }
}

#[derive(Debug, Clone)]
enum Op {
    Eq(Bson),
    Ne(Bson),
    Cmp(Ordering, bool, Bson),
    In(Vec<Bson>),
    Nin(Vec<Bson>),
    Exists(bool),
    Not(Vec<Op>),
    InSelect(usize),
}

#[derive(Debug, Clone)]
enum Node {
    And(Vec<Node>),
    Or(Vec<Node>),
    Nor(Vec<Node>),
    Field(Vec<String>, Vec<Op>),
}

/// A filter compiled for evaluation here.
#[derive(Debug, Clone)]
pub struct Filter(Node);

/// Says whether a subquery's values contain a key.
pub trait Sets {
    fn contains(&self, select: usize, key: &Key) -> bool;
}

/// For filters without subqueries.
pub struct NoSets;

impl Sets for NoSets {
    fn contains(&self, _: usize, _: &Key) -> bool {
        false
    }
}

impl Filter {
    /// Compiles `d`, or `None` when MongoDB must evaluate it. `ordered_strings`: string comparisons mean byte
    /// order (the collection has no collation).
    pub fn compile(d: &Document, ordered_strings: bool) -> Option<Filter> {
        let mut n = 0;
        compile_doc(d, ordered_strings, &mut n).map(Filter)
    }

    pub fn matches(&self, d: &Document, sets: &dyn Sets) -> bool {
        eval(&self.0, d, sets)
    }
}

fn compile_doc(d: &Document, strings: bool, n: &mut usize) -> Option<Node> {
    let mut all = vec![];
    for (k, v) in d {
        match k.as_str() {
            "$and" | "$or" | "$nor" => {
                let Bson::Array(a) = v else { return None };
                let mut parts = vec![];
                for x in a {
                    let Bson::Document(x) = x else { return None };
                    parts.push(compile_doc(x, strings, n)?);
                }
                all.push(match k.as_str() {
                    "$and" => Node::And(parts),
                    "$or" => Node::Or(parts),
                    _ => Node::Nor(parts),
                });
            }
            k if k.starts_with('$') => return None,
            k => {
                let path: Vec<String> = k.split('.').map(str::to_owned).collect();
                // A numeric part (`tags.0`) indexes into an array: left to MongoDB.
                if path.iter().any(|p| p.is_empty() || p.bytes().all(|b| b.is_ascii_digit())) {
                    return None;
                }
                let ops = match v {
                    Bson::Document(ops) if ops.keys().next().is_some_and(|k| k.starts_with('$')) => compile_ops(ops, strings, n)?,
                    v => vec![Op::Eq(scalar(v)?.clone())],
                };
                all.push(Node::Field(path, ops));
            }
        }
    }
    Some(Node::And(all))
}

/// A value whose equality is simple: not a document, an array or a regex.
fn scalar(v: &Bson) -> Option<&Bson> {
    match v {
        Bson::Null | Bson::Boolean(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::String(_) | Bson::ObjectId(_) | Bson::DateTime(_) => Some(v),
        _ => None,
    }
}

fn compile_ops(ops: &Document, strings: bool, n: &mut usize) -> Option<Vec<Op>> {
    let mut out = vec![];
    for (k, v) in ops {
        out.push(match k.as_str() {
            "$eq" => Op::Eq(scalar(v)?.clone()),
            "$ne" => Op::Ne(scalar(v)?.clone()),
            "$gt" | "$gte" | "$lt" | "$lte" => {
                let v = scalar(v)?;
                if matches!(v, Bson::Null) || (matches!(v, Bson::String(_)) && !strings) {
                    return None;
                }
                let (ord, eq) = match k.as_str() {
                    "$gt" => (Ordering::Greater, false),
                    "$gte" => (Ordering::Greater, true),
                    "$lt" => (Ordering::Less, false),
                    _ => (Ordering::Less, true),
                };
                Op::Cmp(ord, eq, v.clone())
            }
            "$in" | "$nin" => {
                let Bson::Array(a) = v else { return None };
                let vs = a.iter().map(|x| scalar(x).cloned()).collect::<Option<Vec<_>>>()?;
                if k == "$in" {
                    Op::In(vs)
                } else {
                    Op::Nin(vs)
                }
            }
            "$exists" => Op::Exists(match v {
                Bson::Boolean(b) => *b,
                Bson::Int32(i) => *i != 0,
                Bson::Int64(i) => *i != 0,
                _ => return None,
            }),
            "$not" => {
                let Bson::Document(inner) = v else { return None };
                Op::Not(compile_ops(inner, strings, n)?)
            }
            "$inSelect" => {
                *n += 1;
                Op::InSelect(*n - 1)
            }
            _ => return None,
        });
    }
    Some(out)
}

fn eval(node: &Node, d: &Document, sets: &dyn Sets) -> bool {
    match node {
        Node::And(xs) => xs.iter().all(|x| eval(x, d, sets)),
        Node::Or(xs) => xs.iter().any(|x| eval(x, d, sets)),
        Node::Nor(xs) => !xs.iter().any(|x| eval(x, d, sets)),
        Node::Field(path, ops) => {
            let mut vals = vec![];
            let found = collect(d, path, &mut vals);
            ops.iter().all(|op| op_matches(op, found, &vals, sets))
        }
    }
}

/// The values at `path`, through arrays of subdocuments. Says whether the field exists anywhere.
fn collect<'a>(d: &'a Document, path: &[String], out: &mut Vec<&'a Bson>) -> bool {
    let Some(v) = d.get(&path[0]) else { return false };
    if path.len() == 1 {
        out.push(v);
        return true;
    }
    match v {
        Bson::Document(sub) => collect(sub, &path[1..], out),
        Bson::Array(a) => {
            let mut any = false;
            for x in a {
                if let Bson::Document(sub) = x {
                    any |= collect(sub, &path[1..], out);
                }
            }
            any
        }
        _ => false,
    }
}

/// The values a condition looks at: each value, and the elements of each array.
fn each<'a>(vals: &'a [&'a Bson]) -> impl Iterator<Item = &'a Bson> {
    vals.iter().flat_map(|v| match v {
        Bson::Array(a) => a.iter().collect::<Vec<_>>(),
        v => vec![*v],
    })
}

fn eq(a: &Bson, b: &Bson) -> bool {
    Key::of(a) == Key::of(b)
}

fn op_matches(op: &Op, found: bool, vals: &[&Bson], sets: &dyn Sets) -> bool {
    match op {
        Op::Eq(Bson::Null) => !found || each(vals).any(|v| matches!(v, Bson::Null | Bson::Undefined)),
        Op::Eq(x) => each(vals).any(|v| eq(v, x)),
        Op::Ne(x) => !op_matches(&Op::Eq(x.clone()), found, vals, sets),
        Op::In(xs) => xs.iter().any(|x| op_matches(&Op::Eq(x.clone()), found, vals, sets)),
        Op::Nin(xs) => !op_matches(&Op::In(xs.clone()), found, vals, sets),
        Op::Exists(want) => found == *want,
        Op::Not(ops) => !ops.iter().all(|o| op_matches(o, found, vals, sets)),
        Op::Cmp(ord, or_eq, x) => each(vals).any(|v| match compare(v, x) {
            Some(Ordering::Equal) => *or_eq,
            Some(o) => o == *ord,
            None => false,
        }),
        Op::InSelect(i) => {
            if !found {
                return false;
            }
            each(vals).any(|v| !matches!(v, Bson::Null) && sets.contains(*i, &Key::of(v)))
        }
    }
}

fn number(v: &Bson) -> Option<f64> {
    match v {
        Bson::Int32(i) => Some(*i as f64),
        Bson::Int64(i) => Some(*i as f64),
        Bson::Double(f) => Some(*f),
        _ => None,
    }
}

/// Compares values of the same kind (MongoDB's comparison operators only match within one).
fn compare(a: &Bson, b: &Bson) -> Option<Ordering> {
    if let (Some(x), Some(y)) = (number(a), number(b)) {
        // Large int64s compare exactly.
        if let (Bson::Int64(x), Bson::Int64(y)) = (a, b) {
            return Some(x.cmp(y));
        }
        return x.partial_cmp(&y);
    }
    match (a, b) {
        (Bson::String(x), Bson::String(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        (Bson::Boolean(x), Bson::Boolean(y)) => Some(x.cmp(y)),
        (Bson::DateTime(x), Bson::DateTime(y)) => Some(x.cmp(y)),
        (Bson::ObjectId(x), Bson::ObjectId(y)) => Some(x.bytes().cmp(&y.bytes())),
        _ => None,
    }
}

/// The values a subquery reads from one of its documents: the `select` field, each element of an array.
/// Null and missing values are left out, as SQL's `in (select ...)` never matches null.
pub fn selected(d: &Document, select: &str) -> Vec<Bson> {
    let path: Vec<String> = select.split('.').map(str::to_owned).collect();
    let mut vals = vec![];
    collect(d, &path, &mut vals);
    each(&vals).filter(|v| !matches!(v, Bson::Null | Bson::Undefined)).cloned().collect()
}

/// Counted values of each subquery of a rule: a value stays while any document gives it.
#[derive(Debug, Clone, Default)]
pub struct Counted(pub Vec<HashMap<Key, (u32, Bson)>>);

impl Sets for Counted {
    fn contains(&self, select: usize, key: &Key) -> bool {
        self.0.get(select).is_some_and(|m| m.contains_key(key))
    }
}

impl Counted {
    /// Adds (`add`) or removes the values `vals` of subquery `i`. Returns the values that appeared or went.
    pub fn apply(&mut self, i: usize, vals: Vec<Bson>, add: bool) -> Vec<(Bson, bool)> {
        let m = &mut self.0[i];
        let mut flips = vec![];
        for v in vals {
            let k = Key::of(&v);
            if add {
                let e = m.entry(k).or_insert((0, v.clone()));
                e.0 += 1;
                if e.0 == 1 {
                    flips.push((v, true));
                }
            } else if let Some(e) = m.get_mut(&k) {
                e.0 -= 1;
                if e.0 == 0 {
                    m.remove(&k);
                    flips.push((v, false));
                }
            }
        }
        flips
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::oid::ObjectId;

    fn f(s: &str) -> Filter {
        Filter::compile(&parse(s, &["ann".into(), "3".into()]).unwrap(), true).expect("compiles")
    }

    #[test]
    fn subqueries_under_nor_dont_grow() {
        let sel = |f: &str| doc! { "$inSelect": { "from": f, "select": "id", "where": {} } };
        let d = doc! { "a": sel("x"), "$or": [{ "b": sel("y") }], "$nor": [{ "c": sel("z") }] };
        assert_eq!(selects(&d).iter().map(|s| s.from.clone()).collect::<Vec<_>>(), ["x", "y", "z"]);
        assert_eq!(select_grows(&d), [true, true, false]);
    }

    #[test]
    fn equality_and_arrays() {
        let d = doc! { "owner": "ann", "n": 3, "tags": ["a", "b"], "sub": { "x": 1.0 }, "items": [{ "k": 1 }, { "k": 2 }] };
        assert!(f(r#"{"owner": "$1"}"#).matches(&d, &NoSets));
        assert!(!f(r#"{"owner": "bob"}"#).matches(&d, &NoSets));
        assert!(f(r#"{"n": 3.0}"#).matches(&d, &NoSets));
        assert!(f(r#"{"tags": "b"}"#).matches(&d, &NoSets));
        assert!(f(r#"{"sub.x": 1}"#).matches(&d, &NoSets));
        assert!(f(r#"{"items.k": 2}"#).matches(&d, &NoSets));
        assert!(f(r#"{"missing": null}"#).matches(&d, &NoSets));
        assert!(!f(r#"{"owner": null}"#).matches(&d, &NoSets));
        assert!(f(r#"{"tags": {"$ne": "z"}}"#).matches(&d, &NoSets));
        assert!(!f(r#"{"tags": {"$ne": "a"}}"#).matches(&d, &NoSets));
        assert!(f(r#"{"tags": {"$in": ["z", "a"]}}"#).matches(&d, &NoSets));
        assert!(f(r#"{"tags": {"$nin": ["z"]}}"#).matches(&d, &NoSets));
    }

    #[test]
    fn comparisons_and_logic() {
        let d = doc! { "n": 3, "s": "m", "when": mongodb::bson::DateTime::from_millis(1000) };
        assert!(f(r#"{"n": {"$gt": 2, "$lte": 3}}"#).matches(&d, &NoSets));
        assert!(!f(r#"{"n": {"$gt": 3}}"#).matches(&d, &NoSets));
        // Different kinds don't compare.
        assert!(!f(r#"{"s": {"$gt": 1}}"#).matches(&d, &NoSets));
        assert!(f(r#"{"s": {"$gte": "a"}}"#).matches(&d, &NoSets));
        assert!(f(r#"{"when": {"$lt": {"$date": {"$numberLong": "2000"}}}}"#).matches(&d, &NoSets));
        assert!(f(r#"{"$or": [{"n": 1}, {"s": "m"}]}"#).matches(&d, &NoSets));
        assert!(f(r#"{"$nor": [{"n": 1}]}"#).matches(&d, &NoSets));
        assert!(f(r#"{"n": {"$not": {"$gt": 5}}}"#).matches(&d, &NoSets));
        assert!(f(r#"{"n": {"$exists": true}, "x": {"$exists": false}}"#).matches(&d, &NoSets));
    }

    #[test]
    fn params_and_types() {
        let id = ObjectId::new();
        let d = parse(r#"{"_id": {"$oid": "$1"}}"#, &[id.to_hex()]).unwrap();
        let c = Filter::compile(&d, true).unwrap();
        assert!(c.matches(&doc! { "_id": id }, &NoSets));
        assert!(!c.matches(&doc! { "_id": id.to_hex() }, &NoSets));
        assert!(parse(r#"{"a": "$2"}"#, &["x".into()]).is_err());
    }

    #[test]
    fn left_to_mongodb() {
        let p = |s: &str| parse(s, &[]).unwrap();
        assert!(Filter::compile(&p(r#"{"a": {"$regex": "x"}}"#), true).is_none());
        assert!(Filter::compile(&p(r#"{"a": {"b": 1}}"#), true).is_none());
        assert!(Filter::compile(&p(r#"{"$expr": {"$gt": ["$a", 1]}}"#), true).is_none());
        assert!(Filter::compile(&p(r#"{"a.0": 1}"#), true).is_none());
        assert!(Filter::compile(&p(r#"{"a": {"$gt": "x"}}"#), false).is_none());
        assert!(parse(r#"{"$where": "true"}"#, &[]).is_err());
    }

    #[test]
    fn subqueries() {
        let text = r#"{"done": false, "list_id": {"$inSelect": {"from": "members", "select": "list_id", "where": {"user_id": "$1"}}}}"#;
        let d = parse(text, &["ann".into()]).unwrap();
        let s = selects(&d);
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].from, "members");
        assert_eq!(s[0].where_, doc! { "user_id": "ann" });
        let c = Filter::compile(&d, true).unwrap();
        let mut sets = Counted(vec![HashMap::new()]);
        let todo = doc! { "done": false, "list_id": 7 };
        assert!(!c.matches(&todo, &sets));
        assert_eq!(sets.apply(0, vec![Bson::Int32(7)], true), vec![(Bson::Int32(7), true)]);
        assert!(c.matches(&todo, &sets));
        assert!(sets.apply(0, vec![Bson::Int64(7)], true).is_empty());
        assert!(sets.apply(0, vec![Bson::Int32(7)], false).is_empty());
        assert!(c.matches(&todo, &sets));
        assert_eq!(sets.apply(0, vec![Bson::Int32(7)], false).len(), 1);
        assert!(!c.matches(&todo, &sets));
        let replaced = replace_selects(&d, &mut |_, field, _| doc! { field: { "$in": [7] } });
        assert_eq!(replaced, doc! { "$and": [{ "done": false }, { "list_id": { "$in": [7] } }] });
        assert!(parse(r#"{"$or": [{"a": {"$not": {"$inSelect": {"from": "m", "select": "x"}}}}]}"#, &[]).is_err());
    }
}
