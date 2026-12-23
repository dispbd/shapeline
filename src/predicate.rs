//! Shape conditions evaluated in the service, without a round trip to Postgres.
//!
//! Only a small, safe part of SQL is compiled: `and`, `or`, `not`, parentheses, `=`, `<>`, `<`, `<=`, `>`, `>=`,
//! `in (...)`, `is [not] null`, `true` and `false`, on columns whose comparison means the same here as in Postgres
//! (integers, floats, booleans, and equality on text and uuid). Anything else (a subquery, a function, text
//! ordering, which depends on the collation, equality under a nondeterministic collation, a literal Postgres
//! would reject) returns `None`, and the caller lets Postgres evaluate the condition.
//!
//! A test checks this against Postgres on random rows and conditions (`against_postgres`, with PG_URL).

use std::cmp::Ordering;
use std::collections::HashMap;

use serde_json::Value;

use crate::engine::Row;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// int2, int4, int8: a quoted literal outside the range is an error in Postgres.
    Int {
        min: i128,
        max: i128,
    },
    /// float4 (`f4`) and float8. A float4 is compared as Postgres does: a quoted literal is read as float4, and
    /// an unquoted one (a numeric) makes Postgres compare as float8.
    Float {
        f4: bool,
    },
    Bool,
    /// Equality only: text, varchar, uuid (compared lowercase).
    Text {
        uuid: bool,
    },
}

impl Kind {
    fn of(type_oid: u32) -> Option<Kind> {
        Some(match type_oid {
            21 => Kind::Int {
                min: i16::MIN.into(),
                max: i16::MAX.into(),
            },
            23 => Kind::Int {
                min: i32::MIN.into(),
                max: i32::MAX.into(),
            },
            20 => Kind::Int {
                min: i64::MIN.into(),
                max: i64::MAX.into(),
            },
            700 => Kind::Float { f4: true },
            701 => Kind::Float { f4: false },
            16 => Kind::Bool,
            25 | 1043 => Kind::Text { uuid: false },
            2950 => Kind::Text { uuid: true },
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, PartialEq)]
enum Lit {
    Int(i128),
    Float(f64),
    Bool(bool),
    Text(String),
}

#[derive(Debug)]
enum Expr {
    Const(bool),
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    Cmp { col: String, kind: Kind, op: CmpOp, lit: Lit },
    IsNull { col: String, negated: bool },
    In { col: String, kind: Kind, list: Vec<Lit>, negated: bool },
}

/// A compiled condition.
#[derive(Debug)]
pub struct Predicate(Expr);

impl Predicate {
    /// Whether `row` matches; SQL's unknown (a comparison with null) doesn't.
    pub fn matches(&self, row: &Row) -> bool {
        eval(&self.0, row) == Some(true)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Word(String),
    Str(String),
    Num(String),
    Op(&'static str),
    LParen,
    RParen,
    Comma,
}

fn tokenize(sql: &str) -> Option<Vec<Tok>> {
    let c: Vec<char> = sql.chars().collect();
    let mut out = vec![];
    let mut i = 0;
    while i < c.len() {
        let ch = c[i];
        match ch {
            ' ' | '\t' | '\n' | '\r' => i += 1,
            '(' => (out.push(Tok::LParen), i += 1).1,
            ')' => (out.push(Tok::RParen), i += 1).1,
            ',' => (out.push(Tok::Comma), i += 1).1,
            '\'' | '"' => {
                let mut s = String::new();
                i += 1;
                loop {
                    let x = *c.get(i)?;
                    if x == ch {
                        if c.get(i + 1) == Some(&ch) {
                            s.push(ch);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    s.push(x);
                    i += 1;
                }
                out.push(if ch == '"' { Tok::Ident(s) } else { Tok::Str(s) });
            }
            '=' => (out.push(Tok::Op("=")), i += 1).1,
            '<' | '>' | '!' => {
                let (op, len) = match (ch, c.get(i + 1)) {
                    ('<', Some('>')) | ('!', Some('=')) => ("<>", 2),
                    ('<', Some('=')) => ("<=", 2),
                    ('>', Some('=')) => (">=", 2),
                    ('<', _) => ("<", 1),
                    ('>', _) => (">", 1),
                    _ => return None,
                };
                i += len;
                out.push(Tok::Op(op));
            }
            '-' | '0'..='9' | '.' => {
                let start = i;
                i += 1;
                while i < c.len() && (c[i].is_ascii_digit() || c[i] == '.' || c[i] == 'e' || c[i] == 'E') {
                    i += 1;
                }
                out.push(Tok::Num(c[start..i].iter().collect()));
            }
            x if x.is_alphabetic() || x == '_' => {
                let start = i;
                while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_') {
                    i += 1;
                }
                // `E'...'` and other prefixed strings, `x::type` casts and the like are left to Postgres.
                if c.get(i) == Some(&'\'') {
                    return None;
                }
                let w: String = c[start..i].iter().collect::<String>().to_lowercase();
                out.push(match w.as_str() {
                    "and" | "or" | "not" | "is" | "null" | "in" | "true" | "false" => Tok::Word(w),
                    _ => Tok::Ident(w),
                });
            }
            _ => return None,
        }
    }
    Some(out)
}

struct Parser<'a> {
    t: Vec<Tok>,
    at: usize,
    types: &'a HashMap<String, u32>,
}

impl Parser<'_> {
    fn peek(&self) -> Option<&Tok> {
        self.t.get(self.at)
    }
    fn next(&mut self) -> Option<Tok> {
        let t = self.t.get(self.at).cloned();
        self.at += 1;
        t
    }
    fn word(&mut self, w: &str) -> bool {
        if self.peek() == Some(&Tok::Word(w.into())) {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn or(&mut self) -> Option<Expr> {
        let mut xs = vec![self.and()?];
        while self.word("or") {
            xs.push(self.and()?);
        }
        Some(if xs.len() == 1 { xs.pop()? } else { Expr::Or(xs) })
    }
    fn and(&mut self) -> Option<Expr> {
        let mut xs = vec![self.unary()?];
        while self.word("and") {
            xs.push(self.unary()?);
        }
        Some(if xs.len() == 1 { xs.pop()? } else { Expr::And(xs) })
    }
    fn unary(&mut self) -> Option<Expr> {
        if self.word("not") {
            return Some(Expr::Not(Box::new(self.unary()?)));
        }
        match self.next()? {
            Tok::LParen => {
                let e = self.or()?;
                (self.next()? == Tok::RParen).then_some(e)
            }
            Tok::Word(w) if w == "true" => Some(Expr::Const(true)),
            Tok::Word(w) if w == "false" => Some(Expr::Const(false)),
            Tok::Ident(col) => self.condition(col),
            _ => None,
        }
    }
    fn condition(&mut self, col: String) -> Option<Expr> {
        let kind = self.types.get(&col).copied().and_then(Kind::of);
        if self.word("is") {
            let negated = self.word("not");
            return self.word("null").then_some(Expr::IsNull { col, negated });
        }
        let kind = kind?;
        let negated = self.word("not");
        if self.word("in") {
            if self.next()? != Tok::LParen {
                return None;
            }
            let mut items = vec![];
            loop {
                items.push(self.next()?);
                match self.next()? {
                    Tok::Comma => continue,
                    Tok::RParen => break,
                    _ => return None,
                }
            }
            // Postgres compares an `in` list at the common type of the column and its items: an unquoted integer
            // wider than the column widens it (and the range of its quoted items), and a float4 column reads
            // every item as float4. A list of one is `=` to Postgres.
            let kind = match kind {
                Kind::Int { mut min, mut max } => {
                    for t in &items {
                        if let Tok::Num(n) = t {
                            let v: i128 = n.parse().ok()?;
                            let (lo, hi): (i128, i128) = if i32::try_from(v).is_ok() {
                                (i32::MIN.into(), i32::MAX.into())
                            } else if i64::try_from(v).is_ok() {
                                (i64::MIN.into(), i64::MAX.into())
                            } else {
                                return None;
                            };
                            (min, max) = (min.min(lo), max.max(hi));
                        }
                    }
                    Kind::Int { min, max }
                }
                k => k,
            };
            let many = items.len() > 1;
            let list = items.into_iter().map(|t| literal(kind, t, many)).collect::<Option<Vec<_>>>()?;
            return Some(Expr::In { col, kind, list, negated });
        }
        if negated {
            return None;
        }
        let op = match self.next()? {
            Tok::Op("=") => CmpOp::Eq,
            Tok::Op("<>") => CmpOp::Ne,
            Tok::Op("<") => CmpOp::Lt,
            Tok::Op("<=") => CmpOp::Le,
            Tok::Op(">") => CmpOp::Gt,
            Tok::Op(">=") => CmpOp::Ge,
            _ => return None,
        };
        // Ordering text depends on the collation, and booleans are rarely ordered: Postgres decides those.
        if !matches!(op, CmpOp::Eq | CmpOp::Ne) && matches!(kind, Kind::Text { .. } | Kind::Bool) {
            return None;
        }
        let lit = literal(kind, self.next()?, false)?;
        Some(Expr::Cmp { col, kind, op, lit })
    }
}

/// A literal for a column of `kind`, read as Postgres reads an untyped literal (quoted) or a numeric constant
/// (unquoted) for that column, alone or in an `in` list of several (whose items take the column's type, see
/// `condition`);
/// `None` where Postgres would read it differently or reject it.
fn literal(kind: Kind, t: Tok, in_list: bool) -> Option<Lit> {
    let (s, quoted) = match t {
        Tok::Str(s) => (s, true),
        Tok::Num(s) => (s, false),
        _ => return None,
    };
    let trimmed = s.trim();
    match kind {
        Kind::Int { min, max } => {
            let v: i128 = trimmed.parse().ok()?;
            // Unquoted, a number out of the column's range is a wider integer, compared as such.
            (!quoted || (min..=max).contains(&v)).then_some(Lit::Int(v))
        }
        // Alone, an unquoted number is a numeric, and Postgres compares a float4 column with it as float8.
        Kind::Float { f4 } => float(trimmed, f4 && (quoted || in_list), quoted).map(Lit::Float),
        // `"done" = 1` is an error in Postgres (boolean = integer).
        Kind::Bool if !quoted => None,
        Kind::Bool => match trimmed.to_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Some(Lit::Bool(true)),
            "f" | "false" | "n" | "no" | "off" | "0" => Some(Lit::Bool(false)),
            _ => None,
        },
        // `"title" = 1` is an error in Postgres (text = integer); leave it to Postgres to say so.
        Kind::Text { .. } if !quoted => None,
        Kind::Text { uuid: true } => uuid(&s).map(Lit::Text),
        Kind::Text { uuid: false } => Some(Lit::Text(s)),
    }
}

/// A float as Postgres reads it: as float4 when `f4`, with `NaN` and the infinities only when `special` (a quoted
/// literal), and `None` for what Postgres rejects (out of range, underflow to zero) or might read otherwise.
fn float(s: &str, f4: bool, special: bool) -> Option<f64> {
    let lower = s.to_lowercase();
    if matches!(lower.as_str(), "nan" | "infinity" | "+infinity" | "-infinity" | "inf" | "+inf" | "-inf") {
        return special.then(|| lower.parse().ok()).flatten();
    }
    let v = if f4 { s.parse::<f32>().ok()? as f64 } else { s.parse::<f64>().ok()? };
    let mantissa = s.split(['e', 'E']).next().unwrap_or("");
    let underflow = v == 0.0 && mantissa.bytes().any(|c| matches!(c, b'1'..=b'9'));
    (v.is_finite() && !underflow).then_some(v)
}

/// A uuid literal in the forms Postgres accepts (optional braces around it, a hyphen after any group of four
/// digits), in its canonical lowercase form.
fn uuid(s: &str) -> Option<String> {
    let body = match s.strip_prefix('{') {
        Some(rest) => rest.strip_suffix('}')?,
        None => s,
    };
    let b = body.as_bytes();
    let mut hex = String::with_capacity(32);
    let mut at = 0;
    for i in 0..16 {
        let pair = b.get(at..at + 2)?;
        if !pair.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        hex.push_str(&body[at..at + 2].to_lowercase());
        at += 2;
        if b.get(at) == Some(&b'-') && i % 2 == 1 && i < 15 {
            at += 1;
        }
    }
    (at == b.len()).then(|| format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]))
}

/// Compiles `sql` (with its params already inlined) for a table whose columns have these types.
pub fn compile(sql: &str, types: &HashMap<String, u32>) -> Option<Predicate> {
    if sql.trim().is_empty() {
        return Some(Predicate(Expr::Const(true)));
    }
    let toks = tokenize(sql)?;
    if toks.iter().any(|t| matches!(t, Tok::Ident(s) if !types.contains_key(s))) {
        return None;
    }
    let mut p = Parser { t: toks, at: 0, types };
    let e = p.or()?;
    (p.at == p.t.len()).then_some(Predicate(e))
}

fn eval(e: &Expr, row: &Row) -> Option<bool> {
    match e {
        Expr::Const(b) => Some(*b),
        Expr::And(xs) => {
            let mut unknown = false;
            for x in xs {
                match eval(x, row) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    _ => {}
                }
            }
            (!unknown).then_some(true)
        }
        Expr::Or(xs) => {
            let mut unknown = false;
            for x in xs {
                match eval(x, row) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    _ => {}
                }
            }
            (!unknown).then_some(false)
        }
        Expr::Not(x) => eval(x, row).map(|b| !b),
        Expr::IsNull { col, negated } => {
            let null = matches!(row.get(col), None | Some(Value::Null));
            Some(null != *negated)
        }
        Expr::Cmp { col, kind, op, lit } => {
            let ord = compare(*kind, row.get(col)?, lit)?;
            Some(match op {
                CmpOp::Eq => ord == Ordering::Equal,
                CmpOp::Ne => ord != Ordering::Equal,
                CmpOp::Lt => ord == Ordering::Less,
                CmpOp::Le => ord != Ordering::Greater,
                CmpOp::Gt => ord == Ordering::Greater,
                CmpOp::Ge => ord != Ordering::Less,
            })
        }
        Expr::In { col, kind, list, negated } => {
            let v = row.get(col)?;
            if v.is_null() {
                return None;
            }
            let found = list.iter().any(|l| compare(*kind, v, l) == Some(Ordering::Equal));
            Some(found != *negated)
        }
    }
}

/// Floats in Postgres's order: NaN equals NaN and is above every other value, and -0 equals 0.
fn float_order(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

/// Orders a row's value against a literal; `None` for null or a value of another shape.
fn compare(kind: Kind, v: &Value, lit: &Lit) -> Option<Ordering> {
    match (kind, lit) {
        (Kind::Int { .. }, Lit::Int(l)) => {
            let v: i128 = match v {
                Value::Number(n) => n.to_string().parse().ok()?,
                Value::String(s) => s.parse().ok()?,
                _ => return None,
            };
            Some(v.cmp(l))
        }
        (Kind::Float { f4 }, Lit::Float(l)) => {
            let s = match v {
                Value::Number(n) => n.to_string(),
                // NaN and the infinities, which JSON numbers can't be.
                Value::String(s) => s.clone(),
                _ => return None,
            };
            // A float4 value is exact as float4, and widening it to float8 is what Postgres does too.
            let v = if f4 { s.parse::<f32>().ok()? as f64 } else { s.parse::<f64>().ok()? };
            Some(float_order(v, *l))
        }
        (Kind::Bool, Lit::Bool(l)) => match v {
            Value::Bool(b) => Some(b.cmp(l)),
            _ => None,
        },
        // Only equality is compiled for text, so any order that isn't Equal will do.
        (Kind::Text { uuid }, Lit::Text(l)) => match v {
            Value::String(s) if uuid => Some(if s.eq_ignore_ascii_case(l) { Ordering::Equal } else { Ordering::Less }),
            Value::String(s) => Some(if s == l { Ordering::Equal } else { Ordering::Less }),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn types() -> HashMap<String, u32> {
        HashMap::from([
            ("id".into(), 23),
            ("owner".into(), 25),
            ("done".into(), 16),
            ("score".into(), 701),
            ("at".into(), 1184),
            ("uid".into(), 2950),
        ])
    }
    fn row(v: Value) -> Row {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn what_bolide_sends() {
        let p = compile(
            r#""owner" = 'ann' and "done" = 'false' and "id" in ('1', '2') and "score" is not null"#,
            &types(),
        )
        .unwrap();
        assert!(p.matches(&row(json!({"id": 2, "owner": "ann", "done": false, "score": 1.5}))));
        assert!(!p.matches(&row(json!({"id": 3, "owner": "ann", "done": false, "score": 1.5}))));
        assert!(!p.matches(&row(json!({"id": 2, "owner": "ann ", "done": false, "score": 1.5}))));
        assert!(!p.matches(&row(json!({"id": 2, "owner": "ann", "done": false, "score": null}))));
    }

    #[test]
    fn null_is_unknown_and_not_flips_only_known() {
        let p = compile(r#"not ("owner" = 'ann')"#, &types()).unwrap();
        assert!(!p.matches(&row(json!({"owner": null}))));
        assert!(p.matches(&row(json!({"owner": "bob"}))));
        let p = compile(r#""owner" = 'ann' or "id" > 5"#, &types()).unwrap();
        assert!(p.matches(&row(json!({"owner": null, "id": 6}))));
        assert!(!p.matches(&row(json!({"owner": null, "id": 4}))));
    }

    #[test]
    fn numbers_and_uuids() {
        let p = compile(
            r#""id" >= '10' and "score" < '2.5' and "uid" = '{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}'"#,
            &types(),
        )
        .unwrap();
        assert!(p.matches(&row(json!({"id": 10, "score": 2.4, "uid": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"}))));
        assert!(!p.matches(&row(json!({"id": 9, "score": 2.4, "uid": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"}))));
    }

    #[test]
    fn floats_as_postgres_orders_them() {
        let types = HashMap::from([("f".into(), 701), ("r".into(), 700)]);
        let m = |sql: &str, v: Value| compile(sql, &types).unwrap().matches(&row(json!({ "f": v, "r": v })));
        // NaN equals NaN and is above everything, Infinity included.
        assert!(m(r#""f" = 'NaN'"#, json!("NaN")));
        assert!(m(r#""f" > 'Infinity'"#, json!("NaN")));
        assert!(m(r#""f" = '-0'"#, json!(0)));
        // float4: a quoted literal (or an item of a longer `in` list) is read as float4, an unquoted one alone
        // is a numeric, compared as float8.
        assert!(m(r#""r" = '2.4'"#, json!(2.4)));
        assert!(!m(r#""r" = 2.4"#, json!(2.4)));
        assert!(m(r#""r" in (2.4, 7)"#, json!(2.4)));
        assert!(!m(r#""r" in (2.4)"#, json!(2.4)));
        for sql in [r#""f" = '1e400'"#, r#""f" = '1e-400'"#, r#""r" = '1e39'"#, r#""f" = 1e400"#, r#""f" = '-NaN'"#] {
            assert!(compile(sql, &types).is_none(), "{sql}");
        }
    }

    #[test]
    fn literals_postgres_would_reject() {
        let types = HashMap::from([("s".into(), 21), ("b".into(), 16), ("u".into(), 2950), ("ci".into(), 0)]);
        for sql in [
            r#""s" = '40000'"#,
            r#""b" = 1"#,
            r#""u" = ' a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"#,
            r#""u" = '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"#,
            r#""u" = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1-1'"#,
            r#""ci" = 'ann'"#,
        ] {
            assert!(compile(sql, &types).is_none(), "{sql}");
        }
        // Unquoted, a wider number is compared as such; in a list it widens the quoted items too.
        let m = |sql: &str| compile(sql, &types).unwrap().matches(&row(json!({ "s": 7, "ci": null })));
        assert!(!m(r#""s" = 40000"#));
        assert!(!m(r#""s" in ('40000', 40000)"#));
        assert!(m(r#""u" is null and "ci" is null"#));
        assert!(compile(r#""u" = 'a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11'"#, &types).is_some());
    }

    #[test]
    fn the_rest_is_left_to_postgres() {
        for sql in [
            r#""owner" > 'a'"#,
            r#""at" = '2026-01-01'"#,
            r#""id" in (select _q1."id" from "members" _q1 where _q1."owner" = 'ann')"#,
            r#"lower("owner") = 'ann'"#,
            r#""owner" = E'a'"#,
            r#""id"::text = '1'"#,
            r#""nope" = '1'"#,
            r#""id" = 'x'"#,
        ] {
            assert!(compile(sql, &types()).is_none(), "{sql}");
        }
        assert!(compile("", &types()).unwrap().matches(&Row::new()));
        assert!(!compile("false", &types()).unwrap().matches(&Row::new()));
    }
}

/// Compiled conditions against Postgres itself: random rows and random conditions, each condition run by
/// Postgres and here on the rows as both a first load (`to_jsonb`) and the WAL (text values) give them. Runs when
/// PG_URL is set; SEED repeats a run.
#[cfg(test)]
mod against_postgres {
    use super::*;
    use crate::postgres::{columns_of, typed, COLUMNS};

    /// xorshift64*: enough randomness for a test, without a dependency.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    const INTS: &[&str] = &["0", "1", "-1", "7", "32767", "-32768", "2147483647", "-2147483648", "9223372036854775807"];
    const FLOATS: &[&str] = &[
        "0",
        "-0",
        "1",
        "2.4",
        "-2.5",
        "0.1",
        "1e10",
        "16777217",
        "1e-40",
        "NaN",
        "Infinity",
        "-Infinity",
    ];
    const TEXTS: &[&str] = &["ann", "Ann", "ANN", "ann ", " ann", "", "bob", "é", "e\u{301}", "it''s"];
    const UUIDS: &[&str] = &[
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A12",
        "00000000-0000-0000-0000-000000000000",
    ];

    /// Columns, their SQL types, the values rows get, and the literals conditions compare them with (some of
    /// which Postgres reads differently, or rejects).
    fn columns() -> Vec<(&'static str, &'static str, Vec<String>, Vec<String>)> {
        let quoted = |xs: &[&str]| xs.iter().map(|x| format!("'{x}'")).collect::<Vec<_>>();
        let ints = |fits: &dyn Fn(i128) -> bool| {
            let mut v: Vec<String> = INTS.iter().filter(|x| fits(x.parse().unwrap())).map(|x| format!("'{x}'")).collect();
            v.push("null".into());
            v
        };
        let int_lits: Vec<String> = quoted(INTS)
            .into_iter()
            .chain(INTS.iter().map(|x| x.to_string()))
            .chain(
                [
                    "' 7 '",
                    "'+7'",
                    "'1.5'",
                    "1.5",
                    "'40000'",
                    "40000",
                    "3000000000",
                    "'99999999999999999999'",
                    "'1_000'",
                    "'0x1A'",
                    "1e3",
                    "'abc'",
                ]
                .map(String::from),
            )
            .collect();
        let float_lits: Vec<String> = quoted(FLOATS)
            .into_iter()
            .chain(
                [
                    "2.4",
                    "-0",
                    "16777217",
                    "1e10",
                    "0.1",
                    "1e400",
                    "1e-400",
                    "'1e400'",
                    "'1e-400'",
                    "'1e39'",
                    "'nan'",
                    "'-inf'",
                    "'+Infinity'",
                    "'-NaN'",
                    "' 2.4 '",
                    "'0x10'",
                    "'abc'",
                ]
                .map(String::from),
            )
            .collect();
        let mut floats = quoted(FLOATS);
        floats.push("null".into());
        let mut texts = quoted(TEXTS);
        texts.push("null".into());
        let mut uuids = quoted(UUIDS);
        uuids.push("null".into());
        let text_lits: Vec<String> = quoted(TEXTS).into_iter().chain(["'Bob'", "1"].map(String::from)).collect();
        let uuid_lits: Vec<String> = quoted(UUIDS)
            .into_iter()
            .chain(
                [
                    "'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'",
                    "'a0eebc999c0b4ef8bb6d6bb9bd380a11'",
                    "'a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11'",
                    "'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
                    "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1-1'",
                    "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-'",
                    "' a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
                    "'a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11'",
                ]
                .map(String::from),
            )
            .collect();
        vec![
            ("i2", "int2", ints(&|v| i16::try_from(v).is_ok()), int_lits.clone()),
            ("i4", "int4", ints(&|v| i32::try_from(v).is_ok()), int_lits.clone()),
            ("i8", "int8", ints(&|_| true), int_lits),
            ("f4", "real", floats.clone(), float_lits.clone()),
            ("f8", "float8", floats, float_lits),
            (
                "b",
                "bool",
                ["true", "false", "null"].map(String::from).to_vec(),
                ["'t'", "'true'", "'yes'", "'on'", "'1'", "'f'", "'off'", "' f '", "'tr'", "1", "0"]
                    .map(String::from)
                    .to_vec(),
            ),
            ("t", "text", texts.clone(), text_lits.clone()),
            ("v", "varchar(8)", texts.clone(), text_lits.clone()),
            ("ci", "text collate shapeline_ci", texts, text_lits),
            ("u", "uuid", uuids, uuid_lits),
        ]
    }

    fn condition(rng: &mut Rng, cols: &[(&'static str, &'static str, Vec<String>, Vec<String>)], depth: u32) -> String {
        if depth > 0 && rng.below(3) > 0 {
            let a = condition(rng, cols, depth - 1);
            return match rng.below(4) {
                0 => format!("not ({a})"),
                1 => format!("{a} or {}", condition(rng, cols, depth - 1)),
                _ => format!("({a}) and ({})", condition(rng, cols, depth - 1)),
            };
        }
        let (name, _, _, lits) = &cols[rng.below(cols.len())];
        let lit = |rng: &mut Rng| lits[rng.below(lits.len())].clone();
        match rng.below(10) {
            0 => format!("\"{name}\" is {}null", if rng.below(2) == 0 { "not " } else { "" }),
            1 => ["true", "false"][rng.below(2)].into(),
            2 | 3 => {
                let n = 1 + rng.below(3);
                let list: Vec<String> = (0..n).map(|_| lit(rng)).collect();
                format!("\"{name}\" {}in ({})", if rng.below(3) == 0 { "not " } else { "" }, list.join(", "))
            }
            _ => {
                let op = ["=", "<>", "!=", "<", "<=", ">", ">="][rng.below(7)];
                format!("\"{name}\" {op} {}", lit(rng))
            }
        }
    }

    #[tokio::test]
    async fn compiled_conditions_mean_what_they_mean_in_postgres() {
        let Ok(url) = std::env::var("PG_URL") else { return };
        let (db, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(conn);
        // The service's session settings, so text values are what the WAL carries.
        db.batch_execute("set DateStyle = ISO; set TimeZone = UTC; set extra_float_digits = 1")
            .await
            .unwrap();
        let seed: u64 = std::env::var("SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(0x5eed_1234_abcd);
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let cols = columns();
        let defs: Vec<String> = cols.iter().map(|(n, t, _, _)| format!("\"{n}\" {t}")).collect();
        db.batch_execute(&format!(
            "drop table if exists predicate_check; drop collation if exists shapeline_ci;
             create collation shapeline_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
             create table predicate_check (id int primary key, {})",
            defs.join(", ")
        ))
        .await
        .unwrap();
        for id in 0..80 {
            let values: Vec<String> = cols.iter().map(|(_, _, vs, _)| vs[rng.below(vs.len())].clone()).collect();
            db.batch_execute(&format!("insert into predicate_check values ({id}, {})", values.join(", ")))
                .await
                .unwrap();
        }

        // The column types as the service reads them when it tracks the table.
        let oid: i64 = db.query_one("select 'predicate_check'::regclass::oid::int8", &[]).await.unwrap().get(0);
        let described = columns_of(&db.query(COLUMNS, &[&oid]).await.unwrap());
        let types: HashMap<String, u32> = described
            .iter()
            .map(|c| (c.name.clone(), if c.deterministic { c.ty.base } else { 0 }))
            .collect();
        assert_eq!(types["ci"], 0, "a nondeterministic collation is left to Postgres");

        // Each row both ways: as a first load gives it, and as the WAL's text values become JSON.
        // `format` writes a value with its type's output function, as the WAL does (`bool::text` gives `true`).
        let names: Vec<String> = described
            .iter()
            .map(|c| format!("case when \"{0}\" is not null then format('%s', \"{0}\") end", c.name))
            .collect();
        let rows = db
            .query(
                &format!("select to_jsonb(p)::text, {} from predicate_check p order by p.id", names.join(", ")),
                &[],
            )
            .await
            .unwrap();
        let rows: Vec<(Row, Row)> = rows
            .iter()
            .map(|r| {
                let loaded: Row = serde_json::from_str(r.get(0)).unwrap();
                let wal: Row = described
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (c.name.clone(), r.get::<_, Option<String>>(i + 1).map_or(Value::Null, |s| typed(c.ty.base, s))))
                    .collect();
                (loaded, wal)
            })
            .collect();

        let (mut compiled, mut checked) = (0, 0);
        for _ in 0..4000 {
            let cond = condition(&mut rng, &cols, 2);
            let Some(p) = compile(&cond, &types) else { continue };
            compiled += 1;
            let sql = format!("select coalesce(({cond}), false) from predicate_check order by id");
            let expected: Vec<bool> = match db.query(&sql, &[]).await {
                Ok(r) => r.iter().map(|r| r.get(0)).collect(),
                Err(e) => panic!("compiled, but Postgres rejects it (seed {seed}): {cond}\n{e}"),
            };
            for ((loaded, wal), want) in rows.iter().zip(expected) {
                checked += 1;
                assert_eq!(p.matches(loaded), want, "first load (seed {seed}): {cond}\nrow {loaded:?}");
                assert_eq!(p.matches(wal), want, "WAL (seed {seed}): {cond}\nrow {wal:?}");
            }
        }
        assert!(compiled > 1000, "only {compiled} conditions compiled");
        eprintln!("{compiled} conditions compiled, {checked} rows checked against Postgres");
        db.batch_execute("drop table predicate_check; drop collation shapeline_ci").await.unwrap();
    }
}
