//! Shape conditions evaluated in the service, without a round trip to Postgres.
//!
//! Only a small, safe part of SQL is compiled: `and`, `or`, `not`, parentheses, `=`, `<>`, `<`, `<=`, `>`, `>=`,
//! `in (...)`, `is [not] null`, `true` and `false`, on columns whose comparison means the same here as in Postgres
//! (integers, floats, booleans, and equality on text and uuid). Anything else (a subquery, a function, text
//! ordering, which depends on the collation) returns `None`, and the caller lets Postgres evaluate the condition.

use std::cmp::Ordering;
use std::collections::HashMap;

use serde_json::Value;

use crate::engine::Row;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Int,
    Float,
    Bool,
    /// Equality only: text, varchar, uuid (compared lowercase).
    Text {
        uuid: bool,
    },
}

impl Kind {
    fn of(type_oid: u32) -> Option<Kind> {
        Some(match type_oid {
            20 | 21 | 23 => Kind::Int,
            700 | 701 => Kind::Float,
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
            let mut list = vec![];
            loop {
                list.push(literal(kind, self.next()?)?);
                match self.next()? {
                    Tok::Comma => continue,
                    Tok::RParen => break,
                    _ => return None,
                }
            }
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
        let lit = literal(kind, self.next()?)?;
        Some(Expr::Cmp { col, kind, op, lit })
    }
}

/// A literal for a column of `kind`, read as Postgres reads an untyped literal for that column.
fn literal(kind: Kind, t: Tok) -> Option<Lit> {
    let (s, quoted) = match t {
        Tok::Str(s) => (s, true),
        Tok::Num(s) => (s, false),
        _ => return None,
    };
    let trimmed = s.trim();
    match kind {
        Kind::Int => trimmed.parse().ok().map(Lit::Int),
        Kind::Float => trimmed.parse::<f64>().ok().filter(|f| f.is_finite()).map(Lit::Float),
        Kind::Bool => match trimmed.to_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Some(Lit::Bool(true)),
            "f" | "false" | "n" | "no" | "off" | "0" => Some(Lit::Bool(false)),
            _ => None,
        },
        // `"title" = 1` is an error in Postgres (text = integer); leave it to Postgres to say so.
        Kind::Text { .. } if !quoted => None,
        Kind::Text { uuid: true } => {
            let u = trimmed.to_lowercase().replace(['{', '}', '-'], "");
            (u.len() == 32 && u.bytes().all(|c| c.is_ascii_hexdigit()))
                .then(|| Lit::Text(format!("{}-{}-{}-{}-{}", &u[..8], &u[8..12], &u[12..16], &u[16..20], &u[20..])))
        }
        Kind::Text { uuid: false } => Some(Lit::Text(s)),
    }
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

/// Orders a row's value against a literal; `None` for null or a value of another shape.
fn compare(kind: Kind, v: &Value, lit: &Lit) -> Option<Ordering> {
    match (kind, lit) {
        (Kind::Int, Lit::Int(l)) => {
            let v: i128 = match v {
                Value::Number(n) => n.to_string().parse().ok()?,
                Value::String(s) => s.parse().ok()?,
                _ => return None,
            };
            Some(v.cmp(l))
        }
        (Kind::Float, Lit::Float(l)) => {
            let v: f64 = match v {
                Value::Number(n) => n.to_string().parse().ok()?,
                Value::String(s) => s.parse().ok()?,
                _ => return None,
            };
            // Postgres orders NaN above every number; the literal can't be NaN (see `literal`).
            if v.is_nan() {
                return Some(Ordering::Greater);
            }
            v.partial_cmp(l)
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
