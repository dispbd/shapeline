//! Small SQL helpers: identifiers, the parameters of a shape's `where`, and the request's table and columns.

use anyhow::{bail, Result};

/// `my "table"` → `"my ""table"""`
pub fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// A string literal. Needs `standard_conforming_strings = on`, which the service checks at start.
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Replaces `$1`, `$2`... with the params as string literals. An untyped literal takes its type from where it
/// is used, as a text parameter of Electric's protocol does, so `"id" = $1` still compares numbers. Quoted
/// strings, quoted identifiers and dollar-quoted strings are copied as they are.
pub fn inline_params(sql: &str, params: &[String]) -> Result<String> {
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + params.iter().map(|p| p.len() + 2).sum::<usize>());
    let mut i = 0;
    let mut copied = 0;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"') => {
                i += 1;
                while i < b.len() {
                    if b[i] == q {
                        if b.get(i + 1) == Some(&q) {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    // E'...' strings escape with a backslash.
                    if b[i] == b'\\' && q == b'\'' {
                        i += 1;
                    }
                    i += 1;
                }
                if i >= b.len() {
                    bail!("where: a quote is not closed");
                }
                i += 1;
            }
            b'$' if b.get(i + 1).is_some_and(|c| c.is_ascii_digit()) => {
                let start = i;
                i += 1;
                while i < b.len() && b[i].is_ascii_digit() {
                    i += 1;
                }
                let n: usize = sql[start + 1..i].parse()?;
                let Some(v) = n.checked_sub(1).and_then(|k| params.get(k)) else {
                    bail!("where: ${n} has no params[{n}]")
                };
                out.push_str(&sql[copied..start]);
                out.push_str(&literal(v));
                copied = i;
            }
            b'$' => {
                // A dollar-quoted string: $tag$ ... $tag$
                let rest = &sql[i + 1..];
                match rest.find('$') {
                    Some(end) if rest[..end].bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') => {
                        let tag = &sql[i..i + end + 2];
                        let body = i + tag.len();
                        let Some(close) = sql[body..].find(tag) else {
                            bail!("where: {tag} is not closed")
                        };
                        i = body + close + tag.len();
                    }
                    _ => i += 1,
                }
            }
            _ => i += 1,
        }
    }
    out.push_str(&sql[copied..]);
    Ok(out)
}

/// Splits on `sep` outside double quotes, and unquotes each part: `"a","b c"` → `a`, `b c`.
fn split_quoted(s: &str, sep: char) -> Result<Vec<String>> {
    let mut parts = vec![];
    let mut cur = String::new();
    let mut chars = s.chars().peekable();
    let mut quoted = false;
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                chars.next();
                cur.push('"');
            }
            '"' => quoted = !quoted,
            c if c == sep && !quoted => parts.push(std::mem::take(&mut cur)),
            c => cur.push(c),
        }
    }
    if quoted {
        bail!("a quote is not closed in {s:?}");
    }
    parts.push(cur);
    Ok(parts.into_iter().map(|p| p.trim().to_owned()).collect())
}

/// The `columns` param: `"id","title"` or `id,title`.
pub fn parse_columns(s: &str) -> Result<Vec<String>> {
    let cols = split_quoted(s, ',')?;
    if cols.iter().any(|c| c.is_empty()) {
        bail!("columns: an empty name in {s:?}");
    }
    Ok(cols)
}

/// The `table` param as `"schema"."table"` for SQL: `items`, `public.items` or `"public"."items"`.
pub fn qualified_table(s: &str) -> Result<String> {
    let parts = split_quoted(s, '.')?;
    match parts.as_slice() {
        [t] if !t.is_empty() => Ok(ident(t)),
        [sc, t] if !sc.is_empty() && !t.is_empty() => Ok(format!("{}.{}", ident(sc), ident(t))),
        _ => bail!("table: {s:?} is not a table name"),
    }
}

/// A short stable hash (FNV-1a) for shape handles.
pub fn hash(s: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h = (h ^ b as u64).wrapping_mul(0x100000001b3);
    }
    format!("{h:x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn params_become_literals() {
        let p = vec!["o'k".to_string(), "2".to_string()];
        assert_eq!(inline_params(r#""a" = $1 and "b" > $2"#, &p).unwrap(), r#""a" = 'o''k' and "b" > '2'"#);
    }

    #[test]
    fn quoted_text_is_left_alone() {
        let p = vec!["x".to_string()];
        assert_eq!(
            inline_params(r#""$1" = '$1' and c = $1 and d = $q$ $1 $q$"#, &p).unwrap(),
            r#""$1" = '$1' and c = 'x' and d = $q$ $1 $q$"#
        );
        assert_eq!(inline_params(r"a = E'\'$1' or b = $1", &p).unwrap(), r"a = E'\'$1' or b = 'x'");
    }

    #[test]
    fn missing_param_fails() {
        assert!(inline_params("a = $2", &["x".into()]).is_err());
        assert!(inline_params("a = 'open", &[]).is_err());
    }

    #[test]
    fn tables_and_columns() {
        assert_eq!(qualified_table("items").unwrap(), r#""items""#);
        assert_eq!(qualified_table(r#""my"".s"."t""#).unwrap(), r#""my"".s"."t""#);
        assert_eq!(parse_columns(r#""id","a,b""#).unwrap(), vec!["id", "a,b"]);
        assert!(qualified_table("a.b.c").is_err());
    }
}
