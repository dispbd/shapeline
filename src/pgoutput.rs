//! A decoder for the row messages of Postgres's `pgoutput` plugin (protocol version 1, text values).
//! Begin, Commit and logical messages are decoded by `pgwire-replication`; this covers what remains:
//! relations, row changes and truncates.
//! <https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html>

use std::collections::HashMap;

use anyhow::{bail, Context, Result};

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
}

#[derive(Debug, Clone)]
pub struct Relation {
    pub columns: Vec<Column>,
}

/// A row as text values in column order; `None` is SQL null. Unchanged TOAST values are left out.
pub type TextRow = Vec<(String, Option<String>)>;

#[derive(Debug)]
pub enum Message {
    Relation(u32, Relation),
    Insert { relation: u32, new: TextRow },
    Update { relation: u32, old: Option<TextRow>, new: TextRow },
    Delete { relation: u32, old: TextRow },
    Truncate { relations: Vec<u32> },
    Other,
}

struct Reader<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(n)
            .filter(|&e| e <= self.buf.len())
            .context("pgoutput: message ends early")?;
        let s = &self.buf[self.at..end];
        self.at = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into()?))
    }
    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into()?))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into()?))
    }
    fn cstr(&mut self) -> Result<String> {
        let rest = &self.buf[self.at..];
        let n = rest.iter().position(|&b| b == 0).context("pgoutput: string without its terminator")?;
        let s = String::from_utf8(rest[..n].to_vec())?;
        self.at += n + 1;
        Ok(s)
    }
    fn tuple(&mut self, rel: &Relation) -> Result<TextRow> {
        let n = self.i16()? as usize;
        let mut row = Vec::with_capacity(n);
        for i in 0..n {
            let name = rel.columns.get(i).context("pgoutput: more values than columns")?.name.clone();
            match self.u8()? {
                b'n' => row.push((name, None)),
                b't' => {
                    let len = self.i32()? as usize;
                    row.push((name, Some(String::from_utf8(self.take(len)?.to_vec())?)));
                }
                b'u' => {}
                k => bail!("pgoutput: unexpected column kind {:?}", k as char),
            }
        }
        Ok(row)
    }
}

/// Decodes one message. `relations` gives each relation's columns for the tuples.
pub fn decode(buf: &[u8], relations: &HashMap<u32, Relation>) -> Result<Message> {
    let mut r = Reader { buf, at: 1 };
    let rel = |id: u32| {
        relations
            .get(&id)
            .with_context(|| format!("pgoutput: a row of relation {id} came before its description"))
    };
    Ok(match buf.first() {
        Some(b'R') => {
            let id = r.u32()?;
            r.cstr()?; // schema
            r.cstr()?; // name
            r.u8()?; // replica identity
            let n = r.i16()? as usize;
            let mut columns = Vec::with_capacity(n);
            for _ in 0..n {
                r.u8()?; // flags
                let name = r.cstr()?;
                let type_oid = r.u32()?;
                r.i32()?; // type modifier
                columns.push(Column { name, type_oid });
            }
            Message::Relation(id, Relation { columns })
        }
        Some(b'I') => {
            let relation = r.u32()?;
            r.u8()?; // 'N'
            Message::Insert {
                relation,
                new: r.tuple(rel(relation)?)?,
            }
        }
        Some(b'U') => {
            let relation = r.u32()?;
            let rel = rel(relation)?;
            let mut kind = r.u8()?;
            let mut old = None;
            if kind == b'K' || kind == b'O' {
                old = Some(r.tuple(rel)?);
                kind = r.u8()?;
            }
            if kind != b'N' {
                bail!("pgoutput: update without its new row");
            }
            let mut new = r.tuple(rel)?;
            // An unchanged TOAST value is only in the old row (with REPLICA IDENTITY FULL).
            if let Some(old) = &old {
                for (k, v) in old {
                    if !new.iter().any(|(n, _)| n == k) {
                        new.push((k.clone(), v.clone()));
                    }
                }
            }
            Message::Update { relation, old, new }
        }
        Some(b'D') => {
            let relation = r.u32()?;
            r.u8()?; // 'K' or 'O'
            Message::Delete {
                relation,
                old: r.tuple(rel(relation)?)?,
            }
        }
        Some(b'T') => {
            let n = r.i32()? as usize;
            r.u8()?; // options
            let mut relations = Vec::with_capacity(n);
            for _ in 0..n {
                relations.push(r.u32()?);
            }
            Message::Truncate { relations }
        }
        _ => Message::Other,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rel() -> HashMap<u32, Relation> {
        let cols = ["id", "title"].map(|n| Column { name: n.into(), type_oid: 25 }).to_vec();
        HashMap::from([(7, Relation { columns: cols })])
    }

    fn tuple(values: &[Option<&str>]) -> Vec<u8> {
        let mut b = (values.len() as i16).to_be_bytes().to_vec();
        for v in values {
            match v {
                None => b.push(b'n'),
                Some(s) => {
                    b.push(b't');
                    b.extend((s.len() as i32).to_be_bytes());
                    b.extend(s.as_bytes());
                }
            }
        }
        b
    }

    #[test]
    fn insert() {
        let mut m = vec![b'I'];
        m.extend(7u32.to_be_bytes());
        m.push(b'N');
        m.extend(tuple(&[Some("1"), None]));
        match decode(&m, &rel()).unwrap() {
            Message::Insert { relation: 7, new } => assert_eq!(new, vec![("id".into(), Some("1".into())), ("title".into(), None)]),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn update_keeps_unchanged_toast_from_the_old_row() {
        let mut m = vec![b'U'];
        m.extend(7u32.to_be_bytes());
        m.push(b'O');
        m.extend(tuple(&[Some("1"), Some("long")]));
        m.push(b'N');
        m.extend(2i16.to_be_bytes());
        m.extend([b't', 0, 0, 0, 1, b'1', b'u']);
        match decode(&m, &rel()).unwrap() {
            Message::Update { new, old: Some(_), .. } => assert_eq!(new[1], ("title".into(), Some("long".into()))),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn row_before_relation_fails() {
        let mut m = vec![b'D'];
        m.extend(9u32.to_be_bytes());
        m.push(b'K');
        assert!(decode(&m, &rel()).is_err());
    }
}
