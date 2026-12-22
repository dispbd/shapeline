//! The change log on disk (`DATA_DIR`): every change of a tracked table, in segment files ordered by position.
//! With it, a restart, or a client further behind than what memory keeps, carries on from its offset instead of
//! loading its shapes again; and the database may forget its changes once they are written here, not only once
//! they leave memory.
//!
//! A segment is a sequence of records, each `len: u32, crc32: u32, body`. A body is a change of a tracked table
//! (`tid`, position, transaction id, operation, time, values) or a commit (the position everything before is
//! complete up to). Only what precedes the last commit counts: a torn end is cut off when the log is opened.
//! A new segment starts on a transaction boundary once the current one is large enough, and old segments are
//! deleted whole. `meta.json` names the tables (by the name the source spells them, since a table's id may change
//! between runs), the floor (what was deleted, or where the log started), and the closed segments.

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use mongodb::bson::Document;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::engine::{Change, Docs, Op, Pos, Row, LAST};

/// A new segment starts after a commit once the current one is this large.
const SEGMENT_BYTES: u64 = 16 << 20;
const CHANGE: u8 = 1;
const COMMIT: u8 = 2;
const NONE: u32 = u32::MAX;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Table {
    /// The table as the source spells it (what `Source::install` takes).
    pub name: String,
    /// Changes before this weren't recorded: the table wasn't tracked yet.
    pub since: Pos,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct Seg {
    /// The position of its first change (its file's name).
    first: u64,
    /// The last commit in it.
    last: Pos,
    /// When that commit was written, in milliseconds since the epoch.
    last_ms: u64,
    bytes: u64,
}

#[derive(Serialize, Deserialize, Default)]
struct Meta {
    /// What the log belongs to (the database and the slot): a log of another one is discarded.
    owner: String,
    /// Every change after this is in the segments.
    floor: Pos,
    tables: Vec<Table>,
    /// The closed segments; the open one (the last) is read when the log is opened.
    segs: Vec<Seg>,
}

struct Inner {
    meta: Meta,
    /// The segment being written: its summary, its writer, and its length up to its last commit.
    open: Option<(Seg, BufWriter<File>, u64)>,
    /// The last commit written.
    head: Pos,
    /// Something was written since the last `sync`.
    dirty: bool,
    /// A write failed: the open segment is cut back to its last commit before the next write.
    broken: bool,
}

pub struct Disk {
    dir: PathBuf,
    /// A new segment starts after a commit once the current one is this large.
    segment_bytes: u64,
    keep: Duration,
    max_bytes: u64,
    inner: Mutex<Inner>,
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

fn seg_path(dir: &Path, first: u64) -> PathBuf {
    dir.join(format!("{first:020}.seg"))
}

impl Disk {
    /// Opens the log in `dir`, or starts one; a log of another `owner` is deleted.
    pub fn open(dir: &Path, owner: &str, keep: Duration, max_bytes: u64) -> Result<Disk> {
        fs::create_dir_all(dir).with_context(|| format!("can't create DATA_DIR {}", dir.display()))?;
        let meta_path = dir.join("meta.json");
        let mut meta: Meta = match fs::read(&meta_path) {
            Ok(b) => serde_json::from_slice(&b).with_context(|| format!("{} is damaged; delete DATA_DIR to start over", meta_path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Meta::default(),
            Err(e) => return Err(e).context("can't read DATA_DIR"),
        };
        let mut files: Vec<u64> = vec![];
        for e in fs::read_dir(dir)? {
            let name = e?.file_name().to_string_lossy().into_owned();
            if let Some(n) = name.strip_suffix(".seg").and_then(|n| n.parse().ok()) {
                files.push(n);
            }
        }
        files.sort_unstable();
        if meta.owner != owner {
            if !meta.owner.is_empty() {
                warn!("DATA_DIR holds the changes of another database or slot; starting a new log");
            }
            for f in &files {
                fs::remove_file(seg_path(dir, *f))?;
            }
            files.clear();
            meta = Meta {
                owner: owner.to_owned(),
                ..Default::default()
            };
        }
        // The closed segments must all be there, followed by at most the open one. Anything else (a file deleted
        // by hand, a crash in the middle of closing a segment) leaves a gap, so the log starts over.
        let consistent = files.len() <= meta.segs.len() + 1
            && meta
                .segs
                .iter()
                .enumerate()
                .all(|(i, s)| files.get(i) == Some(&s.first) && fs::metadata(seg_path(dir, s.first)).is_ok_and(|m| m.len() >= s.bytes));
        if !consistent {
            warn!("DATA_DIR's segments don't match its meta.json; starting a new log");
            for f in &files {
                fs::remove_file(seg_path(dir, *f))?;
            }
            files.clear();
            meta.segs.clear();
            meta.floor = (0, 0);
        }
        files.drain(..meta.segs.len());
        let mut open_seg = None;
        if let Some(&first) = files.first() {
            let path = seg_path(dir, first);
            let data = fs::read(&path)?;
            let (good, last) = scan(&data);
            if good < data.len() {
                warn!("cutting off a torn end of {} ({} bytes)", path.display(), data.len() - good);
            }
            match last {
                Some((last, last_ms)) => {
                    let f = OpenOptions::new().write(true).open(&path)?;
                    f.set_len(good as u64)?;
                    f.sync_all()?;
                    open_seg = Some(Seg {
                        first,
                        last,
                        last_ms,
                        bytes: good as u64,
                    });
                }
                None => fs::remove_file(&path)?,
            }
        }
        let head = open_seg.as_ref().or(meta.segs.last()).map_or(meta.floor, |s| s.last);
        let open = match open_seg {
            Some(s) => {
                let f = OpenOptions::new().append(true).open(seg_path(dir, s.first))?;
                let len = s.bytes;
                Some((s, BufWriter::with_capacity(1 << 16, f), len))
            }
            None => None,
        };
        let disk = Disk {
            dir: dir.to_owned(),
            segment_bytes: SEGMENT_BYTES,
            keep,
            max_bytes,
            inner: Mutex::new(Inner {
                meta,
                open,
                head,
                dirty: false,
                broken: false,
            }),
        };
        disk.save(&disk.inner.lock())?;
        let st = disk.inner.lock();
        info!(
            "change log on disk: {} segment(s), {} table(s), changes after {:?} up to {:?}",
            st.meta.segs.len() + usize::from(st.open.is_some()),
            st.meta.tables.len(),
            st.meta.floor,
            st.head
        );
        drop(st);
        Ok(disk)
    }

    /// The last commit written (or where the log starts): what the engine's head is at start.
    pub fn head(&self) -> Pos {
        self.inner.lock().head
    }

    /// Every change after this is on disk.
    pub fn floor(&self) -> Pos {
        self.inner.lock().meta.floor
    }

    pub fn tables(&self) -> Vec<Table> {
        self.inner.lock().meta.tables.clone()
    }

    /// The id of the table `name` in the log, and since when its changes are recorded: from `since` on, unless
    /// `resume` and the log already has it (tracked again at start, before any change could be missed).
    pub fn table(&self, name: &str, since: Pos, resume: bool) -> Result<(u32, Pos)> {
        let mut st = self.inner.lock();
        if let Some(i) = st.meta.tables.iter().position(|t| t.name == name) {
            if !resume && st.meta.tables[i].since < since {
                st.meta.tables[i].since = since;
                self.save(&st)?;
            }
            return Ok((i as u32, st.meta.tables[i].since));
        }
        st.meta.tables.push(Table { name: name.to_owned(), since });
        self.save(&st)?;
        Ok(((st.meta.tables.len() - 1) as u32, since))
    }

    /// Where the log starts when nothing is known yet: at the head of the stream.
    pub fn start(&self, head: Pos) -> Result<()> {
        let mut st = self.inner.lock();
        if st.head == (0, 0) && st.open.is_none() && st.meta.segs.is_empty() {
            st.meta.floor = head;
            st.head = head;
            self.save(&st)?;
        }
        Ok(())
    }

    /// Forgets every change: the source can't say what happened before `head`.
    pub fn reset(&self, head: Pos) -> Result<()> {
        let mut st = self.inner.lock();
        let mut firsts: Vec<u64> = st.meta.segs.iter().map(|s| s.first).collect();
        firsts.extend(st.open.take().map(|(s, _, _)| s.first));
        st.meta.segs.clear();
        st.meta.floor = head;
        st.head = head;
        st.broken = false;
        st.dirty = false;
        for t in &mut st.meta.tables {
            t.since = head;
        }
        self.save(&st)?;
        for f in firsts {
            let _ = fs::remove_file(seg_path(&self.dir, f));
        }
        Ok(())
    }

    /// Writes a commit: its changes (by table id in the log) and the head after it. Not on disk until `sync`.
    pub fn append(&self, changes: &[(u32, &Change)], head: Pos) -> Result<()> {
        let mut st = self.inner.lock();
        if st.broken {
            let (s, w, good) = st.open.take().context("a broken segment is open")?;
            drop(w);
            let f = OpenOptions::new().write(true).open(seg_path(&self.dir, s.first))?;
            f.set_len(good)?;
            st.open = Some((
                Seg { bytes: good, ..s },
                BufWriter::with_capacity(1 << 16, OpenOptions::new().append(true).open(seg_path(&self.dir, s.first))?),
                good,
            ));
            st.broken = false;
        }
        let r = self.write(&mut st, changes, head);
        if r.is_err() {
            st.broken = st.open.is_some();
        }
        r
    }

    fn write(&self, st: &mut Inner, changes: &[(u32, &Change)], head: Pos) -> Result<()> {
        // A full segment is closed on a transaction boundary, so a floor never falls inside a transaction.
        let full = st.open.as_ref().is_some_and(|(s, _, _)| s.bytes >= self.segment_bytes && s.last.1 == LAST);
        if full {
            let (s, mut w, _) = st.open.take().expect("checked");
            w.flush()?;
            w.get_ref().sync_data()?;
            st.meta.segs.push(s);
            self.save(st)?;
        }
        if st.open.is_none() {
            let first = changes.first().map_or(head.0, |(_, c)| c.pos.0);
            let path = seg_path(&self.dir, first);
            let f = OpenOptions::new().create(true).truncate(true).write(true).open(&path)?;
            st.open = Some((
                Seg {
                    first,
                    last: st.head,
                    last_ms: now_ms(),
                    bytes: 0,
                },
                BufWriter::with_capacity(1 << 16, f),
                0,
            ));
            // The new file's name must survive a crash too.
            File::open(&self.dir)?.sync_all()?;
        }
        let (seg, w, good) = st.open.as_mut().expect("opened");
        let mut buf = Vec::with_capacity(256);
        let ms = now_ms();
        for (tid, c) in changes {
            buf.clear();
            encode_change(&mut buf, *tid, c, ms)?;
            seg.bytes += frame(w, &buf)?;
        }
        buf.clear();
        buf.push(COMMIT);
        buf.extend_from_slice(&head.0.to_le_bytes());
        buf.extend_from_slice(&head.1.to_le_bytes());
        buf.extend_from_slice(&ms.to_le_bytes());
        seg.bytes += frame(w, &buf)?;
        seg.last = head;
        seg.last_ms = ms;
        *good = seg.bytes;
        st.head = head;
        st.dirty = true;
        Ok(())
    }

    /// Makes what was written durable. Until it returns, the database must keep those changes.
    pub fn sync(&self) -> Result<()> {
        let mut st = self.inner.lock();
        if !st.dirty {
            return Ok(());
        }
        if st.broken {
            bail!("a write to DATA_DIR failed");
        }
        if let Some((_, w, _)) = st.open.as_mut() {
            w.flush()?;
            w.get_ref().sync_data()?;
        }
        st.dirty = false;
        Ok(())
    }

    /// Deletes the oldest segments while they are older than KEEP or the log is larger than its limit. Returns
    /// the new floor when it moved.
    pub fn prune(&self) -> Result<Option<Pos>> {
        let mut st = self.inner.lock();
        let old = now_ms().saturating_sub(self.keep.as_millis() as u64);
        let mut total: u64 = st.meta.segs.iter().map(|s| s.bytes).sum::<u64>() + st.open.as_ref().map_or(0, |(s, _, _)| s.bytes);
        let mut gone = vec![];
        while let Some(s) = st.meta.segs.first() {
            if s.last_ms >= old && total <= self.max_bytes {
                break;
            }
            let s = st.meta.segs.remove(0);
            total -= s.bytes;
            st.meta.floor = st.meta.floor.max(s.last);
            gone.push(s.first);
        }
        if gone.is_empty() {
            return Ok(None);
        }
        self.save(&st)?;
        for f in gone {
            fs::remove_file(seg_path(&self.dir, f))?;
        }
        Ok(Some(st.meta.floor))
    }

    /// The last commit of the segment that holds the changes right after `after`: how far one read from disk
    /// goes. `None` when the log has nothing after it.
    pub fn chunk_end(&self, after: Pos) -> Option<Pos> {
        let st = self.inner.lock();
        st.meta
            .segs
            .iter()
            .chain(st.open.as_ref().map(|(s, _, _)| s))
            .map(|s| s.last)
            .find(|&l| l > after)
    }

    /// The changes of the table `tid` in (from, to], read from the segments.
    pub fn read(&self, tid: u32, from: Pos, to: Pos) -> Result<Vec<Arc<Change>>> {
        let files: Vec<(PathBuf, u64)> = {
            let mut st = self.inner.lock();
            if let Some((_, w, _)) = st.open.as_mut() {
                w.flush()?;
            }
            let open = st.open.as_ref().map(|(s, _, good)| (s.first, s.last, *good));
            st.meta
                .segs
                .iter()
                .map(|s| (s.first, s.last, s.bytes))
                .chain(open)
                .filter(|&(first, last, _)| last > from && first <= to.0)
                .map(|(first, _, bytes)| (seg_path(&self.dir, first), bytes))
                .collect()
        };
        let mut out = vec![];
        for (path, bytes) in files {
            // Read up to the length known complete: the open segment may be in the middle of a write.
            let mut data = fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
            data.truncate(bytes as usize);
            let mut at = 0;
            while let Some((body, next)) = next_frame(&data, at) {
                at = next;
                if body.first() != Some(&CHANGE) {
                    continue;
                }
                let (t, pos) = peek_change(body)?;
                if t != tid || pos <= from {
                    continue;
                }
                if pos > to {
                    break;
                }
                out.push(Arc::new(decode_change(body)?));
            }
        }
        Ok(out)
    }

    fn save(&self, st: &Inner) -> Result<()> {
        let tmp = self.dir.join("meta.json.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(&st.meta)?)?;
        f.sync_all()?;
        fs::rename(&tmp, self.dir.join("meta.json"))?;
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
}

/// Writes one record; returns its size.
fn frame(w: &mut impl Write, body: &[u8]) -> Result<u64> {
    w.write_all(&(body.len() as u32).to_le_bytes())?;
    w.write_all(&crc32(body).to_le_bytes())?;
    w.write_all(body)?;
    Ok(8 + body.len() as u64)
}

/// The record at `at`, and where the next one starts; `None` at the end or at a torn or damaged record.
fn next_frame(data: &[u8], at: usize) -> Option<(&[u8], usize)> {
    let head = data.get(at..at + 8)?;
    let len = u32::from_le_bytes(head[..4].try_into().ok()?) as usize;
    let crc = u32::from_le_bytes(head[4..].try_into().ok()?);
    let body = data.get(at + 8..(at + 8).checked_add(len)?)?;
    (crc32(body) == crc).then_some((body, at + 8 + len))
}

/// How much of a segment is whole (up to its last commit), and that commit with its time.
fn scan(data: &[u8]) -> (usize, Option<(Pos, u64)>) {
    let (mut at, mut good, mut last) = (0, 0, None);
    while let Some((body, next)) = next_frame(data, at) {
        at = next;
        if body.first() == Some(&COMMIT) && body.len() >= 21 {
            let p0 = u64::from_le_bytes(body[1..9].try_into().expect("8 bytes"));
            let p1 = u32::from_le_bytes(body[9..13].try_into().expect("4 bytes"));
            let ms = u64::from_le_bytes(body[13..21].try_into().expect("8 bytes"));
            last = Some(((p0, p1), ms));
            good = at;
        }
    }
    (good, last)
}

fn put_blob(buf: &mut Vec<u8>, b: Option<&[u8]>) {
    match b {
        Some(b) => {
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
        }
        None => buf.extend_from_slice(&NONE.to_le_bytes()),
    }
}

fn encode_change(buf: &mut Vec<u8>, tid: u32, c: &Change, ms: u64) -> Result<()> {
    buf.push(CHANGE);
    buf.extend_from_slice(&tid.to_le_bytes());
    buf.extend_from_slice(&c.pos.0.to_le_bytes());
    buf.extend_from_slice(&c.pos.1.to_le_bytes());
    buf.extend_from_slice(&c.xid.to_le_bytes());
    buf.push(match c.op {
        Op::Insert => 0,
        Op::Update => 1,
        Op::Delete => 2,
        Op::Truncate => 3,
    });
    buf.extend_from_slice(&ms.to_le_bytes());
    let json = |r: &Option<Row>| r.as_ref().map(serde_json::to_vec).transpose();
    put_blob(buf, json(&c.new)?.as_deref());
    put_blob(buf, json(&c.old)?.as_deref());
    put_blob(buf, c.changed.as_ref().map(serde_json::to_vec).transpose()?.as_deref());
    let bson = |d: Option<&Document>| d.map(mongodb::bson::to_vec).transpose();
    let docs = c.docs.as_deref();
    put_blob(buf, bson(docs.and_then(|d| d.new.as_ref()))?.as_deref());
    put_blob(buf, bson(docs.and_then(|d| d.old.as_ref()))?.as_deref());
    Ok(())
}

/// The table id and position of a change record, without decoding its values.
fn peek_change(b: &[u8]) -> Result<(u32, Pos)> {
    anyhow::ensure!(b.len() >= 17, "a change record is too short");
    Ok((
        u32::from_le_bytes(b[1..5].try_into()?),
        (u64::from_le_bytes(b[5..13].try_into()?), u32::from_le_bytes(b[13..17].try_into()?)),
    ))
}

fn decode_change(b: &[u8]) -> Result<Change> {
    let (_, pos) = peek_change(b)?;
    let mut at = 17;
    let mut take = |n: usize| -> Result<&[u8]> {
        let s = b.get(at..at + n).context("a change record ends early")?;
        at += n;
        Ok(s)
    };
    let xid = u32::from_le_bytes(take(4)?.try_into()?);
    let op = match take(1)?[0] {
        0 => Op::Insert,
        1 => Op::Update,
        2 => Op::Delete,
        3 => Op::Truncate,
        k => bail!("a change record with operation {k}"),
    };
    take(8)?; // when it was written
    let mut blob = || -> Result<Option<&[u8]>> {
        let n = u32::from_le_bytes(take(4)?.try_into()?);
        if n == NONE {
            Ok(None)
        } else {
            take(n as usize).map(Some)
        }
    };
    let (new, old, changed, dn, dold) = (blob()?, blob()?, blob()?, blob()?, blob()?);
    let row = |b: Option<&[u8]>| b.map(serde_json::from_slice::<Row>).transpose();
    let doc = |b: Option<&[u8]>| b.map(mongodb::bson::from_slice::<Document>).transpose();
    let docs = match (doc(dn)?, doc(dold)?) {
        (None, None) => None,
        (new, old) => Some(Box::new(Docs { new, old })),
    };
    Ok(Change {
        pos,
        xid,
        op,
        new: row(new)?,
        old: row(old)?,
        changed: changed.map(serde_json::from_slice).transpose()?,
        docs,
        at: Instant::now(),
    })
}

/// CRC-32 (IEEE), to tell a torn or damaged record from a whole one.
fn crc32(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, e) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 != 0 { 0xEDB8_8320 ^ (c >> 1) } else { c >> 1 };
            }
            *e = c;
        }
        t
    });
    !data.iter().fold(!0u32, |c, &b| table[((c ^ b as u32) & 0xFF) as usize] ^ (c >> 8))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::doc;
    use serde_json::json;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("shapeline-disk-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn open(d: &Path) -> Disk {
        Disk::open(d, "owner", Duration::from_secs(3600), u64::MAX).unwrap()
    }

    fn row(v: serde_json::Value) -> Option<Row> {
        v.as_object().cloned()
    }

    fn insert(p: u64, i: u32, id: i64) -> Change {
        Change::new((p, i), 7, Op::Insert, row(json!({ "id": id, "n": 1.50, "tags": ["a"] })), None)
    }

    fn commit(d: &Disk, tid: u32, changes: &[Change], head: Pos) {
        let records: Vec<(u32, &Change)> = changes.iter().map(|c| (tid, c)).collect();
        d.append(&records, head).unwrap();
    }

    #[test]
    fn crc_is_ieee() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn changes_survive_reopening() {
        let p = dir("reopen");
        let d = open(&p);
        d.start((10, LAST)).unwrap();
        assert_eq!(d.table("\"public\".\"todos\"", (10, LAST), false).unwrap(), (0, (10, LAST)));
        assert_eq!(d.table("\"public\".\"lists\"", (12, LAST), false).unwrap(), (1, (12, LAST)));
        commit(&d, 0, &[insert(20, 0, 1), insert(20, 1, 2)], (20, LAST));
        let mut update = Change::new((30, 0), 8, Op::Update, row(json!({ "id": 1 })), row(json!({ "id": 1, "x": null })));
        update.changed = Some(vec!["x".into()]);
        update.docs = Some(Box::new(Docs {
            new: Some(doc! { "_id": 1, "at": mongodb::bson::DateTime::from_millis(5) }),
            old: None,
        }));
        commit(&d, 0, &[update], (30, LAST));
        commit(&d, 1, &[Change::new((40, 0), 9, Op::Truncate, None, None)], (40, LAST));
        d.sync().unwrap();
        drop(d);

        let d = open(&p);
        assert_eq!(d.head(), (40, LAST));
        assert_eq!(d.floor(), (10, LAST));
        assert_eq!(d.tables().len(), 2);
        // Tracked again at start: the table keeps its id and its start.
        assert_eq!(d.table("\"public\".\"todos\"", (40, LAST), true).unwrap(), (0, (10, LAST)));
        let all = d.read(0, (10, LAST), (40, LAST)).unwrap();
        assert_eq!(all.iter().map(|c| c.pos).collect::<Vec<_>>(), vec![(20, 0), (20, 1), (30, 0)]);
        assert_eq!(all[0].new, insert(20, 0, 1).new, "values keep their form, numbers too");
        assert_eq!(all[2].old, row(json!({ "id": 1, "x": null })));
        assert_eq!(all[2].changed.as_deref(), Some(&["x".to_string()][..]));
        assert_eq!(
            all[2]
                .docs
                .as_ref()
                .unwrap()
                .new
                .as_ref()
                .unwrap()
                .get_datetime("at")
                .unwrap()
                .timestamp_millis(),
            5
        );
        assert_eq!((all[2].xid, all[2].op), (8, Op::Update));
        assert_eq!(
            d.read(0, (20, 0), (30, 0)).unwrap().iter().map(|c| c.pos).collect::<Vec<_>>(),
            vec![(20, 1), (30, 0)]
        );
        assert_eq!(d.read(1, (10, LAST), (40, LAST)).unwrap()[0].op, Op::Truncate);
        // Tracked again later, after changes it missed: recorded from then on.
        assert_eq!(d.table("\"public\".\"lists\"", (45, LAST), false).unwrap(), (1, (45, LAST)));
        let _ = fs::remove_dir_all(&p);
    }

    #[test]
    fn a_torn_end_is_cut_off() {
        let p = dir("torn");
        let d = open(&p);
        d.start((1, LAST)).unwrap();
        d.table("t", (1, LAST), false).unwrap();
        commit(&d, 0, &[insert(5, 0, 1)], (5, LAST));
        d.sync().unwrap();
        drop(d);
        let seg = seg_path(&p, 5);
        let whole = fs::metadata(&seg).unwrap().len();
        // A change whose commit never made it, then half a record.
        let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
        let mut body = vec![];
        encode_change(&mut body, 0, &insert(6, 0, 2), 0).unwrap();
        frame(&mut f, &body).unwrap();
        f.write_all(&[9, 0, 0, 0, 1, 2]).unwrap();
        drop(f);

        let d = open(&p);
        assert_eq!(d.head(), (5, LAST));
        assert_eq!(fs::metadata(&seg).unwrap().len(), whole);
        commit(&d, 0, &[insert(7, 0, 3)], (7, LAST));
        d.sync().unwrap();
        let ids: Vec<Pos> = d.read(0, (1, LAST), (9, LAST)).unwrap().iter().map(|c| c.pos).collect();
        assert_eq!(ids, vec![(5, 0), (7, 0)]);
        let _ = fs::remove_dir_all(&p);
    }

    #[test]
    fn segments_rotate_and_old_ones_go() {
        let p = dir("rotate");
        let mut d = open(&p);
        d.segment_bytes = 300;
        d.start((1, LAST)).unwrap();
        d.table("t", (1, LAST), false).unwrap();
        for p in 2..30 {
            commit(&d, 0, &[insert(p, 0, p as i64)], (p, LAST));
        }
        d.sync().unwrap();
        let segs = d.inner.lock().meta.segs.len();
        assert!(segs > 3, "{segs} segments");
        // One read from disk goes to the end of a segment.
        let end = d.chunk_end((1, LAST)).unwrap();
        assert!(end > (2, LAST) && end < (29, LAST), "{end:?}");
        assert_eq!(d.chunk_end((29, LAST)), None);
        assert_eq!(d.read(0, (1, LAST), (29, LAST)).unwrap().len(), 28);
        drop(d);

        // Reopened: the closed segments from the meta, the open one scanned.
        let mut d = Disk::open(&p, "owner", Duration::from_secs(3600), 900).unwrap();
        d.segment_bytes = 300;
        assert_eq!(d.head(), (29, LAST));
        let floor = d.prune().unwrap().expect("over the size limit");
        assert_eq!(d.floor(), floor);
        let left = d.read(0, floor, (29, LAST)).unwrap();
        assert_eq!(left.first().unwrap().pos, (floor.0 + 1, 0), "nothing missing after the floor");
        assert_eq!(left.len() as u64, 29 - floor.0);
        drop(d);
        let d = open(&p);
        assert_eq!((d.floor(), d.head()), (floor, (29, LAST)));
        let _ = fs::remove_dir_all(&p);
    }

    #[test]
    fn a_log_of_another_database_is_discarded() {
        let p = dir("owner");
        let d = open(&p);
        d.start((1, LAST)).unwrap();
        d.table("t", (1, LAST), false).unwrap();
        commit(&d, 0, &[insert(5, 0, 1)], (5, LAST));
        d.sync().unwrap();
        drop(d);
        let d = Disk::open(&p, "other", Duration::from_secs(3600), u64::MAX).unwrap();
        assert_eq!((d.head(), d.tables().len()), ((0, 0), 0));
        assert!(!seg_path(&p, 5).exists());
        d.start((8, LAST)).unwrap();
        assert_eq!(d.floor(), (8, LAST));
        let _ = fs::remove_dir_all(&p);
    }

    #[test]
    fn reset_forgets_everything() {
        let p = dir("reset");
        let d = open(&p);
        d.start((1, LAST)).unwrap();
        d.table("t", (1, LAST), false).unwrap();
        commit(&d, 0, &[insert(5, 0, 1)], (5, LAST));
        d.reset((100, LAST)).unwrap();
        assert_eq!((d.head(), d.floor()), ((100, LAST), (100, LAST)));
        assert_eq!(d.tables()[0].since, (100, LAST));
        assert!(d.read(0, (0, 0), (200, LAST)).unwrap().is_empty());
        commit(&d, 0, &[insert(105, 0, 1)], (105, LAST));
        d.sync().unwrap();
        drop(d);
        assert_eq!(open(&p).read(0, (100, LAST), (200, LAST)).unwrap().len(), 1);
        let _ = fs::remove_dir_all(&p);
    }
}
