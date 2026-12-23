//! First loads in parts, and the parts kept for the next clients of a shape.
//!
//! A first load of a shape reads its rows from the database a part (`CHUNK_ROWS` rows) at a time. Its parts are
//! kept in memory, up to `SNAPSHOT_MAX_MB` over all shapes, so that the clients that load the same shape in the
//! next `SNAPSHOT_KEEP_SECONDS` get the same parts, read once, and follow the shape from the same offset: what
//! changed since comes from the shape's log, as it would for a client that took that long to load. A kept part
//! never changes, so a caching proxy may keep it as long as it likes.
//!
//! When the budget runs out, the least recently used loads are dropped (their clients still loading load again),
//! and a load too big for the budget on its own stops keeping parts: its later parts are read for each request,
//! as they were before parts were kept.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use parking_lot::Mutex;
use tokio::sync::OwnedMutexGuard;

use crate::engine::Pos;

/// A part as it was answered, kept for the next clients.
pub struct Part {
    pub body: Bytes,
    /// `electric-offset`: the next part's, or for the last part the offset to follow the shape from.
    pub offset: String,
    pub last: bool,
    /// The smallest position of this part and those before it: the shape's changes after it reach a client.
    pub pos: Pos,
}

/// What a request for part `k` of a load gets.
pub enum Next {
    /// The part, kept.
    Kept(Arc<Part>),
    /// The part must be read: after this start, with the smallest position of the parts before it. A load that
    /// keeps its parts holds `guard` meanwhile, so the clients waiting for the part share one read.
    Read {
        after: Option<String>,
        before: Option<Pos>,
        guard: Option<OwnedMutexGuard<()>>,
    },
    /// The load is unknown (another instance, a restart, dropped) or has no such part: load the shape again.
    Gone,
}

pub struct Loads {
    max_bytes: usize,
    keep: Duration,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    by_handle: HashMap<String, Load>,
    /// The load that new clients of a shape join, by shape (the handle's base).
    joinable: HashMap<String, String>,
    /// Bytes of all kept parts.
    bytes: usize,
}

struct Load {
    base: String,
    born: Instant,
    used: Instant,
    /// Where each part starts (as the source reads it back), with the smallest position of the parts before it.
    starts: Vec<(Option<String>, Option<Pos>)>,
    /// Parts `0..kept.len()`, answered as they are from now on.
    kept: Vec<Arc<Part>>,
    kept_bytes: usize,
    /// Whether the parts read from now on are kept too.
    keeping: bool,
    reading: Arc<tokio::sync::Mutex<()>>,
}

impl Loads {
    pub fn new(max_bytes: usize, keep: Duration) -> Self {
        Loads {
            max_bytes,
            keep,
            inner: Default::default(),
        }
    }

    /// The load a new client of the shape `base` gets: the shape's shared load when it is recent and `ok` accepts
    /// the position its parts so far are consistent with (`None` before the first part), else a new one, `fresh`.
    pub fn begin(&self, base: &str, fresh: String, ok: impl FnOnce(Option<Pos>) -> bool) -> (String, bool) {
        let mut i = self.inner.lock();
        if let Some(l) = i.joinable.get(base).and_then(|h| i.by_handle.get(h)) {
            if l.keeping && l.born.elapsed() < self.keep && ok(l.kept.last().map(|p| p.pos)) {
                return (i.joinable[base].clone(), true);
            }
        }
        let keeping = self.max_bytes > 0;
        let now = Instant::now();
        i.by_handle.insert(
            fresh.clone(),
            Load {
                base: base.to_owned(),
                born: now,
                used: now,
                starts: vec![(None, None)],
                kept: vec![],
                kept_bytes: 0,
                keeping,
                reading: Default::default(),
            },
        );
        if keeping {
            i.joinable.insert(base.to_owned(), fresh.clone());
        }
        (fresh, false)
    }

    /// What to answer for part `k` of the load `handle`.
    pub async fn next(&self, handle: &str, k: usize) -> Next {
        let lock = {
            let mut i = self.inner.lock();
            match i.by_handle.get_mut(handle) {
                None => return Next::Gone,
                Some(l) => {
                    l.used = Instant::now();
                    if let Some(p) = l.kept.get(k) {
                        return Next::Kept(p.clone());
                    }
                    if k >= l.starts.len() {
                        return Next::Gone;
                    }
                    if !l.keeping {
                        let (after, before) = l.starts[k].clone();
                        return Next::Read { after, before, guard: None };
                    }
                    l.reading.clone()
                }
            }
        };
        let guard = lock.lock_owned().await;
        // Another client may have read it meanwhile.
        let i = self.inner.lock();
        match i.by_handle.get(handle) {
            None => Next::Gone,
            Some(l) if k < l.kept.len() => Next::Kept(l.kept[k].clone()),
            Some(l) if k < l.starts.len() => {
                let (after, before) = l.starts[k].clone();
                Next::Read {
                    after,
                    before,
                    guard: Some(guard),
                }
            }
            Some(_) => Next::Gone,
        }
    }

    /// Notes part `k` of the load, just read: where the next part starts (`None` after the last), and the part as
    /// answered. Says whether the part is kept (and so never changes).
    pub fn read(&self, handle: &str, k: usize, next: Option<String>, part: Part) -> bool {
        let mut i = self.inner.lock();
        let Some(l) = i.by_handle.get_mut(handle) else {
            return false;
        };
        if let Some(next) = next {
            // Clients that share a handle through a cache read the parts at their own pace: a part read again that
            // ends where it did before leaves the later parts as they are. One that ends elsewhere (rows changed)
            // starts them again, and a client further on loads the shape again. (Kept parts are never read again.)
            if l.starts.get(k + 1).and_then(|s| s.0.as_ref()) != Some(&next) {
                l.starts.truncate(k + 1);
                l.starts.push((Some(next), Some(part.pos)));
            }
        }
        if !l.keeping || k != l.kept.len() {
            return false;
        }
        let size = part.body.len();
        let own = l.kept_bytes;
        if own + size > self.max_bytes {
            // Too big for the budget on its own: keep what it has, read the rest for each request.
            l.keeping = false;
            let base = l.base.clone();
            if i.joinable.get(&base).is_some_and(|h| h == handle) {
                i.joinable.remove(&base);
            }
            return false;
        }
        // Make room by dropping the loads used longest ago.
        while i.bytes + size > self.max_bytes {
            let oldest = i
                .by_handle
                .iter()
                .filter(|(h, l)| l.kept_bytes > 0 && h.as_str() != handle)
                .min_by_key(|(_, l)| l.used)
                .map(|(h, _)| h.clone());
            let Some(h) = oldest else { break };
            i.drop_load(&h);
        }
        let l = i.by_handle.get_mut(handle).expect("not dropped");
        l.kept.push(Arc::new(part));
        l.kept_bytes += size;
        i.bytes += size;
        true
    }

    /// Forgets a load that can't go on (its snapshot is gone).
    pub fn forget(&self, handle: &str) {
        self.inner.lock().drop_load(handle);
    }

    /// Drops the loads nobody asked for in a while: kept parts after `SNAPSHOT_KEEP_SECONDS`, the starts of the
    /// others after 5 minutes.
    pub fn sweep(&self) {
        let mut i = self.inner.lock();
        let old: Vec<String> = i
            .by_handle
            .iter()
            .filter(|(_, l)| l.used.elapsed() >= if l.kept_bytes > 0 { self.keep } else { Duration::from_secs(300) })
            .map(|(h, _)| h.clone())
            .collect();
        for h in old {
            i.drop_load(&h);
        }
    }

    /// Bytes of the parts kept.
    pub fn bytes(&self) -> usize {
        self.inner.lock().bytes
    }
}

impl Inner {
    fn drop_load(&mut self, handle: &str) {
        if let Some(l) = self.by_handle.remove(handle) {
            self.bytes -= l.kept_bytes;
            if self.joinable.get(&l.base).is_some_and(|h| h == handle) {
                self.joinable.remove(&l.base);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(n: usize, pos: u64, last: bool) -> Part {
        Part {
            body: Bytes::from(vec![b'x'; n]),
            offset: String::new(),
            last,
            pos: (pos, 0),
        }
    }

    async fn read(loads: &Loads, h: &str, k: usize) -> Option<(Option<String>, bool)> {
        match loads.next(h, k).await {
            Next::Read { after, guard, .. } => Some((after, guard.is_some())),
            _ => None,
        }
    }

    #[tokio::test]
    async fn clients_of_a_shape_share_the_parts() {
        let loads = Loads::new(1000, Duration::from_secs(60));
        let (a, joined) = loads.begin("r-1", "r-1-a".into(), |_| true);
        assert!(!joined);
        assert_eq!(read(&loads, &a, 0).await, Some((None, true)));
        assert!(loads.read(&a, 0, Some("k4".into()), part(100, 7, false)));
        // A second client joins and gets part 0 as kept; part 1 is read after where part 0 ended.
        let (b, joined) = loads.begin("r-1", "r-1-b".into(), |pos| pos == Some((7, 0)));
        assert_eq!((b.as_str(), joined), ("r-1-a", true));
        assert!(matches!(loads.next(&b, 0).await, Next::Kept(p) if p.pos == (7, 0)));
        assert_eq!(read(&loads, &b, 1).await, Some((Some("k4".into()), true)));
        assert!(loads.read(&a, 1, None, part(100, 7, true)));
        assert!(matches!(loads.next(&a, 2).await, Next::Gone));
        assert_eq!(loads.bytes(), 200);
        // A load whose position is no longer good (changes not kept since) isn't joined.
        let (c, joined) = loads.begin("r-1", "r-1-c".into(), |_| false);
        assert_eq!((c.as_str(), joined), ("r-1-c", false));
        // An unknown load: load again.
        assert!(matches!(loads.next("r-1-x", 1).await, Next::Gone));
    }

    #[tokio::test]
    async fn the_budget_drops_old_loads_and_stops_keeping_big_ones() {
        let loads = Loads::new(250, Duration::from_secs(60));
        let (a, _) = loads.begin("r-1", "r-1-a".into(), |_| true);
        assert!(loads.read(&a, 0, None, part(100, 1, true)));
        let (b, _) = loads.begin("r-2", "r-2-b".into(), |_| true);
        assert!(loads.read(&b, 0, None, part(100, 1, true)));
        // A third needs room: the load used longest ago goes, and its clients load again.
        let (c, _) = loads.begin("r-3", "r-3-c".into(), |_| true);
        let _ = loads.next(&b, 0).await;
        assert!(loads.read(&c, 0, Some("k".into()), part(100, 1, false)));
        assert!(matches!(loads.next(&a, 0).await, Next::Gone));
        assert!(matches!(loads.next(&b, 0).await, Next::Kept(_)));
        // Past the budget on its own: it keeps its first part, reads the rest per request, and nobody joins it.
        assert_eq!(read(&loads, &c, 1).await, Some((Some("k".into()), true)));
        assert!(!loads.read(&c, 1, None, part(200, 1, true)));
        assert!(matches!(loads.next(&c, 0).await, Next::Kept(_)));
        assert_eq!(read(&loads, &c, 1).await, Some((Some("k".into()), false)));
        assert!(!loads.begin("r-3", "r-3-d".into(), |_| true).1);
        assert_eq!(loads.bytes(), 200);
    }

    #[tokio::test]
    async fn without_a_budget_every_client_reads() {
        let loads = Loads::new(0, Duration::from_secs(60));
        let (a, _) = loads.begin("r-1", "r-1-a".into(), |_| true);
        assert_eq!(read(&loads, &a, 0).await, Some((None, false)));
        assert!(!loads.read(&a, 0, Some("k".into()), part(10, 1, false)));
        assert!(!loads.begin("r-1", "r-1-b".into(), |_| true).1);
        assert_eq!(read(&loads, &a, 1).await, Some((Some("k".into()), false)));
    }
}
