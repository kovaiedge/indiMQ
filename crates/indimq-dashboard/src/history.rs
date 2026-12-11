//! Metrics history for the overview charts: 30 days in three tiers, kept in
//! memory and (optionally) in a small redb file so it survives restarts.
//!
//! | tier | step      | kept                      |
//! |------|-----------|---------------------------|
//! | raw  | sample    | 1 day                     |
//! | 1m   | 1 minute  | 7 days                    |
//! | 5m   | 5 minutes | `metrics_days` (30)       |
//!
//! A point holds gauges (connections, sessions, subscriptions, retained;
//! last value and the peak for connections) and counters as deltas over the
//! point (messages, bytes, drops), so points of any width can be merged and
//! turned into per-second rates.

use std::{collections::VecDeque, path::Path};

use redb::{Database, DatabaseError, ReadableDatabase, ReadableTable, TableDefinition};
use serde_json::{json, Value};
use tracing::warn;

const MIN: u64 = 60_000;
const DAY: u64 = 86_400_000;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Point {
    /// Start of the point, unix ms.
    pub t: u64,
    /// Milliseconds the counters cover.
    pub span: u64,
    pub connected: u64,
    pub connected_max: u64,
    pub sessions: u64,
    pub subscriptions: u64,
    pub retained: u64,
    pub msgs_in: u64,
    pub msgs_out: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub dropped: u64,
    /// Per drop reason, in `indimq::DropReason::ALL` order.
    pub drops: [u64; REASONS],
}

pub(crate) const REASONS: usize = 9;
const FIELDS: usize = 12;
const FIELDS_V2: usize = FIELDS + REASONS;

impl Point {
    fn encode(&self) -> [u8; FIELDS_V2 * 8] {
        let v = [
            self.t,
            self.span,
            self.connected,
            self.connected_max,
            self.sessions,
            self.subscriptions,
            self.retained,
            self.msgs_in,
            self.msgs_out,
            self.bytes_in,
            self.bytes_out,
            self.dropped,
        ];
        let mut out = [0u8; FIELDS_V2 * 8];
        for (i, x) in v.iter().chain(self.drops.iter()).enumerate() {
            out[i * 8..i * 8 + 8].copy_from_slice(&x.to_le_bytes());
        }
        out
    }

    /// Reads both layouts (before and after per-reason drops were added).
    fn decode(b: &[u8]) -> Option<Point> {
        if b.len() != FIELDS * 8 && b.len() != FIELDS_V2 * 8 {
            return None;
        }
        let g = |i: usize| u64::from_le_bytes(b[i * 8..i * 8 + 8].try_into().unwrap());
        Some(Point {
            t: g(0),
            span: g(1),
            connected: g(2),
            connected_max: g(3),
            sessions: g(4),
            subscriptions: g(5),
            retained: g(6),
            msgs_in: g(7),
            msgs_out: g(8),
            bytes_in: g(9),
            bytes_out: g(10),
            dropped: g(11),
            drops: std::array::from_fn(|i| if b.len() == FIELDS_V2 * 8 { g(FIELDS + i) } else { 0 }),
        })
    }

    /// Fold a later point into this one.
    fn merge(&mut self, o: &Point) {
        self.span += o.span;
        self.connected = o.connected;
        self.connected_max = self.connected_max.max(o.connected_max);
        self.sessions = o.sessions;
        self.subscriptions = o.subscriptions;
        self.retained = o.retained;
        self.msgs_in += o.msgs_in;
        self.msgs_out += o.msgs_out;
        self.bytes_in += o.bytes_in;
        self.bytes_out += o.bytes_out;
        self.dropped += o.dropped;
        for (a, b) in self.drops.iter_mut().zip(o.drops) {
            *a += b;
        }
    }

    fn json(&self) -> Value {
        let secs = (self.span as f64 / 1000.0).max(0.001);
        let r = |x: u64| ((x as f64 / secs) * 100.0).round() / 100.0;
        json!({
            "t": self.t, "connected": self.connected, "connected_max": self.connected_max, "sessions": self.sessions,
            "subscriptions": self.subscriptions, "retained": self.retained,
            "msgs_in": r(self.msgs_in), "msgs_out": r(self.msgs_out), "bytes_in": r(self.bytes_in), "bytes_out": r(self.bytes_out),
            "dropped": r(self.dropped), "dropped_total": self.dropped, "msgs_in_total": self.msgs_in, "msgs_out_total": self.msgs_out,
            "no_subscribers": r(self.drops[0]),
            "drops": indimq::DropReason::ALL.iter().zip(self.drops).map(|(k, v)| (k.name().to_string(), json!(r(v)))).collect::<serde_json::Map<_, _>>(),
            "drops_total": indimq::DropReason::ALL.iter().zip(self.drops).map(|(k, v)| (k.name().to_string(), json!(v))).collect::<serde_json::Map<_, _>>(),
        })
    }
}

struct Tier {
    name: &'static str,
    step: u64,
    keep: u64,
    points: VecDeque<Point>,
    /// Bucket being filled (not yet in `points`).
    open: Option<Point>,
}

const TABLES: [TableDefinition<u64, &[u8]>; 3] = [TableDefinition::new("raw"), TableDefinition::new("m1"), TableDefinition::new("m5")];

pub(crate) struct History {
    tiers: [Tier; 3],
    db: Option<Database>,
    last_trim: u64,
}

/// Ranges the UI offers, in ms.
pub(crate) fn parse_range(s: &str) -> Option<u64> {
    let (n, unit) = s.split_at(s.len().checked_sub(1)?);
    let n: u64 = n.parse().ok().filter(|n| *n > 0)?;
    match unit {
        "m" => Some(n * MIN),
        "h" => Some(n * 60 * MIN),
        "d" => Some(n * DAY),
        _ => None,
    }
}

impl History {
    pub fn new(path: Option<&Path>, days: u32) -> History {
        let days = days.clamp(1, 366) as u64;
        let tier = |name, step, keep| Tier { name, step, keep, points: VecDeque::new(), open: None };
        let mut h =
            History { tiers: [tier("raw", 0, DAY), tier("1m", MIN, (7 * DAY).min(days * DAY)), tier("5m", 5 * MIN, days * DAY)], db: None, last_trim: 0 };
        if let Some(p) = path {
            if let Some(dir) = p.parent() {
                let _ = std::fs::create_dir_all(dir);
            }
            match create(p) {
                Ok(db) => {
                    h.load(&db);
                    h.db = Some(db);
                }
                Err(e) => warn!(path = %p.display(), "metrics history kept in memory only: {e}"),
            }
        }
        h
    }

    fn load(&mut self, db: &Database) {
        let Ok(tx) = db.begin_read() else { return };
        let cutoff = crate::now_ms();
        for (i, def) in TABLES.iter().enumerate() {
            let Ok(t) = tx.open_table(*def) else { continue };
            let from = cutoff.saturating_sub(self.tiers[i].keep);
            let Ok(it) = t.range(from..) else { continue };
            for (_, v) in it.flatten() {
                if let Some(p) = Point::decode(v.value()) {
                    self.tiers[i].points.push_back(p);
                }
            }
        }
    }

    /// Record one sample point (raw tier) and roll it up.
    pub fn push(&mut self, p: Point) {
        let mut done: Vec<(usize, Point)> = vec![(0, p)];
        for i in 1..3 {
            let step = self.tiers[i].step;
            let start = p.t - p.t % step;
            let tier = &mut self.tiers[i];
            match &mut tier.open {
                Some(o) if o.t == start => o.merge(&p),
                open => {
                    if let Some(o) = open.take() {
                        done.push((i, o));
                    }
                    *open = Some(Point { t: start, ..p });
                }
            }
        }
        for (i, q) in &done {
            self.tiers[*i].points.push_back(*q);
        }
        if let Some(db) = &self.db {
            if let Err(e) = write(db, &done) {
                warn!("metrics history write failed: {e}");
            }
        }
        if p.t >= self.last_trim + 3_600_000 {
            self.last_trim = p.t;
            self.trim(p.t);
        }
    }

    fn trim(&mut self, now: u64) {
        for (i, t) in self.tiers.iter_mut().enumerate() {
            let cutoff = now.saturating_sub(t.keep);
            while t.points.front().is_some_and(|p| p.t < cutoff) {
                t.points.pop_front();
            }
            if let Some(db) = &self.db {
                let r = (|| -> Result<(), Box<redb::Error>> {
                    let tx = db.begin_write().map_err(boxed)?;
                    {
                        let mut tb = tx.open_table(TABLES[i]).map_err(boxed)?;
                        tb.retain_in(..cutoff, |_, _| false).map_err(boxed)?;
                    }
                    tx.commit().map_err(boxed)?;
                    Ok(())
                })();
                if let Err(e) = r {
                    warn!(tier = t.name, "metrics history trim failed: {e}");
                }
            }
        }
    }

    /// Points for the last `range` ms, merged to at most `max` buckets.
    pub fn query(&self, now: u64, range: u64, max: usize) -> Value {
        let from = now.saturating_sub(range);
        // Finest tier that keeps the whole range (raw also needs few enough
        // points not to be wasteful).
        let ti = self.tiers.iter().position(|t| t.keep >= range).unwrap_or(2);
        let tier = &self.tiers[ti];
        let src = tier.points.iter().chain(tier.open.iter()).filter(|p| p.t >= from);
        let max = max.clamp(10, 5000) as u64;
        let step = (range / max).max(tier.step).max(1);
        let mut out: Vec<Point> = Vec::new();
        for p in src {
            let b = p.t - p.t % step;
            match out.last_mut() {
                Some(l) if l.t == b => l.merge(p),
                _ => out.push(Point { t: b, ..*p }),
            }
        }
        json!({
            "range_ms": range, "from": from, "to": now, "tier": tier.name, "step_secs": step / 1000,
            "points": out.iter().map(Point::json).collect::<Vec<_>>(),
        })
    }

    #[cfg(test)]
    fn len(&self, tier: usize) -> usize {
        self.tiers[tier].points.len()
    }
}

impl Drop for History {
    /// Makes the last non-durable samples durable.
    fn drop(&mut self) {
        if let Some(tx) = self.db.as_ref().and_then(|db| db.begin_write().ok()) {
            let _ = tx.commit();
        }
    }
}

fn write(db: &Database, pts: &[(usize, Point)]) -> Result<(), Box<redb::Error>> {
    let mut tx = db.begin_write().map_err(boxed)?;
    // No fsync per sample: raw samples stay in memory until a minute rolls
    // up, so a crash loses at most the last minute of raw samples.
    if pts.len() < 2 {
        tx.set_durability(redb::Durability::None).map_err(boxed)?;
    }
    for (i, p) in pts {
        let mut t = tx.open_table(TABLES[*i]).map_err(boxed)?;
        t.insert(p.t, &p.encode()[..]).map_err(boxed)?;
    }
    tx.commit().map_err(boxed)?;
    Ok(())
}

/// Opens or creates the history file. A file from redb 2 (before v0.1.0)
/// can't be read any more: it is moved aside to `<name>.v2.bak`.
fn create(p: &Path) -> Result<Database, DatabaseError> {
    match Database::create(p) {
        Err(DatabaseError::UpgradeRequired(_)) => {
            let mut bak = p.as_os_str().to_owned();
            bak.push(".v2.bak");
            warn!(path = %p.display(), "metrics history: old file format, moved aside to .v2.bak");
            std::fs::rename(p, &bak).map_err(|x| DatabaseError::Storage(x.into()))?;
            Database::create(p)
        }
        r => r,
    }
}

fn boxed(e: impl Into<redb::Error>) -> Box<redb::Error> {
    Box::new(e.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pt(t: u64, n: u64) -> Point {
        Point { t, span: 10_000, connected: n, connected_max: n, msgs_in: 100, dropped: 1, ..Default::default() }
    }

    #[test]
    fn ranges() {
        assert_eq!(parse_range("1h"), Some(3_600_000));
        assert_eq!(parse_range("30d"), Some(30 * DAY));
        assert_eq!(parse_range("x"), None);
        assert_eq!(parse_range("0d"), None);
    }

    #[test]
    fn rollup_query_and_reload() {
        let dir = std::env::temp_dir().join(format!("indimq-hist-{}", std::process::id()));
        let path = dir.join("m.redb");
        let _ = std::fs::remove_file(&path);
        let now = crate::now_ms();
        let start = now - now % (5 * MIN) - 20 * MIN;
        {
            let mut h = History::new(Some(&path), 30);
            for i in 0..120u64 {
                h.push(pt(start + i * 10_000, i));
            }
            assert_eq!(h.len(0), 120);
            assert_eq!(h.len(1), 19); // 20 minutes, the last one still open
            let q = h.query(start + 1_200_000, 3_600_000, 720);
            let pts = q["points"].as_array().unwrap();
            assert_eq!(q["tier"], "raw");
            assert_eq!(pts.len(), 120);
            assert_eq!(pts[0]["msgs_in"], 10.0);
            let q = h.query(start + 1_200_000, 7 * DAY, 720);
            assert_eq!(q["tier"], "1m");
            let p = &q["points"].as_array().unwrap()[0];
            assert_eq!(p["msgs_in"], 10.0); // still per second after merging
            assert!(p["connected_max"].as_u64().unwrap() >= p["connected"].as_u64().unwrap());
        }
        let h = History::new(Some(&path), 30);
        assert_eq!(h.len(0), 120);
        assert_eq!(h.len(1), 19);
        let _ = std::fs::remove_dir_all(dir);
    }
}
