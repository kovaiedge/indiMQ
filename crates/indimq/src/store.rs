//! Persistence: retained messages, persistent sessions (subscriptions,
//! offline queue, unacknowledged in-flight state) and delayed messages, kept
//! in an embedded [redb](https://docs.rs/redb) database.
//!
//! The broker never waits for the disk on the publish path. Changes are sent
//! to a writer thread that applies them in one transaction per batch (group
//! commit): a batch is committed `flush_interval` after its first change, or
//! sooner once it holds `max_batch` changes. Every commit is atomic and, with
//! `fsync` on, durable, so after a crash the database is the state as of the
//! last commit: at most one flush interval of changes can be lost. With
//! `fsync` off, commits reach the disk at most [`LAZY_SYNC`] apart, so a
//! crash can lose up to that much.
//!
//! What is stored, and when:
//!
//! | Data | Written |
//! |---|---|
//! | retained message | on every retained publish / clear |
//! | session record (expiry, identity, parked in-flight window) | on connect and disconnect of a persistent session |
//! | subscription | on subscribe / unsubscribe of a persistent session |
//! | offline queue | each QoS 1/2 message queued while the client is offline, and the full queue at disconnect |
//! | delayed message | when scheduled, removed when published |
//!
//! Messages in the live send pipeline of a *connected* client are memory
//! only: after a crash they are not redelivered.

// Decoders are only used by the redb backend.
#![cfg_attr(not(feature = "persist"), allow(dead_code))]

use std::{
    io,
    path::PathBuf,
    sync::{mpsc, Arc},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use indimq_codec::{QoS, Str, SubOptions};

use crate::{
    session::{Delivery, Inflight, Parked, SubRecord},
    ClientInfo, Message,
};

/// Where and how the broker persists state.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    /// Database file (created if missing, with its parent directory).
    pub path: PathBuf,
    /// Group-commit window: a change is committed at most this long after it
    /// was made.
    pub flush_interval: Duration,
    /// Commit early once this many changes are pending.
    pub max_batch: usize,
    /// fsync every commit. Off trades durability for speed: commits are made
    /// durable at most one second apart, so a crash can lose up to a second
    /// of changes.
    pub fsync: bool,
}

/// With `fsync` off, the longest a commit stays in memory before the next
/// durable commit.
pub const LAZY_SYNC: Duration = Duration::from_secs(1);

impl StoreConfig {
    pub fn new(path: impl Into<PathBuf>) -> StoreConfig {
        StoreConfig { path: path.into(), flush_interval: Duration::from_millis(20), max_batch: 4096, fsync: true }
    }
}

pub(crate) enum Op {
    Retain(Str, Option<Vec<u8>>),
    Session(Arc<str>, Vec<u8>),
    DropSession(Arc<str>),
    Sub(Arc<str>, String, Option<Vec<u8>>),
    QueueClear(Arc<str>),
    QueuePush(Arc<str>, u64, Vec<u8>),
    QueueReplace(Arc<str>, Vec<Vec<u8>>),
    Delayed(u64, Option<Vec<u8>>),
    Flush(mpsc::Sender<()>),
    Close(mpsc::Sender<()>),
}

/// Handle to the writer thread.
pub(crate) struct Store {
    tx: mpsc::SyncSender<Op>,
}

impl Store {
    #[inline]
    fn send(&self, op: Op) {
        // Fails only after `close`, when nothing more should be written.
        let _ = self.tx.send(op);
    }

    pub(crate) fn retain(&self, topic: &Str, msg: Option<&Message>) {
        self.send(Op::Retain(topic.clone(), msg.map(encode_message)));
    }

    pub(crate) fn session(&self, id: &Arc<str>, rec: Vec<u8>) {
        self.send(Op::Session(id.clone(), rec));
    }

    pub(crate) fn drop_session(&self, id: &Arc<str>) {
        self.send(Op::DropSession(id.clone()));
    }

    pub(crate) fn sub(&self, id: &Arc<str>, filter: &str, rec: Option<&SubRecord>) {
        self.send(Op::Sub(id.clone(), filter.to_owned(), rec.map(encode_sub)));
    }

    pub(crate) fn queue_clear(&self, id: &Arc<str>) {
        self.send(Op::QueueClear(id.clone()));
    }

    pub(crate) fn queue_push(&self, id: &Arc<str>, seq: u64, d: &Delivery) {
        self.send(Op::QueuePush(id.clone(), seq, encode_delivery(d)));
    }

    pub(crate) fn queue_replace<'a>(&self, id: &Arc<str>, items: impl Iterator<Item = &'a Delivery>) {
        self.send(Op::QueueReplace(id.clone(), items.map(encode_delivery).collect()));
    }

    pub(crate) fn delayed(&self, seq: u64, rec: Option<Vec<u8>>) {
        self.send(Op::Delayed(seq, rec));
    }

    /// Commit everything sent so far and wait for it. Blocking.
    pub(crate) fn flush(&self) -> bool {
        let (tx, rx) = mpsc::channel();
        self.tx.send(Op::Flush(tx)).is_ok() && rx.recv().is_ok()
    }

    /// Commit, close the database file and stop the writer. Blocking.
    pub(crate) fn close(&self) {
        let (tx, rx) = mpsc::channel();
        if self.tx.send(Op::Close(tx)).is_ok() {
            let _ = rx.recv();
        }
    }
}

/// State read back at startup.
#[derive(Default)]
pub(crate) struct Loaded {
    pub retained: Vec<Message>,
    pub sessions: Vec<LoadedSession>,
    pub delayed: Vec<(u64, DelayedRecord)>,
}

pub(crate) struct LoadedSession {
    pub client_id: Arc<str>,
    pub expiry: u32,
    /// How long it has been offline; `None` if it was connected when the
    /// broker stopped (counted as disconnected at startup).
    pub offline_for: Option<Duration>,
    pub info: ClientInfo,
    pub parked: Parked,
    pub subs: Vec<(String, SubRecord)>,
    pub queue: Vec<Delivery>,
    pub next_seq: u64,
}

pub(crate) struct DelayedRecord {
    pub due: SystemTime,
    pub from: ClientInfo,
    pub msg: Message,
}

/// Open (or create) the database, read it back and start the writer.
#[cfg(feature = "persist")]
pub(crate) fn open(cfg: &StoreConfig) -> io::Result<(Arc<Store>, Loaded)> {
    db::open(cfg)
}

#[cfg(not(feature = "persist"))]
pub(crate) fn open(_cfg: &StoreConfig) -> io::Result<(Arc<Store>, Loaded)> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "indimq was built without the `persist` feature"))
}

// Error paths run on the writer thread only and are rare: size is irrelevant.
#[cfg(feature = "persist")]
#[allow(clippy::result_large_err)]
mod db {
    use std::{collections::HashMap, thread};

    use redb::{Database, DatabaseError, Durability, ReadableDatabase, ReadableTable, TableDefinition};
    use tracing::{error, info, warn};

    use super::*;

    const RETAINED: TableDefinition<&str, &[u8]> = TableDefinition::new("retained");
    const SESSIONS: TableDefinition<&str, &[u8]> = TableDefinition::new("sessions");
    const SUBS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("subs");
    const QUEUE: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("queue");
    const DELAYED: TableDefinition<u64, &[u8]> = TableDefinition::new("delayed");

    fn e(x: impl std::fmt::Display) -> io::Error {
        io::Error::other(format!("store: {x}"))
    }

    pub(super) fn open(cfg: &StoreConfig) -> io::Result<(Arc<Store>, Loaded)> {
        if let Some(dir) = cfg.path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        let db = create(&cfg.path).map_err(|x| io::Error::other(format!("store {}: {x}", cfg.path.display())))?;
        // Make sure every table exists so reads never fail on a new file.
        let w = db.begin_write().map_err(e)?;
        w.open_table(RETAINED).map_err(e)?;
        w.open_table(SESSIONS).map_err(e)?;
        w.open_table(SUBS).map_err(e)?;
        w.open_table(QUEUE).map_err(e)?;
        w.open_table(DELAYED).map_err(e)?;
        w.commit().map_err(e)?;
        let loaded = load(&db)?;
        info!(
            path = %cfg.path.display(),
            retained = loaded.retained.len(),
            sessions = loaded.sessions.len(),
            delayed = loaded.delayed.len(),
            "store opened"
        );
        let (tx, rx) = mpsc::sync_channel(65_536);
        let c = cfg.clone();
        thread::Builder::new().name("indimq-store".into()).spawn(move || writer(db, rx, c))?;
        Ok((Arc::new(Store { tx }), loaded))
    }

    /// Opens or creates the database. A file from redb 2 (IndiMQ before
    /// v0.1.0) cannot be read any more: it is renamed to `<name>.v2.bak` and a
    /// new one is started.
    fn create(path: &std::path::Path) -> Result<Database, DatabaseError> {
        match Database::create(path) {
            Err(DatabaseError::UpgradeRequired(v)) => {
                let mut bak = path.as_os_str().to_owned();
                bak.push(".v2.bak");
                let bak = std::path::PathBuf::from(bak);
                warn!(path = %path.display(), backup = %bak.display(), "store: file format v{v} is no longer supported; moved aside, starting empty");
                std::fs::rename(path, &bak).map_err(|x| DatabaseError::Storage(x.into()))?;
                Database::create(path)
            }
            r => r,
        }
    }

    fn load(db: &Database) -> io::Result<Loaded> {
        let r = db.begin_read().map_err(e)?;
        let mut out = Loaded::default();
        let mut bad = 0usize;
        for row in r.open_table(RETAINED).map_err(e)?.iter().map_err(e)? {
            let (_, v) = row.map_err(e)?;
            match decode_message(&mut Bytes::copy_from_slice(v.value())) {
                Some(m) if m.remaining_expiry() != Some(0) => out.retained.push(m),
                Some(_) => {}
                None => bad += 1,
            }
        }
        let mut subs: HashMap<String, Vec<(String, SubRecord)>> = HashMap::new();
        for row in r.open_table(SUBS).map_err(e)?.iter().map_err(e)? {
            let (k, v) = row.map_err(e)?;
            let (id, filter) = k.value();
            match decode_sub(&mut Bytes::copy_from_slice(v.value())) {
                Some(rec) => subs.entry(id.to_owned()).or_default().push((filter.to_owned(), rec)),
                None => bad += 1,
            }
        }
        let mut queues: HashMap<String, (Vec<Delivery>, u64)> = HashMap::new();
        for row in r.open_table(QUEUE).map_err(e)?.iter().map_err(e)? {
            let (k, v) = row.map_err(e)?;
            let (id, seq) = k.value();
            match decode_delivery(&mut Bytes::copy_from_slice(v.value())) {
                Some(d) => {
                    let q = queues.entry(id.to_owned()).or_default();
                    q.0.push(d);
                    q.1 = q.1.max(seq + 1);
                }
                None => bad += 1,
            }
        }
        for row in r.open_table(SESSIONS).map_err(e)?.iter().map_err(e)? {
            let (k, v) = row.map_err(e)?;
            let id = k.value();
            let Some(mut s) = decode_session(id, &mut Bytes::copy_from_slice(v.value())) else {
                bad += 1;
                continue;
            };
            s.subs = subs.remove(id).unwrap_or_default();
            if let Some((q, next)) = queues.remove(id) {
                s.queue = q;
                s.next_seq = next;
            }
            out.sessions.push(s);
        }
        for row in r.open_table(DELAYED).map_err(e)?.iter().map_err(e)? {
            let (k, v) = row.map_err(e)?;
            match decode_delayed(&mut Bytes::copy_from_slice(v.value())) {
                Some(d) => out.delayed.push((k.value(), d)),
                None => bad += 1,
            }
        }
        if bad > 0 {
            warn!(records = bad, "store: skipped unreadable records");
        }
        Ok(out)
    }

    fn writer(db: Database, rx: mpsc::Receiver<Op>, cfg: StoreConfig) {
        let mut batch: Vec<Op> = Vec::with_capacity(256);
        let mut deadline: Option<Instant> = None;
        let mut sync = SyncState::new(cfg.fsync);
        loop {
            let op = match deadline {
                // A lazy commit is still only in memory: make it durable in time.
                None if sync.pending => match rx.recv_timeout(sync.due().saturating_duration_since(Instant::now())) {
                    Ok(op) => op,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        sync.flush(&db);
                        continue;
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        sync.flush(&db);
                        return;
                    }
                },
                None => match rx.recv() {
                    Ok(op) => op,
                    Err(_) => return,
                },
                Some(d) => match rx.recv_timeout(d.saturating_duration_since(Instant::now())) {
                    Ok(op) => op,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        commit(&db, &mut batch, &mut sync, false);
                        deadline = None;
                        continue;
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        commit(&db, &mut batch, &mut sync, true);
                        return;
                    }
                },
            };
            match op {
                Op::Flush(done) => {
                    commit(&db, &mut batch, &mut sync, true);
                    deadline = None;
                    let _ = done.send(());
                }
                Op::Close(done) => {
                    commit(&db, &mut batch, &mut sync, true);
                    drop(db);
                    let _ = done.send(());
                    return;
                }
                op => {
                    batch.push(op);
                    if batch.len() >= cfg.max_batch {
                        commit(&db, &mut batch, &mut sync, false);
                        deadline = None;
                    } else if deadline.is_none() {
                        deadline = Some(Instant::now() + cfg.flush_interval);
                    }
                }
            }
        }
    }

    /// When `fsync` is off, commits are made with `Durability::None` (kept in
    /// memory) and a durable commit follows within [`LAZY_SYNC`].
    struct SyncState {
        fsync: bool,
        /// A non-durable commit has been made since the last durable one.
        pending: bool,
        last: Instant,
    }

    impl SyncState {
        fn new(fsync: bool) -> SyncState {
            SyncState { fsync, pending: false, last: Instant::now() }
        }

        fn due(&self) -> Instant {
            self.last + LAZY_SYNC
        }

        /// Whether the next commit must be durable.
        fn durable(&self, force: bool) -> bool {
            self.fsync || force || Instant::now() >= self.due()
        }

        fn committed(&mut self, durable: bool) {
            if durable {
                self.pending = false;
                self.last = Instant::now();
            } else {
                self.pending = true;
            }
        }

        /// Makes earlier lazy commits durable with an empty durable commit.
        fn flush(&mut self, db: &Database) {
            if !self.pending {
                return;
            }
            match db.begin_write().map_err(redb::Error::from).and_then(|w| w.commit().map_err(redb::Error::from)) {
                Ok(()) => self.committed(true),
                Err(x) => error!("store sync failed: {x}"),
            }
        }
    }

    fn commit(db: &Database, batch: &mut Vec<Op>, sync: &mut SyncState, force: bool) {
        if batch.is_empty() {
            if force {
                sync.flush(db);
            }
            return;
        }
        let n = batch.len();
        let durable = sync.durable(force);
        match apply(db, batch, durable) {
            Ok(()) => sync.committed(durable),
            Err(x) => error!(changes = n, "store commit failed: {x}"),
        }
        batch.clear();
    }

    fn apply(db: &Database, batch: &mut [Op], durable: bool) -> Result<(), redb::Error> {
        let mut w = db.begin_write()?;
        if !durable {
            w.set_durability(Durability::None)?;
        }
        {
            let mut retained = w.open_table(RETAINED)?;
            let mut sessions = w.open_table(SESSIONS)?;
            let mut subs = w.open_table(SUBS)?;
            let mut queue = w.open_table(QUEUE)?;
            let mut delayed = w.open_table(DELAYED)?;
            for op in batch.iter() {
                match op {
                    Op::Retain(t, Some(v)) => {
                        retained.insert(&**t, v.as_slice())?;
                    }
                    Op::Retain(t, None) => {
                        retained.remove(&**t)?;
                    }
                    Op::Session(id, v) => {
                        sessions.insert(&**id, v.as_slice())?;
                    }
                    Op::DropSession(id) => {
                        sessions.remove(&**id)?;
                        clear_subs(&mut subs, id)?;
                        clear_queue(&mut queue, id)?;
                    }
                    Op::Sub(id, f, Some(v)) => {
                        subs.insert((&**id, f.as_str()), v.as_slice())?;
                    }
                    Op::Sub(id, f, None) => {
                        subs.remove((&**id, f.as_str()))?;
                    }
                    Op::QueueClear(id) => clear_queue(&mut queue, id)?,
                    Op::QueuePush(id, seq, v) => {
                        queue.insert((&**id, *seq), v.as_slice())?;
                    }
                    Op::QueueReplace(id, items) => {
                        clear_queue(&mut queue, id)?;
                        for (i, v) in items.iter().enumerate() {
                            queue.insert((&**id, i as u64), v.as_slice())?;
                        }
                    }
                    Op::Delayed(seq, Some(v)) => {
                        delayed.insert(*seq, v.as_slice())?;
                    }
                    Op::Delayed(seq, None) => {
                        delayed.remove(*seq)?;
                    }
                    Op::Flush(_) | Op::Close(_) => {}
                }
            }
        }
        w.commit()?;
        Ok(())
    }

    fn clear_queue(t: &mut redb::Table<(&str, u64), &[u8]>, id: &str) -> Result<(), redb::Error> {
        let keys: Vec<u64> = t.range((id, 0u64)..=(id, u64::MAX))?.map(|r| r.map(|(k, _)| k.value().1)).collect::<Result<_, _>>()?;
        for k in keys {
            t.remove((id, k))?;
        }
        Ok(())
    }

    fn clear_subs(t: &mut redb::Table<(&str, &str), &[u8]>, id: &str) -> Result<(), redb::Error> {
        let mut keys = Vec::new();
        for r in t.range((id, "")..)? {
            let (k, _) = r?;
            let (cid, f) = k.value();
            if cid != id {
                break;
            }
            keys.push(f.to_owned());
        }
        for f in keys {
            t.remove((id, f.as_str()))?;
        }
        Ok(())
    }
}

// ------------------------------------------------------------- encoding
//
// Small, versioned binary records. Integers are big-endian; strings and
// byte strings are u32-length-prefixed; MQTT 5 properties use the codec's
// own property encoding.

const REC_V1: u8 = 1;

fn put_bytes(b: &mut BytesMut, v: &[u8]) {
    b.put_u32(v.len() as u32);
    b.put_slice(v);
}

fn put_opt_str(b: &mut BytesMut, v: Option<&str>) {
    match v {
        Some(s) => {
            b.put_u8(1);
            put_bytes(b, s.as_bytes());
        }
        None => b.put_u8(0),
    }
}

fn get_bytes(b: &mut Bytes) -> Option<Bytes> {
    if b.remaining() < 4 {
        return None;
    }
    let n = b.get_u32() as usize;
    (b.remaining() >= n).then(|| b.split_to(n))
}

fn get_str(b: &mut Bytes) -> Option<String> {
    String::from_utf8(get_bytes(b)?.to_vec()).ok()
}

fn get_opt_str(b: &mut Bytes) -> Option<Option<String>> {
    match get_u8(b)? {
        0 => Some(None),
        _ => get_str(b).map(Some),
    }
}

fn get_u8(b: &mut Bytes) -> Option<u8> {
    (b.remaining() >= 1).then(|| b.get_u8())
}
fn get_u16(b: &mut Bytes) -> Option<u16> {
    (b.remaining() >= 2).then(|| b.get_u16())
}
fn get_u32(b: &mut Bytes) -> Option<u32> {
    (b.remaining() >= 4).then(|| b.get_u32())
}
fn get_u64(b: &mut Bytes) -> Option<u64> {
    (b.remaining() >= 8).then(|| b.get_u64())
}

pub(crate) fn unix_ms(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn from_unix_ms(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

/// Wall-clock time of an `Instant` in the past.
fn wall_of(i: Instant) -> SystemTime {
    SystemTime::now() - i.elapsed()
}

/// `Instant` for a wall-clock time in the past (now, if it is in the future).
fn instant_of(t: SystemTime) -> Instant {
    let ago = SystemTime::now().duration_since(t).unwrap_or_default();
    Instant::now().checked_sub(ago).unwrap_or_else(Instant::now)
}

fn qos_of(v: u8) -> Option<QoS> {
    match v {
        0 => Some(QoS::AtMostOnce),
        1 => Some(QoS::AtLeastOnce),
        2 => Some(QoS::ExactlyOnce),
        _ => None,
    }
}

fn put_message(b: &mut BytesMut, m: &Message) {
    b.put_u8(REC_V1);
    put_bytes(b, m.topic.as_bytes());
    b.put_u8(m.qos as u8);
    b.put_u8(m.retain as u8);
    put_bytes(b, m.from.as_bytes());
    b.put_u64(unix_ms(m.timestamp));
    // When it was received, so message expiry keeps counting across restarts.
    b.put_u64(unix_ms(wall_of(m.received)));
    match &m.props {
        Some(p) => {
            b.put_u8(1);
            indimq_codec::encode_properties(p, b);
        }
        None => b.put_u8(0),
    }
    put_bytes(b, &m.payload);
}

fn get_message(b: &mut Bytes) -> Option<Message> {
    if get_u8(b)? != REC_V1 {
        return None;
    }
    let topic = get_str(b)?;
    let qos = qos_of(get_u8(b)?)?;
    let retain = get_u8(b)? != 0;
    let from = get_str(b)?;
    let ts = from_unix_ms(get_u64(b)?);
    let received = instant_of(from_unix_ms(get_u64(b)?));
    let props = match get_u8(b)? {
        0 => None,
        _ => Some(Arc::new(indimq_codec::decode_properties(b).ok()?)),
    };
    let payload = get_bytes(b)?;
    Some(Message { topic: Str::from(topic), payload, qos, retain, from: from.into(), timestamp: ts, received, props, origin_node: None })
}

pub(crate) fn encode_message(m: &Message) -> Vec<u8> {
    let mut b = BytesMut::with_capacity(64 + m.topic.len() + m.payload.len());
    put_message(&mut b, m);
    b.to_vec()
}

fn decode_message(b: &mut Bytes) -> Option<Message> {
    get_message(b)
}

fn put_delivery(b: &mut BytesMut, d: &Delivery) {
    b.put_u8(d.qos as u8);
    b.put_u8(d.retain as u8);
    b.put_u16(d.sub_ids.len().min(u16::MAX as usize) as u16);
    for id in d.sub_ids.iter().take(u16::MAX as usize) {
        b.put_u32(*id);
    }
    put_message(b, &d.msg);
}

fn get_delivery(b: &mut Bytes) -> Option<Delivery> {
    let qos = qos_of(get_u8(b)?)?;
    let retain = get_u8(b)? != 0;
    let n = get_u16(b)? as usize;
    let mut sub_ids = Vec::with_capacity(n.min(64));
    for _ in 0..n {
        sub_ids.push(get_u32(b)?);
    }
    let msg = Arc::new(get_message(b)?);
    Some(Delivery { msg, qos, retain, sub_ids })
}

fn encode_delivery(d: &Delivery) -> Vec<u8> {
    let mut b = BytesMut::with_capacity(80 + d.msg.topic.len() + d.msg.payload.len());
    put_delivery(&mut b, d);
    b.to_vec()
}

fn decode_delivery(b: &mut Bytes) -> Option<Delivery> {
    get_delivery(b)
}

fn encode_sub(r: &SubRecord) -> Vec<u8> {
    let o = r.opts;
    let bits = o.qos as u8 | (o.no_local as u8) << 2 | (o.retain_as_published as u8) << 3 | (o.retain_handling & 3) << 4;
    let mut v = vec![REC_V1, bits];
    match r.sub_id {
        Some(id) => {
            v.push(1);
            v.extend_from_slice(&id.to_be_bytes());
        }
        None => v.push(0),
    }
    v
}

fn decode_sub(b: &mut Bytes) -> Option<SubRecord> {
    if get_u8(b)? != REC_V1 {
        return None;
    }
    let bits = get_u8(b)?;
    let opts = SubOptions { qos: qos_of(bits & 3)?, no_local: bits & 4 != 0, retain_as_published: bits & 8 != 0, retain_handling: (bits >> 4) & 3 };
    let sub_id = match get_u8(b)? {
        0 => None,
        _ => Some(get_u32(b)?),
    };
    Some(SubRecord { opts, sub_id })
}

/// Session record: expiry, identity and the parked in-flight window.
/// `offline_since` = `None` while the client is connected.
pub(crate) fn encode_session(expiry: u32, offline_since: Option<Instant>, info: Option<&ClientInfo>, parked: &Parked) -> Vec<u8> {
    let mut b = BytesMut::with_capacity(64);
    b.put_u8(REC_V1);
    b.put_u32(expiry);
    b.put_u64(offline_since.map(|t| unix_ms(wall_of(t)).max(1)).unwrap_or(0));
    put_opt_str(&mut b, info.and_then(|i| i.username.as_deref()));
    b.put_u8(info.map(|i| i.protocol).unwrap_or(4));
    put_bytes(&mut b, info.map(|i| i.listener.as_bytes()).unwrap_or(b""));
    b.put_u32(parked.inflight.len() as u32);
    for (id, f) in &parked.inflight {
        b.put_u16(*id);
        match f {
            Inflight::Publish(d) => {
                b.put_u8(0);
                put_delivery(&mut b, d);
            }
            Inflight::Released => b.put_u8(1),
        }
    }
    b.put_u32(parked.incoming_qos2.len() as u32);
    for id in &parked.incoming_qos2 {
        b.put_u16(*id);
    }
    b.to_vec()
}

fn decode_session(id: &str, b: &mut Bytes) -> Option<LoadedSession> {
    if get_u8(b)? != REC_V1 {
        return None;
    }
    let expiry = get_u32(b)?;
    let offline = get_u64(b)?;
    let username = get_opt_str(b)?;
    let protocol = get_u8(b)?;
    let listener = get_str(b)?;
    let mut parked = Parked::default();
    for _ in 0..get_u32(b)? {
        let pkid = get_u16(b)?;
        let f = match get_u8(b)? {
            0 => Inflight::Publish(get_delivery(b)?),
            _ => Inflight::Released,
        };
        parked.inflight.push((pkid, f));
    }
    for _ in 0..get_u32(b)? {
        parked.incoming_qos2.insert(get_u16(b)?);
    }
    let client_id: Arc<str> = id.into();
    let offline_for = (offline > 0).then(|| SystemTime::now().duration_since(from_unix_ms(offline)).unwrap_or_default());
    Some(LoadedSession {
        info: ClientInfo { client_id: client_id.clone(), username: username.map(Arc::from), peer: None, protocol, listener: listener.into() },
        client_id,
        expiry,
        offline_for,
        parked,
        subs: Vec::new(),
        queue: Vec::new(),
        next_seq: 0,
    })
}

pub(crate) fn encode_delayed(due: SystemTime, from: &ClientInfo, msg: &Message) -> Vec<u8> {
    let mut b = BytesMut::with_capacity(96 + msg.payload.len());
    b.put_u8(REC_V1);
    b.put_u64(unix_ms(due));
    put_bytes(&mut b, from.client_id.as_bytes());
    put_opt_str(&mut b, from.username.as_deref());
    b.put_u8(from.protocol);
    put_bytes(&mut b, from.listener.as_bytes());
    put_message(&mut b, msg);
    b.to_vec()
}

fn decode_delayed(b: &mut Bytes) -> Option<DelayedRecord> {
    if get_u8(b)? != REC_V1 {
        return None;
    }
    let due = from_unix_ms(get_u64(b)?);
    let client_id = get_str(b)?;
    let username = get_opt_str(b)?;
    let protocol = get_u8(b)?;
    let listener = get_str(b)?;
    let msg = get_message(b)?;
    Some(DelayedRecord {
        due,
        from: ClientInfo { client_id: client_id.into(), username: username.map(Arc::from), peer: None, protocol, listener: listener.into() },
        msg,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use indimq_codec::Properties;

    fn msg() -> Message {
        let p = Properties { message_expiry_interval: Some(3600), content_type: Some("text/plain".into()), ..Default::default() };
        Message::new("a/b", &b"hello"[..], QoS::ExactlyOnce, true, "c1".into()).with_props(p)
    }

    #[test]
    fn message_roundtrip_keeps_expiry_and_props() {
        let m = msg();
        let back = decode_message(&mut Bytes::from(encode_message(&m))).unwrap();
        assert_eq!(&*back.topic, "a/b");
        assert_eq!(&back.payload[..], b"hello");
        assert_eq!(back.qos, QoS::ExactlyOnce);
        assert!(back.retain);
        assert_eq!(&*back.from, "c1");
        let p = back.props.unwrap();
        assert_eq!(p.content_type.as_deref(), Some("text/plain"));
        assert!(back.received.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn session_roundtrip() {
        let d = Delivery { msg: Arc::new(msg()), qos: QoS::AtLeastOnce, retain: false, sub_ids: vec![7, 9] };
        let mut parked = Parked::default();
        parked.inflight.push((3, Inflight::Publish(d)));
        parked.inflight.push((4, Inflight::Released));
        parked.incoming_qos2.insert(11);
        let info = ClientInfo { client_id: "x".into(), username: Some("bob".into()), peer: None, protocol: 5, listener: "tcp".into() };
        let rec = encode_session(300, Some(Instant::now()), Some(&info), &parked);
        let s = decode_session("x", &mut Bytes::from(rec)).unwrap();
        assert_eq!(s.expiry, 300);
        assert!(s.offline_for.unwrap() < Duration::from_secs(2));
        assert_eq!(s.info.username.as_deref(), Some("bob"));
        assert_eq!(s.parked.inflight.len(), 2);
        assert!(matches!(&s.parked.inflight[0], (3, Inflight::Publish(d)) if d.sub_ids == vec![7, 9]));
        assert!(s.parked.incoming_qos2.contains(&11));
    }

    #[test]
    fn sub_roundtrip_and_truncated_records() {
        let r = SubRecord { opts: SubOptions { qos: QoS::ExactlyOnce, no_local: true, retain_as_published: true, retain_handling: 2 }, sub_id: Some(42) };
        assert_eq!(decode_sub(&mut Bytes::from(encode_sub(&r))), Some(r));
        let full = encode_message(&msg());
        for cut in 0..full.len() {
            assert!(decode_message(&mut Bytes::copy_from_slice(&full[..cut])).is_none(), "cut at {cut}");
        }
    }
}
