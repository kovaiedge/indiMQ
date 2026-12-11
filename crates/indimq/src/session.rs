//! Session state shared between the router (producers) and the connection
//! task that owns the socket (consumer).

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering},
        Arc,
    },
    time::Instant,
};

use indimq_codec::{QoS, SubOptions};
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::{store::Store, ClientInfo, Message};

/// Per-session counters and connection facts, for admin tooling.
#[derive(Default)]
pub(crate) struct Metrics {
    pub msgs_in: AtomicU64,
    pub msgs_out: AtomicU64,
    pub bytes_in: AtomicU64,
    pub bytes_out: AtomicU64,
    /// Unix ms of the current/last connect and of the last disconnect (0 = never).
    pub connected_at: AtomicU64,
    pub disconnected_at: AtomicU64,
    /// Effective keep-alive (s), the client's Receive Maximum, our inflight window.
    pub keep_alive: AtomicU32,
    pub receive_maximum: AtomicU32,
    pub inflight_max: AtomicU32,
    /// QoS 2 messages received but not yet released (PUBREL pending).
    pub awaiting_rel: AtomicU32,
    pub clean_start: AtomicBool,
}

pub(crate) fn unix_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Why a session's connection was kicked (stored in `Session::kick_reason`).
pub(crate) mod kick {
    pub const NONE: u8 = 0;
    pub const ADMIN: u8 = 1;
    pub const SLOW: u8 = 2;
    pub const BANNED: u8 = 3;
    pub const REDIRECT: u8 = 4;
}

/// One message queued for a subscriber.
#[derive(Clone)]
pub(crate) struct Delivery {
    pub msg: Arc<Message>,
    /// Effective QoS: min(publish QoS, granted QoS).
    pub qos: QoS,
    pub retain: bool,
    /// MQTT 5 subscription identifiers of the matching subscriptions.
    pub sub_ids: Vec<u32>,
}

/// Outbound QoS 1/2 message awaiting acknowledgement.
#[derive(Clone)]
pub(crate) enum Inflight {
    /// Sent PUBLISH, awaiting PUBACK (QoS 1) or PUBREC (QoS 2).
    Publish(Delivery),
    /// Sent PUBREL, awaiting PUBCOMP.
    Released,
}

/// State a connection hands back when it closes, so a persistent session
/// can resume where it left off.
#[derive(Default)]
pub(crate) struct Parked {
    pub inflight: Vec<(u16, Inflight)>,
    pub incoming_qos2: HashSet<u16>,
}

/// A stored subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SubRecord {
    pub opts: SubOptions,
    pub sub_id: Option<u32>,
}

pub(crate) struct SessionInner {
    pub queue: VecDeque<Delivery>,
    /// Payload bytes in `queue` (kept only when `max_queued_bytes` is set).
    pub queued_bytes: usize,
    pub subs: HashMap<String, SubRecord>,
    pub parked: Parked,
    pub disconnected_at: Option<Instant>,
}

pub struct Session {
    pub(crate) client_id: Arc<str>,
    pub(crate) inner: Mutex<SessionInner>,
    pub(crate) notify: Notify,
    pub(crate) connected: AtomicBool,
    /// Bumped on takeover; the old connection sees the change and exits.
    pub(crate) generation: AtomicU64,
    /// Held by the connection that currently owns the session.
    pub(crate) owner: Arc<tokio::sync::Mutex<()>>,
    pub(crate) max_queued: usize,
    pub(crate) max_queued_bytes: usize,
    pub(crate) queue_qos0: bool,
    pub(crate) dropped: AtomicU64,
    /// Seconds the session outlives its connection; 0 = ends with it,
    /// `u32::MAX` = never expires.
    pub(crate) expiry: AtomicU32,
    /// Identity of the last connection (for ACL re-validation).
    pub(crate) info: Mutex<Option<ClientInfo>>,
    /// Set before a kick (see [`kick`]), so the connection reports why it closed.
    pub(crate) kick_reason: AtomicU8,
    /// Persistence: where offline messages go, and the next queue sequence.
    pub(crate) store: Option<Arc<Store>>,
    pub(crate) queue_seq: AtomicU64,
    /// A record of this session exists in the store.
    pub(crate) stored: AtomicBool,
    /// Slow-subscriber accounting, written by the connection task and read
    /// by housekeeping: messages waiting for an inflight slot, messages in
    /// flight, last acknowledgement (ms since broker start), and when the
    /// session first looked slow (0 = not slow).
    pub(crate) backlog: AtomicU32,
    pub(crate) inflight_n: AtomicU32,
    pub(crate) last_ack_ms: AtomicU64,
    pub(crate) slow_since_ms: AtomicU64,
    pub(crate) metrics: Metrics,
    pub(crate) created_at: u64,
}

impl Session {
    #[cfg(test)]
    pub(crate) fn new(client_id: Arc<str>, expiry: u32, max_queued: usize, store: Option<Arc<Store>>) -> Arc<Session> {
        let cfg = crate::Config { max_queued, ..Default::default() };
        Session::with_cfg(client_id, expiry, &cfg, store)
    }

    /// A session with the queue limits of `cfg`.
    pub(crate) fn with_cfg(client_id: Arc<str>, expiry: u32, cfg: &crate::Config, store: Option<Arc<Store>>) -> Arc<Session> {
        Arc::new(Session {
            client_id,
            inner: Mutex::new(SessionInner { queue: VecDeque::new(), queued_bytes: 0, subs: HashMap::new(), parked: Parked::default(), disconnected_at: None }),
            notify: Notify::new(),
            connected: AtomicBool::new(false),
            generation: AtomicU64::new(0),
            owner: Arc::new(tokio::sync::Mutex::new(())),
            max_queued: cfg.max_queued,
            max_queued_bytes: cfg.max_queued_bytes,
            queue_qos0: cfg.queue_qos0,
            dropped: AtomicU64::new(0),
            expiry: AtomicU32::new(expiry),
            info: Mutex::new(None),
            kick_reason: AtomicU8::new(kick::NONE),
            store,
            queue_seq: AtomicU64::new(0),
            stored: AtomicBool::new(false),
            backlog: AtomicU32::new(0),
            inflight_n: AtomicU32::new(0),
            last_ack_ms: AtomicU64::new(0),
            slow_since_ms: AtomicU64::new(0),
            metrics: Metrics::default(),
            created_at: unix_ms(),
        })
    }

    #[inline]
    pub(crate) fn persistent(&self) -> bool {
        self.expiry.load(Ordering::Relaxed) > 0
    }

    /// Queue a message for this session, or say why it was dropped.
    #[inline]
    pub(crate) fn enqueue(&self, d: Delivery) -> Result<(), crate::stats::DropReason> {
        let connected = self.connected.load(Ordering::Acquire);
        // Offline sessions keep QoS 1/2 only (QoS 0 too with queue_qos0),
        // and only if they persist.
        if !connected && (!self.persistent() || (d.qos == QoS::AtMostOnce && !self.queue_qos0)) {
            return Err(crate::stats::DropReason::Offline);
        }
        let was_empty;
        {
            let mut inner = self.inner.lock();
            let size = d.msg.payload.len();
            if inner.queue.len() >= self.max_queued || (self.max_queued_bytes > 0 && inner.queued_bytes + size > self.max_queued_bytes) {
                drop(inner);
                self.dropped.fetch_add(1, Ordering::Relaxed);
                return Err(crate::stats::DropReason::QueueFull);
            }
            was_empty = inner.queue.is_empty();
            // Offline messages of a stored session go to disk too; the
            // sequence is taken under the lock so disk order = queue order.
            if !connected {
                if let Some(st) = &self.store {
                    let seq = self.queue_seq.fetch_add(1, Ordering::Relaxed);
                    st.queue_push(&self.client_id, seq, &d);
                }
            }
            inner.queue.push_back(d);
            if self.max_queued_bytes > 0 {
                inner.queued_bytes += size;
            }
        }
        if was_empty && connected {
            self.notify.notify_one();
        }
        Ok(())
    }

    pub(crate) fn take_queue(&self, into: &mut VecDeque<Delivery>) {
        let mut inner = self.inner.lock();
        inner.queued_bytes = 0;
        if into.is_empty() {
            std::mem::swap(into, &mut inner.queue);
        } else {
            into.extend(inner.queue.drain(..));
        }
    }

    /// Kick with a reason (see [`kick`]).
    pub(crate) fn kick_with(&self, reason: u8) {
        self.kick_reason.store(reason, Ordering::Release);
        self.kick();
    }

    /// Wake the owning connection so it notices a generation change.
    pub(crate) fn kick(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.notify.notify_one();
    }
}
