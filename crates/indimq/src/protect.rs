//! Client protection: bans, flapping detection, authentication-failure
//! lockout and slow-subscriber handling.
//!
//! * **Bans** refuse a client id, username or source IP until they expire.
//!   IP bans are checked as soon as a socket is accepted, before any TLS or
//!   WebSocket work.
//! * **Flapping**: a client id that connects more than `max_connects` times
//!   within `window` is banned for `ban`.
//! * **Authentication failures**: a source IP that fails authentication more
//!   than `max_failures` times within `window` is banned for `ban`.
//! * **Slow subscribers**: a connected client whose backlog stays above
//!   `max_backlog`, or that leaves messages unacknowledged for longer than
//!   `ack_timeout`, for `grace`, is warned about, disconnected or banned. A
//!   socket write that does not finish within `write_timeout` disconnects the
//!   client at once (it has stopped reading).

use std::{
    fmt,
    net::IpAddr,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};

use dashmap::DashMap;
use tracing::warn;

use crate::{
    session::{kick, Session},
    Shared,
};

/// Ban a client id after too many connects in a short window.
#[derive(Clone, Debug)]
pub struct FlappingConfig {
    pub window: Duration,
    pub max_connects: u32,
    pub ban: Duration,
}

impl Default for FlappingConfig {
    fn default() -> Self {
        FlappingConfig { window: Duration::from_secs(60), max_connects: 15, ban: Duration::from_secs(300) }
    }
}

/// Ban a source IP after too many failed authentications.
#[derive(Clone, Debug)]
pub struct AuthFailureConfig {
    pub window: Duration,
    pub max_failures: u32,
    pub ban: Duration,
}

impl Default for AuthFailureConfig {
    fn default() -> Self {
        AuthFailureConfig { window: Duration::from_secs(60), max_failures: 10, ban: Duration::from_secs(600) }
    }
}

/// What to do with a slow subscriber.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlowAction {
    /// Log and count it, keep the client connected.
    Warn,
    /// Disconnect it (a persistent session keeps its queue).
    Disconnect,
    /// Disconnect it and ban its client id for this long.
    Ban(Duration),
}

#[derive(Clone, Debug)]
pub struct SlowSubscriberConfig {
    /// Messages queued for the client (waiting to be written or for an
    /// inflight slot) above which it counts as slow.
    pub max_backlog: usize,
    /// Messages in flight with no acknowledgement for this long count as slow.
    pub ack_timeout: Duration,
    /// How long a client must stay slow before `action` is taken.
    pub grace: Duration,
    pub action: SlowAction,
}

impl Default for SlowSubscriberConfig {
    fn default() -> Self {
        SlowSubscriberConfig { max_backlog: 5_000, ack_timeout: Duration::from_secs(60), grace: Duration::from_secs(10), action: SlowAction::Disconnect }
    }
}

/// Protection settings. Everything is off by default except `write_timeout`.
#[derive(Clone, Debug)]
pub struct ProtectionConfig {
    pub flapping: Option<FlappingConfig>,
    pub auth_failures: Option<AuthFailureConfig>,
    pub slow_subscriber: Option<SlowSubscriberConfig>,
    /// Disconnect a client whose socket accepts no data for this long.
    pub write_timeout: Option<Duration>,
}

impl Default for ProtectionConfig {
    fn default() -> Self {
        ProtectionConfig { flapping: None, auth_failures: None, slow_subscriber: None, write_timeout: Some(Duration::from_secs(60)) }
    }
}

/// What a ban applies to.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum BanTarget {
    ClientId(String),
    Username(String),
    Ip(IpAddr),
}

impl fmt::Display for BanTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BanTarget::ClientId(v) => write!(f, "client_id:{v}"),
            BanTarget::Username(v) => write!(f, "username:{v}"),
            BanTarget::Ip(v) => write!(f, "ip:{v}"),
        }
    }
}

/// An active ban, as listed by [`crate::BrokerHandle::bans`].
#[derive(Clone, Debug)]
pub struct Ban {
    pub target: BanTarget,
    pub reason: String,
    /// Time left; `None` = until removed.
    pub remaining: Option<Duration>,
}

struct BanEntry {
    until: Option<Instant>,
    reason: String,
}

/// Fixed-window counter.
struct Window {
    start: Instant,
    count: u32,
}

#[derive(Default)]
pub(crate) struct Protection {
    bans: DashMap<BanTarget, BanEntry>,
    connects: DashMap<Arc<str>, Window>,
    auth_failures: DashMap<IpAddr, Window>,
}

/// Count an event in a fixed window; true when it exceeds `max`.
fn bump<K: Eq + std::hash::Hash>(m: &DashMap<K, Window>, k: K, window: Duration, max: u32) -> bool {
    let now = Instant::now();
    let mut w = m.entry(k).or_insert(Window { start: now, count: 0 });
    if now.duration_since(w.start) > window {
        w.start = now;
        w.count = 0;
    }
    w.count += 1;
    w.count > max
}

impl Protection {
    pub(crate) fn ban(&self, target: BanTarget, dur: Option<Duration>, reason: &str) {
        warn!(%target, secs = dur.map(|d| d.as_secs()), reason, "banned");
        self.bans.insert(target, BanEntry { until: dur.map(|d| Instant::now() + d), reason: reason.into() });
    }

    pub(crate) fn unban(&self, target: &BanTarget) -> bool {
        self.bans.remove(target).is_some()
    }

    #[inline]
    pub(crate) fn is_banned(&self, target: &BanTarget) -> bool {
        if self.bans.is_empty() {
            return false;
        }
        match self.bans.get(target) {
            Some(b) => b.until.is_none_or(|u| u > Instant::now()),
            None => false,
        }
    }

    #[inline]
    pub(crate) fn ip_banned(&self, ip: IpAddr) -> bool {
        !self.bans.is_empty() && self.is_banned(&BanTarget::Ip(ip))
    }

    pub(crate) fn list(&self) -> Vec<Ban> {
        let now = Instant::now();
        self.bans
            .iter()
            .filter(|e| e.until.is_none_or(|u| u > now))
            .map(|e| Ban { target: e.key().clone(), reason: e.reason.clone(), remaining: e.until.map(|u| u - now) })
            .collect()
    }

    /// A successful connect: returns true if the client id is now flapping.
    pub(crate) fn connected(&self, cfg: &FlappingConfig, id: &Arc<str>) -> bool {
        if bump(&self.connects, id.clone(), cfg.window, cfg.max_connects) {
            self.connects.remove(id);
            self.ban(BanTarget::ClientId(id.to_string()), Some(cfg.ban), "flapping");
            return true;
        }
        false
    }

    /// A failed authentication from `ip`.
    pub(crate) fn auth_failed(&self, cfg: &AuthFailureConfig, ip: IpAddr) {
        if bump(&self.auth_failures, ip, cfg.window, cfg.max_failures) {
            self.auth_failures.remove(&ip);
            self.ban(BanTarget::Ip(ip), Some(cfg.ban), "authentication failures");
        }
    }

    /// Forget expired bans and stale counters.
    pub(crate) fn sweep(&self, flap_window: Option<Duration>, auth_window: Option<Duration>) {
        let now = Instant::now();
        self.bans.retain(|_, b| b.until.is_none_or(|u| u > now));
        let fw = flap_window.unwrap_or(Duration::ZERO);
        self.connects.retain(|_, w| now.duration_since(w.start) <= fw);
        let aw = auth_window.unwrap_or(Duration::ZERO);
        self.auth_failures.retain(|_, w| now.duration_since(w.start) <= aw);
    }
}

/// One housekeeping pass over connected sessions. Returns the number of
/// clients acted on.
pub(crate) fn check_slow(shared: &Shared, cfg: &SlowSubscriberConfig) -> usize {
    let now_ms = shared.started.elapsed().as_millis() as u64;
    let grace = cfg.grace.as_millis() as u64;
    let ack_timeout = cfg.ack_timeout.as_millis() as u64;
    let mut acted = Vec::new();
    for e in shared.sessions.iter() {
        let s = e.value();
        if !s.connected.load(Ordering::Relaxed) || s.info.lock().as_ref().is_some_and(|i| &*i.listener == "$local") {
            continue;
        }
        let backlog = s.inner.lock().queue.len() + s.backlog.load(Ordering::Relaxed) as usize;
        let stuck = s.inflight_n.load(Ordering::Relaxed) > 0 && now_ms.saturating_sub(s.last_ack_ms.load(Ordering::Relaxed)) > ack_timeout;
        if backlog <= cfg.max_backlog && !stuck {
            s.slow_since_ms.store(0, Ordering::Relaxed);
            continue;
        }
        let since = s.slow_since_ms.load(Ordering::Relaxed);
        if since == 0 {
            s.slow_since_ms.store(now_ms.max(1), Ordering::Relaxed);
            continue;
        }
        if since != u64::MAX && now_ms - since >= grace {
            acted.push((s.clone(), backlog, stuck));
        }
    }
    for (s, backlog, stuck) in &acted {
        act(shared, cfg, s, *backlog, *stuck);
    }
    acted.len()
}

fn act(shared: &Shared, cfg: &SlowSubscriberConfig, s: &Arc<Session>, backlog: usize, stuck: bool) {
    shared.stats.slow_subscribers.fetch_add(1, Ordering::Relaxed);
    warn!(client = %s.client_id, backlog, unacked = stuck, action = ?cfg.action, "slow subscriber");
    match cfg.action {
        // Report once per slow episode.
        SlowAction::Warn => s.slow_since_ms.store(u64::MAX, Ordering::Relaxed),
        SlowAction::Disconnect => {
            s.slow_since_ms.store(0, Ordering::Relaxed);
            s.kick_with(kick::SLOW);
        }
        SlowAction::Ban(d) => {
            s.slow_since_ms.store(0, Ordering::Relaxed);
            shared.protect.ban(BanTarget::ClientId(s.client_id.to_string()), Some(d), "slow subscriber");
            s.kick_with(kick::SLOW);
        }
    }
}
