use std::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Duration,
};

/// Why a message was dropped (EMQX-style `messages.dropped.*` breakdown).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DropReason {
    /// Published, but no client subscribed to the topic. Not an error and not
    /// part of [`StatsSnapshot::dropped`]; MQTT 5 publishers get "No matching
    /// subscribers" in PUBACK.
    NoSubscribers,
    /// A subscriber's queue was full (`max_queued`), usually a slow or stalled client.
    QueueFull,
    /// The subscriber was offline and the message is not kept for it: QoS 0,
    /// or a session that does not persist.
    Offline,
    /// The Message Expiry Interval passed before the message could be delivered.
    Expired,
    /// Larger than the Maximum Packet Size the subscriber accepts.
    TooLarge,
    /// Publish refused by ACL rules or the `$`-topic policy.
    NotAuthorized,
    /// A plugin discarded the message (e.g. invalid Sparkplug payload).
    Plugin,
    /// A cluster peer's link buffer was full.
    ClusterBuffer,
    /// Not stored as retained because `max_retained` was reached (still delivered).
    RetainedFull,
}

impl DropReason {
    pub const ALL: [DropReason; 9] = [
        DropReason::NoSubscribers,
        DropReason::QueueFull,
        DropReason::Offline,
        DropReason::Expired,
        DropReason::TooLarge,
        DropReason::NotAuthorized,
        DropReason::Plugin,
        DropReason::ClusterBuffer,
        DropReason::RetainedFull,
    ];

    /// Stable name, used in `$SYS/broker/messages/dropped/<name>` and the API.
    pub fn name(self) -> &'static str {
        match self {
            DropReason::NoSubscribers => "no_subscribers",
            DropReason::QueueFull => "queue_full",
            DropReason::Offline => "offline",
            DropReason::Expired => "expired",
            DropReason::TooLarge => "too_large",
            DropReason::NotAuthorized => "not_authorized",
            DropReason::Plugin => "plugin",
            DropReason::ClusterBuffer => "cluster_buffer",
            DropReason::RetainedFull => "retained_full",
        }
    }

    /// Whether it counts in the `dropped` total (everything except
    /// `no_subscribers`, which is normal for telemetry nobody reads yet).
    pub fn counts_as_dropped(self) -> bool {
        self != DropReason::NoSubscribers
    }

    fn idx(self) -> usize {
        DropReason::ALL.iter().position(|r| *r == self).unwrap_or(0)
    }
}

/// Counters. Connections batch their updates to keep cache-line traffic
/// off the per-message path.
#[derive(Default)]
pub(crate) struct Stats {
    /// Accepted sockets, including ones still in CONNECT / handshake.
    pub sockets: AtomicU64,
    pub connections: AtomicU64,
    pub connections_total: AtomicU64,
    pub msgs_in: AtomicU64,
    pub msgs_out: AtomicU64,
    pub bytes_in: AtomicU64,
    pub bytes_out: AtomicU64,
    pub dropped: AtomicU64,
    /// Per [`DropReason`].
    pub drops: [AtomicU64; 9],
    /// Slow-subscriber actions taken.
    pub slow_subscribers: AtomicU64,
    /// Connections refused because of a ban.
    pub refused_banned: AtomicU64,
}

#[derive(Debug, Clone, Default)]
pub struct StatsSnapshot {
    pub connected: u64,
    pub connections_total: u64,
    pub sessions: usize,
    pub subscriptions: usize,
    pub retained: usize,
    pub msgs_in: u64,
    pub msgs_out: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    /// Messages dropped for any reason but `no_subscribers`.
    pub dropped: u64,
    /// Per reason, in [`DropReason::ALL`] order.
    pub drops: [u64; 9],
    pub slow_subscribers: u64,
    pub refused_banned: u64,
    /// Delayed messages waiting to be published.
    pub delayed: usize,
    pub uptime: Duration,
}

impl StatsSnapshot {
    /// Count for one reason.
    pub fn drops_for(&self, r: DropReason) -> u64 {
        self.drops[r.idx()]
    }
}

impl Stats {
    #[inline]
    pub(crate) fn drop(&self, r: DropReason) {
        self.drop_n(r, 1);
    }

    #[inline]
    pub(crate) fn drop_n(&self, r: DropReason, n: u64) {
        self.drops[r.idx()].fetch_add(n, Relaxed);
        if r.counts_as_dropped() {
            self.dropped.fetch_add(n, Relaxed);
        }
    }

    pub(crate) fn snapshot(&self, sessions: usize, subscriptions: usize, retained: usize, delayed: usize, uptime: Duration) -> StatsSnapshot {
        StatsSnapshot {
            connected: self.connections.load(Relaxed),
            connections_total: self.connections_total.load(Relaxed),
            sessions,
            subscriptions,
            retained,
            msgs_in: self.msgs_in.load(Relaxed),
            msgs_out: self.msgs_out.load(Relaxed),
            bytes_in: self.bytes_in.load(Relaxed),
            bytes_out: self.bytes_out.load(Relaxed),
            dropped: self.dropped.load(Relaxed),
            drops: std::array::from_fn(|i| self.drops[i].load(Relaxed)),
            slow_subscribers: self.slow_subscribers.load(Relaxed),
            refused_banned: self.refused_banned.load(Relaxed),
            delayed,
            uptime,
        }
    }
}
