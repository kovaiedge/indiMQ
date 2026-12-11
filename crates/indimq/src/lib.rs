//! # IndiMQ
//!
//! An embeddable, lightweight, high-throughput MQTT 3.1.1 / 5.0 broker.
//!
//! ```no_run
//! # async fn run() -> std::io::Result<()> {
//! use indimq::{Broker, Config, ListenerConfig};
//! let running = Broker::builder()
//!     .config(Config { listeners: vec![ListenerConfig::tcp("mqtt", "0.0.0.0:1883".parse().unwrap())], ..Default::default() })
//!     .build()
//!     .start()
//!     .await?;
//! // In-process client: no TCP, no serialization.
//! let mut c = running.handle.local_client("app");
//! c.subscribe("sensors/#", indimq::QoS::AtLeastOnce);
//! while let Some(msg) = c.recv().await {
//!     println!("{} {:?}", msg.topic, msg.payload);
//! }
//! # Ok(()) }
//! ```

pub mod cluster;
mod conn;
mod features;
mod hooks;
pub mod listener;
mod local;
mod protect;
mod proxy;
mod router;
mod session;
mod stats;
mod store;
#[cfg(feature = "tls")]
pub mod tls;
#[cfg(feature = "ws")]
pub mod ws;

use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, OnceLock, Weak,
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use parking_lot::RwLock;
use tokio::{sync::watch, task::JoinHandle};
use tracing::info;

pub use bytes::Bytes;
pub use cluster::ClusterConfig;
#[cfg(feature = "tls")]
pub use cluster::ClusterTls;
pub use features::{AutoSubscribe, DelayedConfig, Redirect, RewriteAction, RewriteRule};
pub use hooks::{Action, AuthState, AuthStep, ClientInfo, ConnectInfo, Decision, DisconnectReason, Flow, Hook, Message};
pub use indimq_codec::{self as codec, Properties, QoS, Str, SubOptions};
pub use listener::{ListenerConfig, ListenerKind, ListenerSummary, TcpOptions};
pub use local::{LocalClient, LocalWaiter};
pub use protect::{AuthFailureConfig, Ban, BanTarget, FlappingConfig, ProtectionConfig, SlowAction, SlowSubscriberConfig};
pub use stats::{DropReason, StatsSnapshot};
pub use store::StoreConfig;

use router::{Router, SubEntry};
use session::{kick, Delivery, Session, SubRecord};
use stats::Stats;

/// Broker settings. Plain data: parsing files is the daemon's job.
#[derive(Clone)]
pub struct Config {
    pub listeners: Vec<ListenerConfig>,
    pub max_packet_size: usize,
    /// Unacknowledged outbound QoS 1/2 messages per client (further capped
    /// by an MQTT 5 client's Receive Maximum).
    pub max_inflight: u16,
    /// Inbound Receive Maximum advertised to MQTT 5 clients.
    pub receive_maximum: u16,
    /// Inbound topic aliases accepted from MQTT 5 clients (0 = none).
    pub topic_alias_maximum: u16,
    /// Queued messages per session before new ones are dropped.
    pub max_queued: usize,
    pub max_connections: usize,
    pub allow_anonymous: bool,
    pub connect_timeout: Duration,
    /// Session lifetime for MQTT 3.x clients with clean_session = false.
    pub session_expiry: Duration,
    /// Upper bound for MQTT 5 Session Expiry Interval.
    pub max_session_expiry: Duration,
    /// Cap on client keep-alive in seconds (0 = accept any).
    pub max_keep_alive: u16,
    /// Publish `$SYS/broker/...` stats at this interval.
    pub sys_interval: Option<Duration>,
    pub tcp_nodelay: bool,
    pub cluster: Option<ClusterConfig>,
    /// Maximum levels in a topic name or filter (protects the trie and
    /// recursion depth against hostile input).
    pub max_topic_levels: usize,
    /// Retained messages stored; further new retained topics are not kept.
    pub max_retained: usize,
    pub max_subscriptions_per_client: usize,
    /// Sessions (connected + persisted); new sessions beyond are refused.
    pub max_sessions: usize,
    /// Let network clients publish to `$`-prefixed topics (`$SYS`,
    /// `$sparkplug`, `$events`...). `$admin/` is always routed to plugins.
    pub allow_dollar_publish: bool,
    /// Persist retained messages, persistent sessions and delayed messages.
    pub persistence: Option<StoreConfig>,
    /// Bans, flapping and slow-subscriber protection.
    pub protection: ProtectionConfig,
    /// Redirect MQTT 5 clients to another server at CONNECT (3.x clients
    /// are refused with "server unavailable"). Can be changed at runtime with
    /// [`BrokerHandle::set_redirect`].
    pub redirect: Option<Redirect>,
    /// MQTT 5 Response Information returned to clients that request it, e.g.
    /// `"responses/{client_id}"`. `{client_id}` and `{username}` are expanded.
    pub response_information: Option<String>,
    /// `$delayed/<seconds>/<topic>` publishing (`None` = refused).
    pub delayed: Option<DelayedConfig>,
    /// Topic rewrite rules, applied to PUBLISH topics and SUBSCRIBE /
    /// UNSUBSCRIBE filters before ACL checks.
    pub rewrite: Vec<RewriteRule>,
    /// Subscriptions added for every network client when it connects.
    pub auto_subscribe: Vec<AutoSubscribe>,
    /// Longest client id accepted (MQTT requires servers to accept 23).
    pub max_client_id_len: usize,
    /// Highest QoS accepted for publishes and granted to subscriptions
    /// (MQTT 5 Maximum QoS).
    pub max_qos: QoS,
    /// Retained messages are supported (MQTT 5 Retain Available).
    pub retain_available: bool,
    /// Wildcard subscriptions are allowed.
    pub wildcard_subscription: bool,
    /// Shared subscriptions (`$share/<group>/...`) are allowed.
    pub shared_subscription: bool,
    /// A client is disconnected after `keep alive × multiplier` without a
    /// packet (MQTT says 1.5).
    pub keep_alive_multiplier: f32,
    /// Queue QoS 0 messages for offline persistent sessions too.
    pub queue_qos0: bool,
    /// Payload bytes queued per session before new messages are dropped
    /// (0 = no limit). Like EMQX's per-client heap limit.
    pub max_queued_bytes: usize,
    /// Retained messages with a larger payload are delivered but not stored
    /// (0 = no limit).
    pub max_retained_payload: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            listeners: vec![ListenerConfig::tcp("default", SocketAddr::from(([127, 0, 0, 1], 1883)))],
            max_packet_size: 1 << 20,
            max_inflight: 64,
            receive_maximum: 1024,
            topic_alias_maximum: 64,
            max_queued: 10_000,
            max_connections: 100_000,
            allow_anonymous: true,
            connect_timeout: Duration::from_secs(10),
            session_expiry: Duration::from_secs(2 * 3600),
            max_session_expiry: Duration::from_secs(7 * 24 * 3600),
            max_keep_alive: 0,
            sys_interval: Some(Duration::from_secs(10)),
            tcp_nodelay: true,
            cluster: None,
            max_topic_levels: 128,
            max_retained: 1_000_000,
            max_subscriptions_per_client: 10_000,
            max_sessions: 1_000_000,
            allow_dollar_publish: false,
            persistence: None,
            protection: ProtectionConfig::default(),
            redirect: None,
            response_information: None,
            delayed: Some(DelayedConfig::default()),
            rewrite: Vec::new(),
            auto_subscribe: Vec::new(),
            max_client_id_len: 65_535,
            max_qos: QoS::ExactlyOnce,
            retain_available: true,
            wildcard_subscription: true,
            shared_subscription: true,
            keep_alive_multiplier: 1.5,
            queue_qos0: false,
            max_queued_bytes: 0,
            max_retained_payload: 0,
        }
    }
}

pub(crate) struct Shared {
    /// Swapped as a whole by [`BrokerHandle::update_config`]; connections
    /// take a snapshot when they connect.
    pub cfg: arc_swap::ArcSwap<Config>,
    pub hooks: hooks::Hooks,
    pub sessions: DashMap<Arc<str>, Arc<Session>>,
    pub router: RwLock<Router>,
    pub retained: RwLock<HashMap<Str, Arc<Message>>>,
    pub stats: Stats,
    pub shutdown: watch::Sender<bool>,
    pub started: Instant,
    pub next_auto_id: AtomicU64,
    pub stopping: AtomicBool,
    pub cluster: OnceLock<Arc<cluster::Cluster>>,
    pub store: OnceLock<Arc<store::Store>>,
    pub protect: protect::Protection,
    pub redirect: RwLock<Option<Redirect>>,
    pub delayed: features::Delayed,
    pub listeners: RwLock<Vec<Arc<listener::ListenerInfo>>>,
    /// Accept loops by listener name, so listeners can be stopped at runtime.
    pub listener_tasks: parking_lot::Mutex<HashMap<String, tokio::task::AbortHandle>>,
}

/// Cheap, clonable handle to a running broker.
#[derive(Clone)]
pub struct BrokerHandle(pub(crate) Arc<Shared>);

/// Non-owning handle; see [`Hook::on_start`].
#[derive(Clone)]
pub struct WeakBrokerHandle(Weak<Shared>);

impl WeakBrokerHandle {
    pub fn upgrade(&self) -> Option<BrokerHandle> {
        self.0.upgrade().map(BrokerHandle)
    }
}

/// A connected or persisted client, for admin tooling.
#[derive(Debug, Clone)]
pub struct ClientSummary {
    pub client_id: String,
    pub username: Option<String>,
    pub connected: bool,
    pub protocol: u8,
    pub listener: String,
    pub subscriptions: Vec<String>,
    pub queued: usize,
    /// Network address (`None` for in-process and restored sessions).
    pub peer: Option<String>,
    /// Session Expiry Interval in seconds (`u32::MAX` = never).
    pub session_expiry: u32,
    /// Messages and bytes received from / sent to this client (this session).
    pub msgs_in: u64,
    pub msgs_out: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    /// Messages dropped because the session queue was full.
    pub dropped: u64,
    /// Unix ms: session created, last connect, last disconnect (0 = never).
    pub created_at: u64,
    pub connected_at: u64,
    pub disconnected_at: u64,
    /// Effective keep-alive in seconds (0 = off).
    pub keep_alive: u16,
    pub clean_start: bool,
    /// Messages in flight (unacknowledged QoS 1/2) and the window size.
    pub inflight: u32,
    pub inflight_max: u32,
    /// Messages waiting for an inflight slot, plus the session queue.
    pub pending: usize,
    pub max_queued: usize,
    /// Incoming QoS 2 messages waiting for PUBREL.
    pub awaiting_rel: u32,
    /// The client's Receive Maximum (65535 if it set none).
    pub receive_maximum: u16,
}

/// One subscription with its options.
#[derive(Debug, Clone)]
pub struct SubscriptionInfo {
    pub filter: String,
    pub qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
    pub subscription_id: Option<u32>,
}

impl BrokerHandle {
    pub fn downgrade(&self) -> WeakBrokerHandle {
        WeakBrokerHandle(Arc::downgrade(&self.0))
    }

    /// Publish as `from`, running authorization and `on_publish` hooks.
    /// Returns false if denied or dropped by a hook.
    pub fn publish_as(&self, from: &ClientInfo, mut msg: Message) -> bool {
        let s = &self.0;
        if !s.hooks.authorize(from, Action::Publish, &msg.topic) {
            s.stats.drop(DropReason::NotAuthorized);
            return false;
        }
        if s.hooks.on_publish(from, &mut msg) == Flow::Drop {
            s.stats.drop(DropReason::Plugin);
            return false;
        }
        s.dispatch(Arc::new(msg));
        true
    }

    /// Publish bypassing hooks (no ACL, rules or plugins see it).
    pub fn publish_raw(&self, msg: Message) {
        self.0.dispatch(Arc::new(msg));
    }

    /// Convenience: publish from the broker itself (client id `$broker`).
    pub fn publish(&self, topic: &str, payload: impl Into<Bytes>, qos: QoS, retain: bool) -> bool {
        let from = ClientInfo::internal("$broker");
        self.publish_as(&from, Message::new(topic, payload, qos, retain, from.client_id.clone()))
    }

    /// Create an in-process client that skips the network and codec.
    pub fn local_client(&self, client_id: &str) -> LocalClient {
        LocalClient::new(self.clone(), ClientInfo { client_id: client_id.into(), username: None, peer: None, protocol: 5, listener: "$local".into() })
    }

    /// In-process client with its own identity (username, peer, listener
    /// name), for gateways that bridge another protocol into the broker.
    /// ACL hooks see `info`; authentication is the caller's job.
    pub fn local_client_as(&self, info: ClientInfo) -> LocalClient {
        LocalClient::new(self.clone(), info)
    }

    /// Ban a client id, username or IP (`None` = until [`unban`](Self::unban)).
    /// Matching connected clients are disconnected.
    pub fn ban(&self, target: BanTarget, duration: Option<Duration>, reason: &str) {
        let s = &self.0;
        s.protect.ban(target.clone(), duration, reason);
        for e in s.sessions.iter() {
            let sess = e.value();
            if !sess.connected.load(Ordering::Acquire) {
                continue;
            }
            let hit = match &target {
                BanTarget::ClientId(id) => *sess.client_id == **id,
                BanTarget::Username(u) => sess.info.lock().as_ref().is_some_and(|i| i.username.as_deref() == Some(u.as_str())),
                BanTarget::Ip(ip) => sess.info.lock().as_ref().is_some_and(|i| i.peer.is_some_and(|p| p.ip() == *ip)),
            };
            if hit {
                sess.kick_with(kick::BANNED);
            }
        }
    }

    /// Is this client id, username or IP banned right now? (For gateways
    /// that admit clients themselves.)
    pub fn is_banned(&self, target: &BanTarget) -> bool {
        self.0.protect.is_banned(target)
    }

    /// Run the authentication hooks (with `allow_anonymous` as the
    /// fallback) for a client a gateway is about to admit.
    pub fn authenticate(&self, conn: &ConnectInfo<'_>) -> bool {
        self.0.hooks.authenticate(conn, self.0.cfg.load().allow_anonymous)
    }

    pub fn unban(&self, target: &BanTarget) -> bool {
        self.0.protect.unban(target)
    }

    /// Active bans.
    pub fn bans(&self) -> Vec<Ban> {
        self.0.protect.list()
    }

    /// Start or stop redirecting new MQTT 5 connections. With
    /// `disconnect_connected`, connected MQTT 5 clients are disconnected with
    /// the same Server Reference (e.g. to drain a node before maintenance);
    /// 3.x clients are disconnected too, without a reference.
    /// Store a retained message without delivering it to anyone (restoring
    /// a backup). An empty payload deletes the topic's retained message.
    pub fn store_retained(&self, msg: Message) {
        let msg = Arc::new(msg);
        let s = &self.0;
        let mut r = s.retained.write();
        if msg.payload.is_empty() {
            r.remove(&*msg.topic);
        } else {
            r.insert(msg.topic.clone(), msg.clone());
        }
        if let Some(st) = s.store.get() {
            st.retain(&msg.topic, (!msg.payload.is_empty()).then_some(&msg));
        }
    }

    /// The current settings.
    pub fn config(&self) -> Arc<Config> {
        self.0.cfg.load_full()
    }

    /// Change settings while running. New connections and sessions use the
    /// new values; connected clients keep the ones they connected with.
    /// Listeners, cluster, persistence and redirect are not affected (use
    /// their own methods).
    pub fn update_config(&self, f: impl FnOnce(&mut Config)) {
        let mut c = (*self.0.cfg.load_full()).clone();
        f(&mut c);
        self.0.cfg.store(Arc::new(c));
    }

    pub fn set_redirect(&self, redirect: Option<Redirect>, disconnect_connected: bool) {
        let s = &self.0;
        let active = redirect.is_some();
        *s.redirect.write() = redirect;
        if active && disconnect_connected {
            for e in s.sessions.iter() {
                let sess = e.value();
                let local = sess.info.lock().as_ref().is_some_and(|i| i.peer.is_none());
                if sess.connected.load(Ordering::Acquire) && !local {
                    sess.kick_with(kick::REDIRECT);
                }
            }
        }
    }

    /// Commit pending changes to the store (no-op without persistence).
    /// Blocking: call from a blocking context or `spawn_blocking`.
    pub fn flush_store(&self) {
        if let Some(st) = self.0.store.get() {
            st.flush();
        }
    }

    pub fn stats(&self) -> StatsSnapshot {
        self.0.snapshot()
    }

    /// Disconnect a client (its session is kept if persistent).
    pub fn kick(&self, client_id: &str) -> bool {
        match self.0.sessions.get(client_id) {
            Some(s) if s.connected.load(Ordering::Acquire) => {
                s.kick_with(kick::ADMIN);
                true
            }
            _ => false,
        }
    }

    pub fn clients(&self) -> Vec<ClientSummary> {
        self.0.sessions.iter().map(|e| summarize(e.value())).collect()
    }

    /// One client with its subscriptions' options.
    pub fn client(&self, client_id: &str) -> Option<(ClientSummary, Vec<SubscriptionInfo>)> {
        let s = self.0.sessions.get(client_id)?.value().clone();
        let mut subs: Vec<SubscriptionInfo> = s
            .inner
            .lock()
            .subs
            .iter()
            .map(|(f, r)| SubscriptionInfo {
                filter: f.clone(),
                qos: r.opts.qos,
                no_local: r.opts.no_local,
                retain_as_published: r.opts.retain_as_published,
                retain_handling: r.opts.retain_handling,
                subscription_id: r.sub_id,
            })
            .collect();
        subs.sort_by(|a, b| a.filter.cmp(&b.filter));
        Some((summarize(&s), subs))
    }

    /// Re-run `authorize(Subscribe)` for every existing subscription and
    /// drop the ones that are no longer allowed. Call after ACL changes.
    /// Returns the number of subscriptions removed.
    pub fn revalidate_subscriptions(&self) -> usize {
        let s = &self.0;
        let sessions: Vec<Arc<Session>> = s.sessions.iter().map(|e| e.value().clone()).collect();
        let mut removed = 0;
        for sess in sessions {
            let Some(info) = sess.info.lock().clone() else { continue };
            let filters: Vec<String> = sess.inner.lock().subs.keys().cloned().collect();
            for f in filters {
                if !s.hooks.authorize(&info, Action::Subscribe, &f) && s.unsubscribe(&sess, &f) {
                    removed += 1;
                    tracing::info!(client = %sess.client_id, filter = %f, "subscription revoked by ACL change");
                }
            }
        }
        removed
    }

    /// Start a new listener while the broker runs. Its name must be unique.
    pub async fn add_listener(&self, cfg: ListenerConfig) -> io::Result<SocketAddr> {
        let s = &self.0;
        let taken = |s: &Shared| s.listeners.read().iter().any(|l| *l.name == *cfg.name);
        if taken(s) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("a listener named '{}' already exists", cfg.name)));
        }
        let b = listener::bind(&cfg).await?;
        if taken(s) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("a listener named '{}' already exists", cfg.name)));
        }
        let addr = b.local_addr;
        let info = b.info();
        s.listeners.write().push(info.clone());
        let t = tokio::spawn(listener::accept_loop(s.clone(), b, info));
        s.listener_tasks.lock().insert(cfg.name.clone(), t.abort_handle());
        tracing::info!(name = %cfg.name, %addr, "listener added");
        Ok(addr)
    }

    /// Stop a listener (no new connections). With `disconnect_clients`,
    /// its connected clients are disconnected too.
    pub fn remove_listener(&self, name: &str, disconnect_clients: bool) -> bool {
        let s = &self.0;
        let Some(t) = s.listener_tasks.lock().remove(name) else { return false };
        t.abort();
        let removed = {
            let mut l = s.listeners.write();
            let before = l.len();
            l.retain(|i| &*i.name != name);
            l.len() != before
        };
        if disconnect_clients {
            for e in s.sessions.iter() {
                let sess = e.value();
                if sess.connected.load(Ordering::Acquire) && sess.info.lock().as_ref().is_some_and(|i| &*i.listener == name) {
                    sess.kick_with(kick::ADMIN);
                }
            }
        }
        tracing::info!(name, disconnect_clients, "listener removed");
        removed
    }

    /// Add a cluster peer link at runtime (`host:port`).
    pub fn add_cluster_peer(&self, address: &str) -> Result<(), String> {
        match self.0.cluster.get() {
            Some(c) => c.add_peer(address),
            None => Err("clustering is not enabled on this node".into()),
        }
    }

    /// Remove a cluster peer link (this node stops dialing it).
    pub fn remove_cluster_peer(&self, address: &str) -> bool {
        self.0.cluster.get().is_some_and(|c| c.remove_peer(address))
    }

    /// Listeners with their live connection counts.
    pub fn listeners(&self) -> Vec<ListenerSummary> {
        self.0.listeners.read().iter().map(|l| l.summary()).collect()
    }

    /// How many retained messages are the broker's own `$SYS/...` status topics.
    /// They do not match `#`, so tools that list application data subtract them.
    pub fn system_retained(&self) -> usize {
        self.0.retained.read().keys().filter(|k| k.starts_with("$SYS/")).count()
    }

    /// Retained messages matching `filter` (at most `limit`).
    pub fn retained(&self, filter: &str, limit: usize) -> Vec<Arc<Message>> {
        let mut v = self.0.retained_for(filter);
        v.sort_by(|a, b| a.topic.cmp(&b.topic));
        v.truncate(limit);
        v
    }

    /// Delete one retained message without publishing anything.
    pub fn delete_retained(&self, topic: &str) -> bool {
        let removed = self.0.retained.write().remove(topic);
        if let (Some(m), Some(st)) = (&removed, self.0.store.get()) {
            st.retain(&m.topic, None);
        }
        removed.is_some()
    }

    /// This node's cluster name, if clustering is enabled.
    pub fn node_name(&self) -> Option<String> {
        self.0.cluster.get().map(|c| c.node_name().to_string())
    }

    /// Is persistence (`Config::persistence`) on?
    pub fn persistence_enabled(&self) -> bool {
        self.0.store.get().is_some()
    }

    /// Cluster link status, if clustering is enabled.
    pub fn cluster_peers(&self) -> Vec<cluster::PeerStatus> {
        self.0.cluster.get().map(|c| c.peers()).unwrap_or_default()
    }

    /// Ask the broker to stop: listeners close and clients are disconnected.
    pub fn shutdown(&self) {
        self.0.stopping.store(true, Ordering::Release);
        let _ = self.0.shutdown.send(true);
        for s in self.0.sessions.iter() {
            s.notify.notify_one();
        }
    }
}

impl Shared {
    /// Deliver locally and forward to interested cluster peers.
    pub(crate) fn dispatch(&self, msg: Arc<Message>) -> usize {
        let mut n = self.route(&msg);
        if let Some(c) = self.cluster.get() {
            n += c.forward(&msg, &self.stats);
        }
        // `$` topics ($SYS, $sparkplug, ...) often have no readers by design.
        if n == 0 && !msg.topic.starts_with('$') {
            self.stats.drop(DropReason::NoSubscribers);
        }
        n
    }

    /// Route a message to local subscribers and update the retained store.
    /// Returns the number of subscribers it matched.
    pub(crate) fn route(&self, msg: &Arc<Message>) -> usize {
        self.stats.msgs_in.fetch_add(1, Ordering::Relaxed);
        if msg.retain {
            let mut r = self.retained.write();
            if msg.payload.is_empty() {
                if r.remove(&*msg.topic).is_some() {
                    if let Some(st) = self.store.get() {
                        st.retain(&msg.topic, None);
                    }
                }
            } else if (r.len() < self.cfg.load().max_retained || r.contains_key(&*msg.topic))
                && (self.cfg.load().max_retained_payload == 0 || msg.payload.len() <= self.cfg.load().max_retained_payload)
            {
                r.insert(msg.topic.clone(), msg.clone());
                if let Some(st) = self.store.get() {
                    st.retain(&msg.topic, Some(msg));
                }
            } else {
                self.stats.drop(DropReason::RetainedFull);
            }
        }
        thread_local! {
            static BUF: std::cell::RefCell<Vec<(Arc<Session>, SubEntry)>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        BUF.with(|b| {
            let mut targets = b.borrow_mut();
            targets.clear();
            self.router.read().matches(&msg.topic, &mut targets);
            let local = msg.origin_node.is_none();
            if local {
                targets.retain(|(s, e)| !(e.no_local && *s.client_id == *msg.from));
            }
            let mut n = 0;
            let mut i = 0;
            while i < targets.len() {
                let s = targets[i].0.clone();
                let mut e = targets[i].1;
                let mut sub_ids: Vec<u32> = e.sub_id.into_iter().collect();
                i += 1;
                // Merge overlapping subscriptions of the same session.
                while i < targets.len() && Arc::ptr_eq(&targets[i].0, &s) {
                    let o = targets[i].1;
                    e.qos = e.qos.max(o.qos);
                    e.retain_as_published |= o.retain_as_published;
                    sub_ids.extend(o.sub_id);
                    i += 1;
                }
                let d = Delivery { msg: msg.clone(), qos: msg.qos.min(e.qos), retain: e.retain_as_published && msg.retain, sub_ids };
                // Counted as matched even if this subscriber drops it, so a
                // full queue is not reported as "no subscribers".
                n += 1;
                if let Err(r) = s.enqueue(d) {
                    self.stats.drop(r);
                }
            }
            targets.clear();
            n
        })
    }

    /// Add or update a subscription. Returns true if it already existed.
    pub(crate) fn subscribe(&self, s: &Arc<Session>, filter: &str, rec: SubRecord) -> bool {
        if s.stored.load(Ordering::Acquire) {
            if let Some(st) = self.store.get() {
                st.sub(&s.client_id, filter, Some(&rec));
            }
        }
        self.subscribe_mem(s, filter, rec)
    }

    /// Subscribe without writing to the store (used when restoring).
    fn subscribe_mem(&self, s: &Arc<Session>, filter: &str, rec: SubRecord) -> bool {
        let existed = s.inner.lock().subs.insert(filter.to_owned(), rec).is_some();
        let entry = SubEntry { qos: rec.opts.qos, no_local: rec.opts.no_local, retain_as_published: rec.opts.retain_as_published, sub_id: rec.sub_id };
        self.router.write().subscribe(filter, s, entry);
        if !existed {
            if let Some(c) = self.cluster.get() {
                c.interest_add(filter);
            }
        }
        existed
    }

    pub(crate) fn unsubscribe(&self, s: &Arc<Session>, filter: &str) -> bool {
        let existed = s.inner.lock().subs.remove(filter).is_some();
        if existed {
            if s.stored.load(Ordering::Acquire) {
                if let Some(st) = self.store.get() {
                    st.sub(&s.client_id, filter, None);
                }
            }
            self.router.write().unsubscribe(filter, s);
            if let Some(c) = self.cluster.get() {
                c.interest_remove(filter);
            }
        }
        existed
    }

    /// Retained messages matching a new subscription (expired ones are
    /// dropped on the way).
    pub(crate) fn retained_for(&self, filter: &str) -> Vec<Arc<Message>> {
        let f = router::parse_shared(filter).map(|(_, f)| f).unwrap_or(filter);
        let r = self.retained.read();
        let alive = |m: &&Arc<Message>| m.remaining_expiry() != Some(0);
        if !f.contains(['+', '#']) {
            return r.get(f).filter(alive).cloned().into_iter().collect();
        }
        r.values().filter(|m| indimq_codec::matches(f, &m.topic)).filter(alive).cloned().collect()
    }

    /// Remove a session and all its subscriptions.
    pub(crate) fn drop_session(&self, s: &Arc<Session>) {
        self.sessions.remove_if(&s.client_id, |_, v| Arc::ptr_eq(v, s));
        if s.stored.swap(false, Ordering::AcqRel) {
            if let Some(st) = self.store.get() {
                st.drop_session(&s.client_id);
            }
        }
        let subs: Vec<String> = s.inner.lock().subs.drain().map(|(k, _)| k).collect();
        if !subs.is_empty() {
            {
                let mut r = self.router.write();
                for f in &subs {
                    r.unsubscribe(f, s);
                }
            }
            if let Some(c) = self.cluster.get() {
                for f in &subs {
                    c.interest_remove(f);
                }
            }
        }
    }

    /// Topic name or filter within the configured depth.
    #[inline]
    pub(crate) fn levels_ok(&self, t: &str) -> bool {
        // Fast path: short strings can't exceed the limit.
        t.len() < self.cfg.load().max_topic_levels || t.bytes().filter(|b| *b == b'/').count() < self.cfg.load().max_topic_levels
    }

    pub(crate) fn auto_client_id(&self) -> Arc<str> {
        format!("auto-{:x}-{:x}", self.started.elapsed().as_nanos() as u32, self.next_auto_id.fetch_add(1, Ordering::Relaxed)).into()
    }

    fn snapshot(&self) -> StatsSnapshot {
        self.stats.snapshot(self.sessions.len(), self.router.read().len(), self.retained.read().len(), self.delayed.len(), self.started.elapsed())
    }

    /// Effective expiry for a session, in seconds.
    pub(crate) fn session_expiry_for(&self, protocol: u8, clean: bool, requested: Option<u32>) -> u32 {
        let max = self.cfg.load().max_session_expiry.as_secs().min(u32::MAX as u64 - 1) as u32;
        if protocol == codec::V5 {
            match requested.unwrap_or(0) {
                u32::MAX => max,
                v => v.min(max),
            }
        } else if clean {
            0
        } else {
            (self.cfg.load().session_expiry.as_secs() as u32).min(max).max(1)
        }
    }
}

pub struct BrokerBuilder {
    cfg: Config,
    hooks: Vec<Arc<dyn Hook>>,
}

impl BrokerBuilder {
    pub fn config(mut self, cfg: Config) -> Self {
        self.cfg = cfg;
        self
    }
    pub fn listener(mut self, l: ListenerConfig) -> Self {
        self.cfg.listeners.push(l);
        self
    }
    pub fn hook(mut self, h: impl Hook) -> Self {
        self.hooks.push(Arc::new(h));
        self
    }
    pub fn hook_arc(mut self, h: Arc<dyn Hook>) -> Self {
        self.hooks.push(h);
        self
    }
    pub fn build(self) -> Broker {
        let (tx, _) = watch::channel(false);
        let redirect = self.cfg.redirect.clone();
        let b = Broker {
            shared: Arc::new(Shared {
                cfg: arc_swap::ArcSwap::from_pointee(self.cfg),
                hooks: hooks::Hooks::new(self.hooks),
                sessions: DashMap::new(),
                router: RwLock::new(Router::default()),
                retained: RwLock::new(HashMap::new()),
                stats: Stats::default(),
                shutdown: tx,
                started: Instant::now(),
                next_auto_id: AtomicU64::new(1),
                stopping: AtomicBool::new(false),
                cluster: OnceLock::new(),
                store: OnceLock::new(),
                protect: protect::Protection::default(),
                redirect: RwLock::new(None),
                delayed: features::Delayed::default(),
                listeners: RwLock::new(Vec::new()),
                listener_tasks: parking_lot::Mutex::new(HashMap::new()),
            }),
        };
        *b.shared.redirect.write() = redirect;
        b
    }
}

pub struct Broker {
    shared: Arc<Shared>,
}

/// A started broker.
pub struct Running {
    pub handle: BrokerHandle,
    /// Actual bound addresses, in listener order (useful with port 0).
    pub local_addrs: Vec<SocketAddr>,
    /// Bound cluster link address, if clustering is enabled.
    pub cluster_addr: Option<SocketAddr>,
    pub join: JoinHandle<()>,
}

impl Broker {
    pub fn builder() -> BrokerBuilder {
        BrokerBuilder { cfg: Config { listeners: Vec::new(), ..Default::default() }, hooks: Vec::new() }
    }

    pub fn handle(&self) -> BrokerHandle {
        BrokerHandle(self.shared.clone())
    }

    /// Bind listeners, start plugins, cluster links and background tasks.
    /// Must be called inside a Tokio runtime.
    pub async fn start(self) -> io::Result<Running> {
        let shared = self.shared;
        let loaded = match &shared.cfg.load().persistence {
            Some(sc) => {
                let sc = sc.clone();
                let (st, loaded) = tokio::task::spawn_blocking(move || store::open(&sc)).await.map_err(io::Error::other)??;
                let _ = shared.store.set(st);
                Some(loaded)
            }
            None => None,
        };
        let mut bound = Vec::new();
        for l in &shared.cfg.load().listeners {
            bound.push(listener::bind(l).await?);
        }
        let local_addrs = bound.iter().map(|b| b.local_addr).collect();
        let mut tasks = Vec::new();
        let mut cluster_addr = None;
        if let Some(cc) = shared.cfg.load().cluster.clone() {
            let (c, addr, t) = cluster::Cluster::start(Arc::downgrade(&shared), cc).await?;
            let _ = shared.cluster.set(c);
            cluster_addr = Some(addr);
            tasks.extend(t);
        }
        // After the cluster, so restored subscriptions register interest.
        if let Some(l) = loaded {
            restore(&shared, l);
        }
        let handle = BrokerHandle(shared.clone());
        for h in shared.hooks.iter() {
            h.on_start(&handle);
            info!(plugin = h.name(), "plugin started");
        }
        for b in bound {
            let info = b.info();
            shared.listeners.write().push(info.clone());
            let name = b.cfg.name.clone();
            let t = tokio::spawn(listener::accept_loop(shared.clone(), b, info));
            shared.listener_tasks.lock().insert(name, t.abort_handle());
            tasks.push(t);
        }
        tasks.push(tokio::spawn(housekeeping(Arc::downgrade(&shared))));
        tasks.push(tokio::spawn(features::run_delayed(Arc::downgrade(&shared))));
        let mut rx = shared.shutdown.subscribe();
        let hooks = shared.hooks.clone();
        let weak = Arc::downgrade(&shared);
        let join = tokio::spawn(async move {
            let _ = rx.wait_for(|v| *v).await;
            for t in tasks {
                t.abort();
            }
            // Listeners and cluster peers added at runtime.
            if let Some(s) = weak.upgrade() {
                for (_, t) in s.listener_tasks.lock().drain() {
                    t.abort();
                }
                if let Some(c) = s.cluster.get() {
                    c.stop_all();
                }
            }
            for h in hooks.iter() {
                h.on_shutdown();
            }
            // Let connections park their sessions, then commit and close the store.
            if let Some(s) = weak.upgrade() {
                if let Some(st) = s.store.get().cloned() {
                    let deadline = Instant::now() + Duration::from_secs(3);
                    while s.stats.connections.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    drop(s);
                    let _ = tokio::task::spawn_blocking(move || st.close()).await;
                }
            }
        });
        Ok(Running { handle, local_addrs, cluster_addr, join })
    }
}

fn summarize(s: &Arc<Session>) -> ClientSummary {
    let info = s.info.lock().clone();
    let inner = s.inner.lock();
    let m = &s.metrics;
    let r = |a: &std::sync::atomic::AtomicU64| a.load(Ordering::Relaxed);
    ClientSummary {
        client_id: s.client_id.to_string(),
        username: info.as_ref().and_then(|i| i.username.as_deref().map(String::from)),
        connected: s.connected.load(Ordering::Relaxed),
        protocol: info.as_ref().map(|i| i.protocol).unwrap_or(0),
        listener: info.as_ref().map(|i| i.listener.to_string()).unwrap_or_default(),
        subscriptions: inner.subs.keys().cloned().collect(),
        queued: inner.queue.len(),
        peer: info.as_ref().and_then(|i| i.peer).map(|p| p.to_string()),
        session_expiry: s.expiry.load(Ordering::Relaxed),
        msgs_in: r(&m.msgs_in),
        msgs_out: r(&m.msgs_out),
        bytes_in: r(&m.bytes_in),
        bytes_out: r(&m.bytes_out),
        dropped: r(&s.dropped),
        created_at: s.created_at,
        connected_at: r(&m.connected_at),
        disconnected_at: r(&m.disconnected_at),
        keep_alive: m.keep_alive.load(Ordering::Relaxed) as u16,
        clean_start: m.clean_start.load(Ordering::Relaxed),
        inflight: s.inflight_n.load(Ordering::Relaxed),
        inflight_max: m.inflight_max.load(Ordering::Relaxed),
        pending: inner.queue.len() + s.backlog.load(Ordering::Relaxed) as usize,
        max_queued: s.max_queued,
        awaiting_rel: m.awaiting_rel.load(Ordering::Relaxed),
        receive_maximum: m.receive_maximum.load(Ordering::Relaxed).min(u16::MAX as u32) as u16,
    }
}

/// Put state read from the store back in place.
fn restore(shared: &Arc<Shared>, l: store::Loaded) {
    let st = shared.store.get().cloned();
    {
        let mut r = shared.retained.write();
        for m in l.retained {
            r.insert(m.topic.clone(), Arc::new(m));
        }
    }
    let now = Instant::now();
    for ls in l.sessions {
        let offline = ls.offline_for.unwrap_or_default();
        if ls.expiry == 0 || (ls.expiry != u32::MAX && offline >= Duration::from_secs(ls.expiry as u64)) {
            if let Some(st) = &st {
                st.drop_session(&ls.client_id);
            }
            continue;
        }
        let s = Session::with_cfg(ls.client_id.clone(), ls.expiry, &shared.cfg.load(), st.clone());
        s.stored.store(true, Ordering::Release);
        s.queue_seq.store(ls.next_seq, Ordering::Relaxed);
        let since = now.checked_sub(offline).unwrap_or(now);
        if ls.offline_for.is_none() {
            // Was connected when the broker stopped: offline from now on.
            if let Some(st) = &st {
                st.session(&ls.client_id, store::encode_session(ls.expiry, Some(since), Some(&ls.info), &ls.parked));
            }
        }
        *s.info.lock() = Some(ls.info);
        {
            let mut inner = s.inner.lock();
            inner.parked = ls.parked;
            inner.queue = ls.queue.into();
            inner.queued_bytes = inner.queue.iter().map(|d| d.msg.payload.len()).sum();
            inner.disconnected_at = Some(since);
        }
        shared.sessions.insert(ls.client_id.clone(), s.clone());
        for (f, rec) in ls.subs {
            shared.subscribe_mem(&s, &f, rec);
        }
    }
    for (seq, d) in l.delayed {
        shared.delayed.restore(seq, d.due, d.from, d.msg);
    }
}

/// $SYS publishing, expiry of abandoned persistent sessions, protection.
async fn housekeeping(weak: Weak<Shared>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last_sys = Instant::now();
    let mut last_sweep = Instant::now();
    loop {
        tick.tick().await;
        let Some(s) = weak.upgrade() else { return };
        if let Some(iv) = s.cfg.load().sys_interval {
            if last_sys.elapsed() >= iv {
                last_sys = Instant::now();
                publish_sys(&s);
            }
        }
        let expired: Vec<Arc<Session>> = s
            .sessions
            .iter()
            .filter(|e| {
                let exp = e.expiry.load(Ordering::Relaxed);
                exp != u32::MAX
                    && !e.connected.load(Ordering::Relaxed)
                    && e.inner.lock().disconnected_at.is_some_and(|t| t.elapsed() >= Duration::from_secs(exp as u64))
            })
            .map(|e| e.value().clone())
            .collect();
        for sess in expired {
            s.drop_session(&sess);
            for h in s.hooks.iter() {
                h.on_session_expired(&sess.client_id);
            }
        }
        // Drop expired retained messages.
        if s.retained.read().values().any(|m| m.remaining_expiry() == Some(0)) {
            let st = s.store.get();
            s.retained.write().retain(|t, m| {
                let keep = m.remaining_expiry() != Some(0);
                if !keep {
                    if let Some(st) = st {
                        st.retain(t, None);
                    }
                }
                keep
            });
        }
        let p = &s.cfg.load().protection;
        if let Some(slow) = &p.slow_subscriber {
            protect::check_slow(&s, slow);
        }
        if last_sweep.elapsed() >= Duration::from_secs(10) {
            last_sweep = Instant::now();
            s.protect.sweep(p.flapping.as_ref().map(|f| f.window), p.auth_failures.as_ref().map(|a| a.window));
        }
    }
}

fn publish_sys(s: &Arc<Shared>) {
    let st = s.snapshot();
    let mut pairs: Vec<(&str, String)> = vec![
        ("version", env!("CARGO_PKG_VERSION").to_string()),
        ("uptime", st.uptime.as_secs().to_string()),
        ("clients/connected", st.connected.to_string()),
        ("sessions", st.sessions.to_string()),
        ("subscriptions", st.subscriptions.to_string()),
        ("retained", st.retained.to_string()),
        ("messages/received", st.msgs_in.to_string()),
        ("messages/sent", st.msgs_out.to_string()),
        ("messages/dropped", st.dropped.to_string()),
        ("messages/dropped/no_subscribers", st.drops_for(DropReason::NoSubscribers).to_string()),
        ("messages/dropped/queue_full", st.drops_for(DropReason::QueueFull).to_string()),
        ("messages/dropped/offline", st.drops_for(DropReason::Offline).to_string()),
        ("messages/dropped/expired", st.drops_for(DropReason::Expired).to_string()),
        ("messages/dropped/too_large", st.drops_for(DropReason::TooLarge).to_string()),
        ("messages/dropped/not_authorized", st.drops_for(DropReason::NotAuthorized).to_string()),
        ("messages/dropped/plugin", st.drops_for(DropReason::Plugin).to_string()),
        ("messages/dropped/cluster_buffer", st.drops_for(DropReason::ClusterBuffer).to_string()),
        ("messages/dropped/retained_full", st.drops_for(DropReason::RetainedFull).to_string()),
        ("messages/delayed", st.delayed.to_string()),
        ("protection/slow_subscribers", st.slow_subscribers.to_string()),
        ("protection/refused_banned", st.refused_banned.to_string()),
        ("protection/bans", s.protect.list().len().to_string()),
    ];
    let node;
    if let Some(c) = s.cluster.get() {
        node = c.node_name().to_string();
        pairs.push(("cluster/node", node.clone()));
        pairs.push(("cluster/peers/connected", c.peers().iter().filter(|p| p.connected).count().to_string()));
    }
    for (k, v) in pairs {
        let topic = format!("$SYS/broker/{k}");
        let msg = Arc::new(Message::new(topic, v.into_bytes(), QoS::AtMostOnce, true, "$broker".into()));
        s.retained.write().insert(msg.topic.clone(), msg.clone());
        let mut t = Vec::new();
        s.router.read().matches(&msg.topic, &mut t);
        for (sess, _) in t {
            let _ = sess.enqueue(Delivery { msg: msg.clone(), qos: QoS::AtMostOnce, retain: false, sub_ids: Vec::new() });
        }
    }
}
