//! The client handle and the event loop that owns the connection.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use bytes::{Bytes, BytesMut};
use indimq_codec::{
    self as codec, Ack, ConnAck, Connect, Disconnect, Packet, Properties, Publish, QoS, Str, SubOptions, Subscribe, SubscribeFilter, Unsubscribe, V5,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{broadcast, mpsc, oneshot},
};

use crate::{
    error::{Error, Result},
    options::{Options, Reconnect, TlsOptions, Will, WillFn},
    queue::{Limit, Queue},
    store::Store,
    transport::{self, BoxIo},
};

// ---------------------------------------------------------------- public types

/// A message received on a subscription (or as a reply to a request).
#[derive(Debug, Clone)]
pub struct Message {
    topic: Str,
    payload: Bytes,
    qos: QoS,
    retain: bool,
    props: Option<Arc<Properties>>,
}

impl Message {
    fn from_publish(p: Publish) -> Message {
        Message { topic: p.topic, payload: p.payload, qos: p.qos, retain: p.retain, props: p.props }
    }
    pub fn topic(&self) -> &str {
        &self.topic
    }
    pub fn payload(&self) -> &Bytes {
        &self.payload
    }
    /// The payload as UTF-8 text, if it is valid UTF-8.
    pub fn payload_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.payload).ok()
    }
    pub fn qos(&self) -> QoS {
        self.qos
    }
    /// Set when the message comes from the retained store.
    pub fn retain(&self) -> bool {
        self.retain
    }
    /// MQTT 5 properties, if the message carried any.
    pub fn properties(&self) -> Option<&Properties> {
        self.props.as_deref()
    }
    /// Where a responder should send the answer (MQTT 5 request/response).
    pub fn response_topic(&self) -> Option<&str> {
        self.properties()?.response_topic.as_deref()
    }
    pub fn correlation_data(&self) -> Option<&Bytes> {
        self.properties()?.correlation_data.as_ref()
    }
    pub fn content_type(&self) -> Option<&str> {
        self.properties()?.content_type.as_deref()
    }
    /// First user property with this name.
    pub fn user_property(&self, name: &str) -> Option<&str> {
        self.properties()?.user_properties.iter().find(|(k, _)| &**k == name).map(|(_, v)| &**v)
    }
}

/// Connection state changes, from [`Client::events`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// Connected (or reconnected). `session_present`: the server kept our session.
    Connected { session_present: bool },
    /// The connection dropped.
    Disconnected { reason: String },
    /// Waiting before the next connection attempt.
    Reconnecting { attempt: u32, delay: Duration },
    /// The client stopped for good.
    Closed,
}

/// What the server told us in its CONNACK.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ServerInfo {
    pub session_present: bool,
    /// How many QoS 1/2 messages may be unacknowledged at once.
    pub receive_maximum: u16,
    pub maximum_qos: Option<QoS>,
    pub retain_available: bool,
    pub maximum_packet_size: Option<u32>,
    /// Keep-alive the server wants (overrides ours), in seconds.
    pub keep_alive: Option<u16>,
    pub assigned_client_id: Option<String>,
    pub response_information: Option<String>,
}

// ---------------------------------------------------------------- builder

/// Configures and starts a [`Client`]. Created by [`Client::builder`].
#[must_use]
pub struct ClientBuilder {
    o: Result<Options>,
}

macro_rules! set {
    ($self:ident, $o:ident => $e:expr) => {{
        if let Ok($o) = &mut $self.o {
            $e;
        }
        $self
    }};
}

impl std::fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.o {
            Ok(o) => f.debug_struct("ClientBuilder").field("url", &o.url).field("client_id", &o.client_id).finish_non_exhaustive(),
            Err(e) => f.debug_tuple("ClientBuilder").field(e).finish(),
        }
    }
}

impl ClientBuilder {
    pub fn client_id(mut self, id: impl Into<String>) -> Self {
        set!(self, o => o.client_id = id.into())
    }
    pub fn credentials(mut self, username: impl Into<String>, password: impl Into<Bytes>) -> Self {
        set!(self, o => { o.username = Some(username.into()); o.password = Some(password.into()) })
    }
    /// MQTT 3.1.1 instead of the default MQTT 5.
    pub fn mqtt311(mut self) -> Self {
        set!(self, o => o.version = codec::V311)
    }
    /// Protocol level: 4 (MQTT 3.1.1) or 5.
    pub fn protocol(mut self, version: u8) -> Self {
        set!(self, o => o.version = version)
    }
    /// Ping interval the server should expect (default 30 s; zero turns it off).
    pub fn keep_alive(mut self, d: Duration) -> Self {
        set!(self, o => o.keep_alive = d)
    }
    /// Start without the old session (default `true`). Set `false` with a
    /// fixed client id to keep subscriptions and queued messages across
    /// reconnects.
    pub fn clean_start(mut self, clean: bool) -> Self {
        set!(self, o => o.clean_start = clean)
    }
    /// MQTT 5: how long the server keeps the session after a disconnect.
    pub fn session_expiry(mut self, d: Duration) -> Self {
        set!(self, o => o.session_expiry = Some(d.as_secs().min(u32::MAX as u64) as u32))
    }
    pub fn will(mut self, will: Will) -> Self {
        set!(self, o => o.will = Some(Arc::new(move || Some(will.clone()))))
    }
    /// A will built fresh for each connection.
    pub fn will_fn(mut self, f: impl Fn() -> Option<Will> + Send + Sync + 'static) -> Self {
        set!(self, o => o.will = Some(Arc::new(f) as WillFn))
    }
    /// Extra MQTT 5 CONNECT properties (user properties, auth method, ...).
    pub fn properties(mut self, props: Properties) -> Self {
        set!(self, o => o.props = props)
    }
    pub fn tls(mut self, tls: TlsOptions) -> Self {
        set!(self, o => o.tls = tls)
    }
    pub fn reconnect(mut self, r: Reconnect) -> Self {
        set!(self, o => o.reconnect = r)
    }
    pub fn connect_timeout(mut self, d: Duration) -> Self {
        set!(self, o => o.connect_timeout = d)
    }
    /// Largest packet we accept (default 1 MiB).
    pub fn max_packet_size(mut self, n: usize) -> Self {
        set!(self, o => o.max_packet_size = n.max(64))
    }
    /// MQTT 5: how many QoS 1/2 messages the server may send before we ack (default 64).
    pub fn receive_maximum(mut self, n: u16) -> Self {
        set!(self, o => o.receive_maximum = n.max(1))
    }
    /// Messages kept while offline (default 10 000). Zero: publishing while
    /// offline fails with [`Error::NotConnected`].
    pub fn offline_queue(mut self, max: usize) -> Self {
        set!(self, o => o.offline_queue = max)
    }
    /// Keep QoS 0 messages in the offline queue too (default `true`).
    pub fn queue_qos0(mut self, yes: bool) -> Self {
        set!(self, o => o.queue_qos0 = yes)
    }
    /// Default size limit and overflow policy for every [`Subscription`]
    /// (default: no limit). Override per subscription with
    /// [`Client::subscribe_limited`].
    pub fn subscription_limit(mut self, limit: Limit) -> Self {
        set!(self, o => o.subscription_limit = limit)
    }
    /// Keep unacknowledged and queued messages in this file so they survive a
    /// restart (`persist` feature).
    pub fn store(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        set!(self, o => o.store = Some(path.into()))
    }

    fn spawn(self, first: Option<oneshot::Sender<Result<()>>>) -> Result<Client> {
        let o = self.o?;
        o.validate()?;
        let mut store = match &o.store {
            Some(p) => Some(Store::open(p)?),
            None => None,
        };
        let restored = match &mut store {
            Some(s) => s.load()?,
            None => Vec::new(),
        };
        let (events, _) = broadcast::channel(64);
        let sh = Arc::new(Shared {
            connected: AtomicBool::new(false),
            client_id: Mutex::new(o.client_id.clone()),
            version: o.version,
            events,
            next_id: AtomicU64::new(1),
            salt: seed(),
            reply: tokio::sync::OnceCell::new(),
            server: Mutex::new(ServerInfo::default()),
            space: Arc::new(tokio::sync::Notify::new()),
            limit: o.subscription_limit,
        });
        let (tx, rx) = mpsc::unbounded_channel();
        let mut lp = Loop::new(o, sh.clone(), store);
        for (sid, p) in restored {
            lp.pending.push_back(Out { p, ack: None, sid: Some(sid) });
        }
        tokio::spawn(lp.run(rx, first));
        Ok(Client { tx, sh })
    }

    /// Connect and wait for the server to accept. Fails if the first attempt
    /// fails; after that the client reconnects on its own.
    pub async fn connect(self) -> Result<Client> {
        let (ftx, frx) = oneshot::channel();
        let c = self.spawn(Some(ftx))?;
        frx.await.map_err(|_| Error::Closed)??;
        Ok(c)
    }

    /// Start connecting in the background and return at once; messages
    /// published before the connection is up wait in the offline queue.
    pub fn start(self) -> Result<Client> {
        self.spawn(None)
    }
}

// ---------------------------------------------------------------- client

struct Shared {
    connected: AtomicBool,
    client_id: Mutex<String>,
    version: u8,
    events: broadcast::Sender<Event>,
    next_id: AtomicU64,
    salt: u64,
    reply: tokio::sync::OnceCell<String>,
    server: Mutex<ServerInfo>,
    /// Woken when a full `Block` subscription has room again.
    space: Arc<tokio::sync::Notify>,
    limit: Limit,
}

impl Shared {
    fn emit(&self, e: Event) {
        let _ = self.events.send(e);
    }
}

/// An MQTT client. Cheap to clone; every clone drives the same connection.
/// The connection closes when the last clone (and the last
/// [`Subscription`]) is dropped, or on [`Client::disconnect`].
#[derive(Clone)]
pub struct Client {
    tx: mpsc::UnboundedSender<Cmd>,
    sh: Arc<Shared>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").field("client_id", &self.client_id()).field("connected", &self.is_connected()).finish()
    }
}

impl Client {
    /// Start configuring a client for `url`: `mqtt://`, `mqtts://`, `ws://`,
    /// `wss://`, `quic://`, `unix://` or a bare `host:port`.
    pub fn builder(url: &str) -> ClientBuilder {
        ClientBuilder { o: Options::new(url) }
    }

    /// Connect with default options.
    pub async fn connect(url: &str, client_id: &str) -> Result<Client> {
        Client::builder(url).client_id(client_id).connect().await
    }

    fn send(&self, c: Cmd) -> Result<()> {
        self.tx.send(c).map_err(|_| Error::Closed)
    }

    pub fn is_connected(&self) -> bool {
        self.sh.connected.load(Ordering::Acquire)
    }

    /// The client id (the server-assigned one if we connected without an id).
    pub fn client_id(&self) -> String {
        self.sh.client_id.lock().unwrap().clone()
    }

    /// What the server said in the latest CONNACK.
    pub fn server_info(&self) -> ServerInfo {
        self.sh.server.lock().unwrap().clone()
    }

    /// Connection state changes from now on.
    pub fn events(&self) -> broadcast::Receiver<Event> {
        self.sh.events.subscribe()
    }

    /// Publish a message; set options on the returned builder, then `send()`.
    pub fn publish(&self, topic: impl Into<String>, payload: impl Into<Bytes>) -> PublishBuilder<'_> {
        let topic = topic.into();
        let p = if codec::valid_topic(&topic) {
            Ok(Publish { dup: false, qos: QoS::AtMostOnce, retain: false, topic: topic.into(), pkid: 0, payload: payload.into(), props: None })
        } else {
            Err(Error::InvalidTopic(topic))
        };
        PublishBuilder { c: self, p, props: Properties::default() }
    }

    /// Answer a request received with a response topic (MQTT 5).
    pub fn respond(&self, request: &Message, payload: impl Into<Bytes>) -> PublishBuilder<'_> {
        match request.response_topic() {
            Some(t) => {
                let mut b = self.publish(t, payload);
                b.props.correlation_data = request.correlation_data().cloned();
                b
            }
            None => PublishBuilder { c: self, p: Err(Error::Unsupported("responding to a message without a response topic")), props: Properties::default() },
        }
    }

    /// Subscribe to one filter.
    pub async fn subscribe(&self, filter: &str, qos: QoS) -> Result<Subscription> {
        self.subscribe_with(&[(filter, SubOptions::qos(qos))]).await
    }

    /// Subscribe to several filters with full MQTT 5 options (no-local,
    /// retain-as-published, retain handling). All arrive on one [`Subscription`].
    pub async fn subscribe_with(&self, filters: &[(&str, SubOptions)]) -> Result<Subscription> {
        self.subscribe_limited(filters, self.sh.limit).await
    }

    /// Like [`subscribe_with`](Self::subscribe_with), with its own queue limit:
    /// for example `Limit::drop_oldest(100)` for a dashboard that only shows
    /// recent values, or `Limit::block(1000)` for a consumer that must not lose
    /// messages.
    pub async fn subscribe_limited(&self, filters: &[(&str, SubOptions)], limit: Limit) -> Result<Subscription> {
        let q = Queue::new(limit, Some(self.sh.space.clone()));
        let id = self.sh.next_id.fetch_add(1, Ordering::Relaxed);
        let granted = self.subscribe_raw(filters, Some((id, q.clone()))).await?;
        Ok(Subscription { q, id, client: self.clone(), granted })
    }

    async fn subscribe_raw(&self, filters: &[(&str, SubOptions)], route: Option<(u64, Arc<Queue<Message>>)>) -> Result<Vec<u8>> {
        if filters.is_empty() {
            return Err(Error::InvalidTopic(String::new()));
        }
        if let Some((f, _)) = filters.iter().find(|(f, _)| !codec::valid_filter(f)) {
            return Err(Error::InvalidTopic(f.to_string()));
        }
        let (ack, rx) = oneshot::channel();
        let filters = filters.iter().map(|(f, o)| (f.to_string(), *o)).collect();
        self.send(Cmd::Subscribe(SubReq { filters, route, ack: Some(ack) }))?;
        rx.await.map_err(|_| Error::Closed)?
    }

    /// Remove filters; any [`Subscription`] using them stops receiving them.
    pub async fn unsubscribe(&self, filters: &[&str]) -> Result<()> {
        let (ack, rx) = oneshot::channel();
        self.send(Cmd::Unsubscribe { filters: filters.iter().map(|f| f.to_string()).collect(), ack: Some(ack) })?;
        rx.await.map_err(|_| Error::Closed)?
    }

    /// Send a request and wait for the answer (MQTT 5 response topic +
    /// correlation data). The reply topic is subscribed on first use.
    pub fn request(&self, topic: impl Into<String>, payload: impl Into<Bytes>) -> RequestBuilder<'_> {
        RequestBuilder { p: self.publish(topic, payload).qos(QoS::AtLeastOnce), timeout: Duration::from_secs(10) }
    }

    async fn reply_topic(&self) -> Result<&str> {
        if self.sh.version != V5 {
            return Err(Error::Unsupported("request/response needs MQTT 5"));
        }
        let t = self
            .sh
            .reply
            .get_or_try_init(|| async {
                let prefix = self.server_info().response_information.unwrap_or_else(|| "reply".into());
                let id = self.client_id();
                let t = if id.is_empty() || !codec::valid_topic(&id) {
                    format!("{}/{:016x}", prefix.trim_end_matches('/'), self.sh.salt)
                } else {
                    format!("{}/{id}/{:08x}", prefix.trim_end_matches('/'), self.sh.salt as u32)
                };
                self.subscribe_raw(&[(&t, SubOptions::qos(QoS::AtLeastOnce))], None).await?;
                Ok::<_, Error>(t)
            })
            .await?;
        Ok(t.as_str())
    }

    /// Close the connection cleanly (the server does not publish the will).
    pub async fn disconnect(&self) -> Result<()> {
        let (ack, rx) = oneshot::channel();
        self.send(Cmd::Disconnect(ack))?;
        let _ = rx.await;
        Ok(())
    }
}

/// Messages for the filters of one subscribe call. Dropping it unsubscribes
/// (unless another subscription uses the same filter).
pub struct Subscription {
    q: Arc<Queue<Message>>,
    id: u64,
    client: Client,
    granted: Vec<u8>,
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription").field("id", &self.id).field("granted", &self.granted).finish()
    }
}

impl Subscription {
    /// The next message; `None` once the client has closed.
    pub async fn recv(&mut self) -> Option<Message> {
        self.q.pop().await
    }
    /// A message if one is waiting.
    pub fn try_recv(&mut self) -> Option<Message> {
        self.q.try_pop()
    }
    /// Messages waiting to be read.
    pub fn len(&self) -> usize {
        self.q.len()
    }
    pub fn is_empty(&self) -> bool {
        self.q.len() == 0
    }
    /// Messages discarded because the queue was full (see [`Limit`]).
    pub fn dropped(&self) -> u64 {
        self.q.dropped()
    }
    /// Granted QoS per filter, or a failure code (>= 0x80) for refused ones.
    pub fn granted(&self) -> &[u8] {
        &self.granted
    }
    /// The client this subscription belongs to.
    pub fn client(&self) -> &Client {
        &self.client
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.q.close();
        let _ = self.client.tx.send(Cmd::DropRoute(self.id));
    }
}

/// Options for one publish. Finish with [`send`](Self::send) or [`queue`](Self::queue).
#[must_use = "call .send().await or .queue()"]
pub struct PublishBuilder<'a> {
    c: &'a Client,
    p: Result<Publish>,
    props: Properties,
}

impl std::fmt::Debug for PublishBuilder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublishBuilder").field("publish", &self.p).finish_non_exhaustive()
    }
}

impl<'a> PublishBuilder<'a> {
    pub fn qos(mut self, qos: QoS) -> Self {
        if let Ok(p) = &mut self.p {
            p.qos = qos;
        }
        self
    }
    pub fn retain(mut self, retain: bool) -> Self {
        if let Ok(p) = &mut self.p {
            p.retain = retain;
        }
        self
    }
    /// MQTT 5: drop the message if not delivered within this time.
    pub fn message_expiry(mut self, d: Duration) -> Self {
        self.props.message_expiry_interval = Some(d.as_secs().min(u32::MAX as u64) as u32);
        self
    }
    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.props.content_type = Some(ct.into().into());
        self
    }
    pub fn response_topic(mut self, t: impl Into<String>) -> Self {
        self.props.response_topic = Some(t.into().into());
        self
    }
    pub fn correlation_data(mut self, d: impl Into<Bytes>) -> Self {
        self.props.correlation_data = Some(d.into());
        self
    }
    pub fn user_property(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.props.user_properties.push((k.into().into(), v.into().into()));
        self
    }
    /// Replace all MQTT 5 properties.
    pub fn properties(mut self, props: Properties) -> Self {
        self.props = props;
        self
    }

    fn build(self) -> Result<(Publish, &'a Client)> {
        let mut p = self.p?;
        if self.c.sh.version == V5 && !self.props.is_empty() {
            p.props = Some(Arc::new(self.props));
        }
        Ok((p, self.c))
    }

    /// Publish and wait: QoS 0 until written, QoS 1 until PUBACK, QoS 2 until PUBCOMP.
    pub async fn send(self) -> Result<()> {
        let (p, c) = self.build()?;
        let (ack, rx) = oneshot::channel();
        c.send(Cmd::Publish(Out { p, ack: Some(ack), sid: None }))?;
        rx.await.map_err(|_| Error::Closed)?
    }

    /// Hand the message to the client without waiting for the outcome.
    pub fn queue(self) -> Result<()> {
        let (p, c) = self.build()?;
        c.send(Cmd::Publish(Out { p, ack: None, sid: None }))
    }
}

/// A request in flight. Finish with [`send`](Self::send).
#[must_use = "call .send().await"]
pub struct RequestBuilder<'a> {
    p: PublishBuilder<'a>,
    timeout: Duration,
}

impl std::fmt::Debug for RequestBuilder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestBuilder").field("publish", &self.p).field("timeout", &self.timeout).finish()
    }
}

impl RequestBuilder<'_> {
    pub fn qos(mut self, qos: QoS) -> Self {
        self.p = self.p.qos(qos);
        self
    }
    /// How long to wait for the answer (default 10 s).
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = d;
        self
    }
    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.p = self.p.content_type(ct);
        self
    }
    pub fn user_property(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.p = self.p.user_property(k, v);
        self
    }

    /// Publish the request and wait for the matching response.
    pub async fn send(self) -> Result<Message> {
        let c = self.p.c;
        let reply = c.reply_topic().await?.to_string();
        let n = c.sh.next_id.fetch_add(1, Ordering::Relaxed);
        let mut corr = Vec::with_capacity(16);
        corr.extend_from_slice(&c.sh.salt.to_be_bytes());
        corr.extend_from_slice(&n.to_be_bytes());
        let corr = Bytes::from(corr);
        let (tx, rx) = oneshot::channel();
        c.send(Cmd::Request(corr.clone(), tx))?;
        let sent = self.p.response_topic(reply).correlation_data(corr.clone()).send().await;
        if let Err(e) = sent {
            let _ = c.send(Cmd::CancelRequest(corr));
            return Err(e);
        }
        match tokio::time::timeout(self.timeout, rx).await {
            Ok(Ok(m)) => Ok(m),
            Ok(Err(_)) => Err(Error::Closed),
            Err(_) => {
                let _ = c.send(Cmd::CancelRequest(corr));
                Err(Error::Timeout)
            }
        }
    }
}

// ---------------------------------------------------------------- event loop

type Reply<T> = oneshot::Sender<Result<T>>;

struct Out {
    p: Publish,
    ack: Option<Reply<()>>,
    sid: Option<u64>,
}

struct SubReq {
    filters: Vec<(String, SubOptions)>,
    route: Option<(u64, Arc<Queue<Message>>)>,
    ack: Option<Reply<Vec<u8>>>,
}

enum Cmd {
    Publish(Out),
    Subscribe(SubReq),
    Unsubscribe { filters: Vec<String>, ack: Option<Reply<()>> },
    DropRoute(u64),
    Request(Bytes, oneshot::Sender<Message>),
    CancelRequest(Bytes),
    Disconnect(oneshot::Sender<()>),
}

struct Inflight {
    out: Out,
    seq: u64,
    /// PUBREC received, PUBREL sent (QoS 2).
    released: bool,
}

enum Waiter {
    Sub(SubReq),
    Unsub { filters: Vec<String>, ack: Option<Reply<()>> },
}

struct Route {
    filters: Vec<String>,
    q: Arc<Queue<Message>>,
}

impl Drop for Route {
    fn drop(&mut self) {
        self.q.close();
    }
}

enum End {
    Lost(String),
    Closed,
}

fn seed() -> u64 {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0);
    let local = 0u8;
    let mut x = t ^ (&local as *const u8 as u64).rotate_left(32) ^ (std::process::id() as u64) << 16;
    // splitmix64 finaliser
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn strip_share(f: &str) -> &str {
    match f.strip_prefix("$share/") {
        Some(rest) => rest.split_once('/').map_or(rest, |(_, f)| f),
        None => f,
    }
}

struct Loop {
    o: Options,
    sh: Arc<Shared>,
    pending: VecDeque<Out>,
    inflight: HashMap<u16, Inflight>,
    seq: u64,
    in_qos2: HashSet<u16>,
    /// Filters to restore when the server lost our session.
    subs: Vec<(String, SubOptions)>,
    routes: HashMap<u64, Route>,
    waiters: HashMap<u16, Waiter>,
    deferred: VecDeque<Cmd>,
    requests: HashMap<Bytes, oneshot::Sender<Message>>,
    next_pkid: u16,
    store: Option<Store>,
    rnd: u64,
    recv_max: usize,
    max_qos: QoS,
    online: bool,
    closing: Option<Option<oneshot::Sender<()>>>,
    wbuf: BytesMut,
}

impl Loop {
    fn new(o: Options, sh: Arc<Shared>, store: Option<Store>) -> Loop {
        Loop {
            o,
            rnd: sh.salt | 1,
            sh,
            pending: VecDeque::new(),
            inflight: HashMap::new(),
            seq: 0,
            in_qos2: HashSet::new(),
            subs: Vec::new(),
            routes: HashMap::new(),
            waiters: HashMap::new(),
            deferred: VecDeque::new(),
            requests: HashMap::new(),
            next_pkid: 0,
            store,
            recv_max: 65_535,
            max_qos: QoS::ExactlyOnce,
            online: false,
            closing: None,
            wbuf: BytesMut::with_capacity(8 * 1024),
        }
    }

    fn random(&mut self) -> u64 {
        // xorshift64
        self.rnd ^= self.rnd << 13;
        self.rnd ^= self.rnd >> 7;
        self.rnd ^= self.rnd << 17;
        self.rnd
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Cmd>, mut first: Option<Reply<()>>) {
        let mut attempt: u32 = 0;
        loop {
            if self.closing.is_some() {
                break;
            }
            match self.handshake().await {
                Ok((io, rbuf, ca)) => {
                    attempt = 0;
                    self.on_connected(&ca);
                    if let Some(f) = first.take() {
                        let _ = f.send(Ok(()));
                    }
                    let end = self.session(io, rbuf, &mut rx).await;
                    self.on_lost();
                    match end {
                        End::Closed => break,
                        End::Lost(reason) => {
                            tracing::debug!(client = %self.o.client_id, "connection lost: {reason}");
                            self.sh.emit(Event::Disconnected { reason });
                        }
                    }
                }
                Err(e) => {
                    if let Some(f) = first.take() {
                        let _ = f.send(Err(e));
                        self.shutdown();
                        return;
                    }
                    tracing::debug!(client = %self.o.client_id, "connect to {} failed: {e}", self.o.url);
                }
            }
            if !self.o.reconnect.enabled {
                break;
            }
            let r = self.random();
            let delay = self.o.reconnect.delay(attempt, r);
            attempt = attempt.saturating_add(1);
            self.sh.emit(Event::Reconnecting { attempt, delay });
            let sleep = tokio::time::sleep(delay);
            tokio::pin!(sleep);
            loop {
                tokio::select! {
                    _ = &mut sleep => break,
                    c = rx.recv() => match c {
                        Some(c) => self.command(c),
                        None => self.closing = Some(None),
                    }
                }
                if self.closing.is_some() {
                    break;
                }
            }
        }
        self.shutdown();
    }

    /// Fail everything still waiting and announce the end.
    fn shutdown(&mut self) {
        self.sh.connected.store(false, Ordering::Release);
        let err = || Error::Closed;
        for o in self.pending.drain(..) {
            if let Some(a) = o.ack {
                let _ = a.send(Err(err()));
            }
        }
        for (_, f) in self.inflight.drain() {
            if let Some(a) = f.out.ack {
                let _ = a.send(Err(err()));
            }
        }
        let waiters: Vec<Waiter> = self.waiters.drain().map(|(_, w)| w).collect();
        let deferred: Vec<Cmd> = self.deferred.drain(..).collect();
        for w in waiters {
            fail_waiter(w);
        }
        for c in deferred {
            match c {
                Cmd::Subscribe(s) => fail_waiter(Waiter::Sub(s)),
                Cmd::Unsubscribe { filters, ack } => fail_waiter(Waiter::Unsub { filters, ack }),
                _ => {}
            }
        }
        self.routes.clear();
        self.requests.clear();
        if let Some(Some(a)) = self.closing.take() {
            let _ = a.send(());
        }
        self.sh.emit(Event::Closed);
    }

    async fn handshake(&mut self) -> Result<(BoxIo, BytesMut, ConnAck)> {
        let mut io = transport::open(&self.o).await?;
        let o = &self.o;
        let mut props = o.props.clone();
        if o.v5() {
            props.session_expiry_interval = props.session_expiry_interval.or(o.session_expiry);
            props.receive_maximum = Some(o.receive_maximum);
            props.maximum_packet_size = Some(o.max_packet_size.min(u32::MAX as usize) as u32);
            props.request_response_information.get_or_insert(1);
        }
        let id = self.sh.client_id.lock().unwrap().clone();
        let connect = Connect {
            protocol_level: o.version,
            clean_session: o.clean_start,
            keep_alive: o.keep_alive.as_secs().min(u16::MAX as u64) as u16,
            client_id: id.into(),
            will: o.will.as_ref().and_then(|f| f()).map(|w| w.to_codec()),
            username: o.username.as_deref().map(Str::from),
            password: o.password.clone(),
            props,
        };
        let mut b = BytesMut::new();
        codec::encode(&Packet::Connect(Box::new(connect)), &mut b, o.version);
        let version = o.version;
        let max = o.max_packet_size;
        let fut = async move {
            io.write_all(&b).await?;
            io.flush().await?;
            let mut rbuf = BytesMut::with_capacity(8 * 1024);
            loop {
                if let Some(p) = codec::decode(&mut rbuf, max, version)? {
                    return match p {
                        Packet::ConnAck(ca) if ca.code == 0 => Ok((io, rbuf, *ca)),
                        Packet::ConnAck(ca) => Err(Error::ConnectRejected(ca.code)),
                        Packet::Auth(_) => Err(Error::Unsupported("enhanced authentication (AUTH)")),
                        p => Err(Error::Protocol(format!("expected CONNACK, got {p:?}"))),
                    };
                }
                if io.read_buf(&mut rbuf).await? == 0 {
                    return Err(Error::Protocol("connection closed before CONNACK".into()));
                }
            }
        };
        tokio::time::timeout(self.o.connect_timeout, fut).await.map_err(|_| Error::Timeout)?
    }

    fn on_connected(&mut self, ca: &ConnAck) {
        let p = &ca.props;
        let info = ServerInfo {
            session_present: ca.session_present,
            receive_maximum: p.receive_maximum.unwrap_or(u16::MAX),
            maximum_qos: p.maximum_qos.and_then(|q| QoS::from_u8(q).ok()),
            retain_available: p.retain_available.unwrap_or(1) == 1,
            maximum_packet_size: p.maximum_packet_size,
            keep_alive: p.server_keep_alive,
            assigned_client_id: p.assigned_client_identifier.as_ref().map(|s| s.to_string()),
            response_information: p.response_information.as_ref().map(|s| s.to_string()),
        };
        if let Some(id) = &info.assigned_client_id {
            *self.sh.client_id.lock().unwrap() = id.clone();
        }
        self.recv_max = info.receive_maximum.max(1) as usize;
        self.max_qos = info.maximum_qos.unwrap_or(QoS::ExactlyOnce);
        let session_present = ca.session_present;
        *self.sh.server.lock().unwrap() = info;
        self.online = true;

        // What the server forgot must be sent again.
        let mut infl: Vec<(u16, Inflight)> = self.inflight.drain().collect();
        infl.sort_by_key(|(_, f)| f.seq);
        if session_present {
            for (pkid, mut f) in infl {
                if f.released {
                    self.encode(&Packet::PubRel(Ack::new(pkid)));
                } else {
                    f.out.p.dup = true;
                    self.encode(&Packet::Publish(f.out.p.clone()));
                }
                self.inflight.insert(pkid, f);
            }
        } else {
            self.in_qos2.clear();
            if !self.subs.is_empty() {
                let filters = self.subs.iter().map(|(f, o)| SubscribeFilter { filter: f.as_str().into(), opts: *o }).collect();
                let pkid = self.alloc_pkid();
                self.encode(&Packet::Subscribe(Subscribe { pkid, filters, props: None }));
                self.waiters.insert(pkid, Waiter::Unsub { filters: Vec::new(), ack: None });
                // ack ignored
            }
            for (_, f) in infl.into_iter().rev() {
                if f.released {
                    // The server already has it (PUBREC); its new session cannot complete the flow.
                    self.finish(f.out, Ok(()));
                } else {
                    let mut out = f.out;
                    out.p.dup = false;
                    self.pending.push_front(out);
                }
            }
        }
        let deferred: Vec<Cmd> = self.deferred.drain(..).collect();
        for c in deferred {
            self.command(c);
        }
        self.sh.connected.store(true, Ordering::Release);
        self.sh.emit(Event::Connected { session_present });
    }

    fn on_lost(&mut self) {
        self.online = false;
        self.sh.connected.store(false, Ordering::Release);
        self.wbuf.clear();
        // Subscribe/unsubscribe requests without an answer are sent again after reconnecting.
        let mut ws: Vec<(u16, Waiter)> = self.waiters.drain().collect();
        ws.sort_by_key(|(k, _)| *k);
        for (_, w) in ws.into_iter().rev() {
            match w {
                Waiter::Sub(s) => self.deferred.push_front(Cmd::Subscribe(s)),
                Waiter::Unsub { filters, ack } if !filters.is_empty() || ack.is_some() => self.deferred.push_front(Cmd::Unsubscribe { filters, ack }),
                Waiter::Unsub { .. } => {}
            }
        }
    }

    fn encode(&mut self, p: &Packet) {
        codec::encode(p, &mut self.wbuf, self.o.version);
    }

    fn alloc_pkid(&mut self) -> u16 {
        loop {
            self.next_pkid = self.next_pkid.wrapping_add(1);
            if self.next_pkid == 0 {
                continue;
            }
            if !self.inflight.contains_key(&self.next_pkid) && !self.waiters.contains_key(&self.next_pkid) {
                return self.next_pkid;
            }
        }
    }

    fn finish(&mut self, out: Out, r: Result<()>) {
        if let (Some(sid), Some(s)) = (out.sid, self.store.as_mut()) {
            s.remove(sid);
        }
        if let Some(a) = out.ack {
            let _ = a.send(r);
        }
    }

    fn command(&mut self, c: Cmd) {
        match c {
            Cmd::Publish(mut out) => {
                if self.online && out.p.qos > self.max_qos {
                    if let Some(a) = out.ack {
                        let _ = a.send(Err(Error::Unsupported("QoS above the server maximum")));
                    }
                    return;
                }
                if !self.online {
                    let refuse = if self.o.offline_queue == 0 || (out.p.qos == QoS::AtMostOnce && !self.o.queue_qos0) {
                        Some(Error::NotConnected)
                    } else if self.pending.len() >= self.o.offline_queue {
                        Some(Error::QueueFull)
                    } else {
                        None
                    };
                    if let Some(e) = refuse {
                        if let Some(a) = out.ack {
                            let _ = a.send(Err(e));
                        }
                        return;
                    }
                }
                if out.sid.is_none() && (!self.online || out.p.qos != QoS::AtMostOnce) {
                    if let Some(s) = self.store.as_mut() {
                        out.sid = s.put(&out.p);
                    }
                }
                self.pending.push_back(out);
            }
            Cmd::Subscribe(s) => {
                if !self.online {
                    self.deferred.push_back(Cmd::Subscribe(s));
                    return;
                }
                let filters = s.filters.iter().map(|(f, o)| SubscribeFilter { filter: f.as_str().into(), opts: *o }).collect();
                let pkid = self.alloc_pkid();
                self.encode(&Packet::Subscribe(Subscribe { pkid, filters, props: None }));
                self.waiters.insert(pkid, Waiter::Sub(s));
            }
            Cmd::Unsubscribe { filters, ack } => {
                self.subs.retain(|(f, _)| !filters.contains(f));
                for r in self.routes.values_mut() {
                    r.filters.retain(|f| !filters.contains(f));
                }
                if !self.online {
                    self.deferred.push_back(Cmd::Unsubscribe { filters, ack });
                    return;
                }
                let pkid = self.alloc_pkid();
                self.encode(&Packet::Unsubscribe(Unsubscribe { pkid, filters: filters.iter().map(|f| f.as_str().into()).collect(), props: None }));
                self.waiters.insert(pkid, Waiter::Unsub { filters, ack });
            }
            Cmd::DropRoute(id) => {
                let Some(r) = self.routes.remove(&id) else { return };
                let unused: Vec<String> =
                    std::mem::take(&mut { r }.filters).into_iter().filter(|f| !self.routes.values().any(|o| o.filters.contains(f))).collect();
                if !unused.is_empty() {
                    self.command(Cmd::Unsubscribe { filters: unused, ack: None });
                }
            }
            Cmd::Request(corr, tx) => {
                self.requests.insert(corr, tx);
            }
            Cmd::CancelRequest(corr) => {
                self.requests.remove(&corr);
            }
            Cmd::Disconnect(ack) => self.closing = Some(Some(ack)),
        }
    }

    /// Move queued messages onto the wire as far as the server's receive maximum allows.
    fn pump(&mut self, written: &mut Vec<Out>) {
        while let Some(front) = self.pending.front() {
            if front.p.qos != QoS::AtMostOnce && self.inflight.len() >= self.recv_max {
                break;
            }
            let mut out = self.pending.pop_front().unwrap();
            if out.p.qos == QoS::AtMostOnce {
                out.p.pkid = 0;
                self.encode(&Packet::Publish(out.p.clone()));
                written.push(out);
            } else {
                let pkid = self.alloc_pkid();
                out.p.pkid = pkid;
                self.encode(&Packet::Publish(out.p.clone()));
                self.seq += 1;
                self.inflight.insert(pkid, Inflight { out, seq: self.seq, released: false });
            }
            if self.wbuf.len() > 256 * 1024 {
                break;
            }
        }
    }

    async fn session(&mut self, io: BoxIo, mut rbuf: BytesMut, rx: &mut mpsc::UnboundedReceiver<Cmd>) -> End {
        let (mut rd, mut wr) = tokio::io::split(io);
        let ka = Duration::from_secs(self.sh.server.lock().unwrap().keep_alive.map(u64::from).unwrap_or(self.o.keep_alive.as_secs()));
        let every = transport::ping_every(ka);
        let mut ping = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ping_sent: Option<Instant> = None;
        let mut written = Vec::new();
        // Packets that arrived together with the CONNACK.
        if let Err(e) = self.read_packets(&mut rbuf, &mut ping_sent) {
            return End::Lost(e);
        }
        loop {
            self.pump(&mut written);
            if self.closing.is_some() {
                self.encode(&Packet::Disconnect(Disconnect::default()));
            }
            if !self.wbuf.is_empty() {
                let r = async {
                    wr.write_all(&self.wbuf).await?;
                    wr.flush().await
                }
                .await;
                self.wbuf.clear();
                if let Err(e) = r {
                    for o in written.drain(..).rev() {
                        self.pending.push_front(o);
                    }
                    return End::Lost(format!("write failed: {e}"));
                }
                for o in written.drain(..) {
                    self.finish(o, Ok(()));
                }
            }
            if self.closing.is_some() {
                let _ = wr.shutdown().await;
                return End::Closed;
            }
            // A full `Block` subscription pauses reading (backpressure).
            let paused = self.routes.values().any(|r| r.q.is_full_blocking());
            let space = self.sh.space.clone();
            tokio::select! {
                _ = space.notified(), if paused => {}
                r = rd.read_buf(&mut rbuf), if !paused => match r {
                    Ok(0) => return End::Lost("connection closed by the server".into()),
                    Ok(_) => if let Err(e) = self.read_packets(&mut rbuf, &mut ping_sent) { return End::Lost(e) },
                    Err(e) => return End::Lost(format!("read failed: {e}")),
                },
                c = rx.recv() => match c {
                    Some(c) => {
                        self.command(c);
                        for _ in 0..1024 {
                            match rx.try_recv() {
                                Ok(c) => self.command(c),
                                Err(_) => break,
                            }
                        }
                    }
                    None => self.closing = Some(None),
                },
                _ = ping.tick() => {
                    // While paused we do not read, so a missing PINGRESP proves nothing.
                    if !paused && ping_sent.is_some_and(|t| t.elapsed() >= every) {
                        return End::Lost("no PINGRESP from the server".into());
                    }
                    if ping_sent.is_none() || paused {
                        ping_sent = Some(Instant::now());
                        self.encode(&Packet::PingReq);
                    }
                }
            }
        }
    }

    fn read_packets(&mut self, rbuf: &mut BytesMut, ping_sent: &mut Option<Instant>) -> Result<(), String> {
        loop {
            match codec::decode(rbuf, self.o.max_packet_size, self.o.version) {
                Ok(Some(p)) => self.packet(p, ping_sent)?,
                Ok(None) => return Ok(()),
                Err(e) => return Err(format!("bad packet from server: {e}")),
            }
        }
    }

    fn packet(&mut self, p: Packet, ping_sent: &mut Option<Instant>) -> Result<(), String> {
        match p {
            Packet::Publish(p) => match p.qos {
                QoS::AtMostOnce => self.deliver(p),
                QoS::AtLeastOnce => {
                    let pkid = p.pkid;
                    self.deliver(p);
                    self.encode(&Packet::PubAck(Ack::new(pkid)));
                }
                QoS::ExactlyOnce => {
                    let pkid = p.pkid;
                    if self.in_qos2.insert(pkid) {
                        self.deliver(p);
                    }
                    self.encode(&Packet::PubRec(Ack::new(pkid)));
                }
            },
            Packet::PubRel(a) => {
                self.in_qos2.remove(&a.pkid);
                self.encode(&Packet::PubComp(Ack::new(a.pkid)));
            }
            Packet::PubAck(a) => {
                if let Some(f) = self.inflight.remove(&a.pkid) {
                    let r = if a.reason >= 0x80 { Err(Error::Rejected(a.reason)) } else { Ok(()) };
                    self.finish(f.out, r);
                }
            }
            Packet::PubRec(a) => {
                if a.reason >= 0x80 {
                    if let Some(f) = self.inflight.remove(&a.pkid) {
                        self.finish(f.out, Err(Error::Rejected(a.reason)));
                    }
                } else {
                    if let Some(f) = self.inflight.get_mut(&a.pkid) {
                        f.released = true;
                    }
                    self.encode(&Packet::PubRel(Ack::new(a.pkid)));
                }
            }
            Packet::PubComp(a) => {
                if let Some(f) = self.inflight.remove(&a.pkid) {
                    self.finish(f.out, Ok(()));
                }
            }
            Packet::SubAck(sa) => match self.waiters.remove(&sa.pkid) {
                Some(Waiter::Sub(s)) => {
                    let mut granted = Vec::new();
                    for ((f, o), code) in s.filters.iter().zip(sa.codes.iter().copied().chain(std::iter::repeat(0x80))) {
                        if code < 0x80 {
                            match self.subs.iter_mut().find(|(g, _)| g == f) {
                                Some(e) => e.1 = *o,
                                None => self.subs.push((f.clone(), *o)),
                            }
                            granted.push(f.clone());
                        }
                    }
                    let codes = sa.codes;
                    if granted.is_empty() {
                        if let Some(a) = s.ack {
                            let _ = a.send(Err(Error::Rejected(codes.first().copied().unwrap_or(0x80))));
                        }
                    } else {
                        if let Some((id, q)) = s.route {
                            self.routes.insert(id, Route { filters: granted, q });
                        }
                        if let Some(a) = s.ack {
                            let _ = a.send(Ok(codes));
                        }
                    }
                }
                Some(Waiter::Unsub { .. }) | None => {}
            },
            Packet::UnsubAck(ua) => {
                if let Some(Waiter::Unsub { ack: Some(a), .. }) = self.waiters.remove(&ua.pkid) {
                    let bad = ua.codes.iter().copied().find(|c| *c >= 0x80 && *c != 0x11); // 0x11: no subscription existed
                    let _ = a.send(bad.map_or(Ok(()), |c| Err(Error::Rejected(c))));
                }
            }
            Packet::PingResp => *ping_sent = None,
            Packet::Disconnect(d) => {
                let why = d.props.as_ref().and_then(|p| p.reason_string.as_ref()).map(|s| format!(": {s}")).unwrap_or_default();
                return Err(format!("server disconnected (reason 0x{:02X}){why}", d.reason));
            }
            Packet::Auth(_) => return Err("enhanced authentication (AUTH) is not supported".into()),
            other => return Err(format!("unexpected packet from server: {other:?}")),
        }
        Ok(())
    }

    fn deliver(&mut self, p: Publish) {
        let m = Message::from_publish(p);
        if let Some(cd) = m.correlation_data() {
            if let Some(tx) = self.requests.remove(cd) {
                let _ = tx.send(m);
                return;
            }
        }
        let mut n = 0;
        for r in self.routes.values() {
            if r.filters.iter().any(|f| codec::matches(strip_share(f), &m.topic)) {
                r.q.push(m.clone());
                n += 1;
            }
        }
        if n == 0 {
            tracing::trace!(topic = %m.topic, "message for no subscription");
        }
    }
}

fn fail_waiter(w: Waiter) {
    match w {
        Waiter::Sub(SubReq { ack: Some(a), .. }) => {
            let _ = a.send(Err(Error::Closed));
        }
        Waiter::Unsub { ack: Some(a), .. } => {
            let _ = a.send(Err(Error::Closed));
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::Endpoint;

    #[test]
    fn urls() {
        assert_eq!(Endpoint::parse("mqtt://broker:1884").unwrap(), Endpoint::Tcp { host: "broker".into(), port: 1884 });
        assert_eq!(Endpoint::parse("localhost").unwrap(), Endpoint::Tcp { host: "localhost".into(), port: 1883 });
        assert_eq!(Endpoint::parse("mqtts://h").unwrap(), Endpoint::Tls { host: "h".into(), port: 8883 });
        assert_eq!(Endpoint::parse("wss://h").unwrap(), Endpoint::Ws { host: "h".into(), port: 8084, path: "/mqtt".into(), tls: true });
        assert_eq!(Endpoint::parse("ws://h:80/ws").unwrap(), Endpoint::Ws { host: "h".into(), port: 80, path: "/ws".into(), tls: false });
        assert_eq!(Endpoint::parse("quic://[::1]:9").unwrap(), Endpoint::Quic { host: "::1".into(), port: 9 });
        assert_eq!(Endpoint::parse("unix:///run/x.sock").unwrap(), Endpoint::Unix("/run/x.sock".into()));
        assert!(Endpoint::parse("gopher://h").is_err());
        assert!(Endpoint::parse("mqtt://h:x").is_err());
    }

    #[test]
    fn shared_filters() {
        assert_eq!(strip_share("$share/g/a/+"), "a/+");
        assert_eq!(strip_share("a/b"), "a/b");
    }

    #[test]
    fn backoff_grows_and_caps() {
        let r = Reconnect { jitter: false, ..Reconnect::default() };
        assert_eq!(r.delay(0, 0), Duration::from_millis(500));
        assert_eq!(r.delay(1, 0), Duration::from_secs(1));
        assert_eq!(r.delay(30, 0), Duration::from_secs(30));
        let j = Reconnect::default();
        let d = j.delay(2, 12345);
        assert!(d >= Duration::from_secs(1) && d <= Duration::from_secs(2));
    }
}
