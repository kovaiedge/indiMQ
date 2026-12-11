//! Cluster linking.
//!
//! Independent IndiMQ nodes are linked in a full mesh. Each node tells its
//! peers which topic filters its local clients subscribe to ("routes"), and
//! a published message is forwarded only to peers with a matching route.
//! Messages received from a peer are delivered locally and never forwarded
//! again, so there are no loops and no duplicate hops.
//!
//! ```text
//!   node A ──(A dials B: A→B publishes, B→A routes)──▶ node B
//!   node A ◀──(B dials A: B→A publishes, A→B routes)── node B
//! ```
//!
//! * Links authenticate with a shared secret (challenge/response, SHA-256).
//! * Each peer has a bounded outbound queue that keeps filling while the
//!   link is down (store-and-forward for short outages).
//! * Retained messages are sent to every peer so all nodes serve them.
//! * Sessions are node-local: a client reconnecting to another node gets
//!   a fresh session there. Shared subscriptions balance per node.

use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Weak,
    },
    time::{Duration, Instant},
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use indimq_codec::{decode_properties, encode_properties, QoS, Str};
use parking_lot::{Mutex, RwLock};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc},
    task::JoinHandle,
};
use tracing::{debug, info, warn};

use crate::{Message, Shared};

const LINK_VERSION: u8 = 1;
const MAX_FRAME: usize = 64 << 20;
/// Frames accepted before the peer has authenticated.
const MAX_HANDSHAKE_FRAME: usize = 4096;

trait LinkIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> LinkIo for T {}

/// Mutual TLS for cluster links (every node presents a certificate signed
/// by the cluster CA and verifies its peers against it).
#[cfg(feature = "tls")]
#[derive(Clone)]
pub struct ClusterTls {
    pub server: Arc<rustls::ServerConfig>,
    pub client: Arc<rustls::ClientConfig>,
    /// Name expected in peers' certificates (SAN), e.g. "indimq-cluster".
    pub server_name: String,
}

#[cfg(feature = "tls")]
impl std::fmt::Debug for ClusterTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ClusterTls({})", self.server_name)
    }
}
const PING_EVERY: Duration = Duration::from_secs(5);
const IDLE_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    /// Unique name of this node.
    pub node_name: String,
    /// Address for incoming links from peers.
    pub bind: SocketAddr,
    /// Peer link addresses (`host:port`).
    pub peers: Vec<String>,
    /// Shared secret; every node in the cluster must use the same one.
    pub secret: String,
    /// Messages queued per peer while its link is down.
    pub buffer: usize,
    pub reconnect_interval: Duration,
    /// Encrypt and mutually authenticate links (recommended outside a
    /// trusted network). The shared secret is still checked inside TLS.
    #[cfg(feature = "tls")]
    pub tls: Option<ClusterTls>,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        ClusterConfig {
            node_name: "node1".into(),
            bind: SocketAddr::from(([0, 0, 0, 0], 7883)),
            peers: Vec::new(),
            secret: String::new(),
            buffer: 100_000,
            reconnect_interval: Duration::from_secs(2),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PeerStatus {
    pub address: String,
    pub node: Option<String>,
    pub connected: bool,
    pub routes: usize,
    pub forwarded: u64,
    pub dropped: u64,
    pub queued: usize,
}

#[derive(Debug, Clone)]
enum RouteEvent {
    Add(String),
    Del(String),
}

struct Peer {
    addr: String,
    node: RwLock<Option<Arc<str>>>,
    routes: RwLock<FilterSet>,
    tx: mpsc::Sender<Arc<Message>>,
    connected: AtomicBool,
    forwarded: AtomicU64,
    dropped: AtomicU64,
    buffer: usize,
    /// Dial loop, aborted when the peer is removed.
    task: parking_lot::Mutex<Option<tokio::task::AbortHandle>>,
}

impl Peer {
    fn new(addr: &str, buffer: usize) -> (Arc<Peer>, mpsc::Receiver<Arc<Message>>) {
        let (tx, rx) = mpsc::channel(buffer.max(16));
        let p = Peer {
            addr: addr.to_string(),
            node: RwLock::new(None),
            routes: RwLock::new(FilterSet::default()),
            tx,
            connected: AtomicBool::new(false),
            forwarded: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            buffer: buffer.max(16),
            task: parking_lot::Mutex::new(None),
        };
        (Arc::new(p), rx)
    }
}

pub struct Cluster {
    #[cfg(feature = "tls")]
    tls: Option<ClusterTls>,
    node: Arc<str>,
    secret: Arc<str>,
    interest: Mutex<HashMap<String, usize>>,
    events: broadcast::Sender<RouteEvent>,
    peers: RwLock<Vec<Arc<Peer>>>,
    buffer: usize,
    reconnect: Duration,
}

/// Strip `$share/<group>/` — peers only need the underlying filter.
fn base_filter(f: &str) -> &str {
    crate::router::parse_shared(f).map(|(_, f)| f).unwrap_or(f)
}

impl Cluster {
    pub(crate) async fn start(shared: Weak<Shared>, cfg: ClusterConfig) -> io::Result<(Arc<Cluster>, SocketAddr, Vec<JoinHandle<()>>)> {
        if cfg.secret.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "cluster.secret must be set"));
        }
        let listener = TcpListener::bind(cfg.bind).await.map_err(|e| io::Error::new(e.kind(), format!("cluster bind {}: {e}", cfg.bind)))?;
        let addr = listener.local_addr()?;
        let (events, _) = broadcast::channel(4096);
        let mut peers = Vec::new();
        let mut rxs = Vec::new();
        for p in &cfg.peers {
            let (peer, rx) = Peer::new(p, cfg.buffer);
            peers.push(peer);
            rxs.push(rx);
        }
        let c = Arc::new(Cluster {
            #[cfg(feature = "tls")]
            tls: cfg.tls.clone(),
            node: cfg.node_name.as_str().into(),
            secret: cfg.secret.as_str().into(),
            interest: Mutex::new(HashMap::new()),
            events,
            peers: RwLock::new(peers),
            buffer: cfg.buffer,
            reconnect: cfg.reconnect_interval,
        });
        info!(node = %c.node, %addr, peers = cfg.peers.len(), "cluster link listener started");
        let mut tasks = vec![tokio::spawn(accept_loop(c.clone(), shared.clone(), listener))];
        let peers: Vec<Arc<Peer>> = c.peers.read().clone();
        for (peer, rx) in peers.into_iter().zip(rxs) {
            let t = tokio::spawn(dial_loop(c.clone(), peer.clone(), rx, cfg.reconnect_interval));
            *peer.task.lock() = Some(t.abort_handle());
            tasks.push(t);
        }
        Ok((c, addr, tasks))
    }

    pub fn node_name(&self) -> &str {
        &self.node
    }

    /// Start dialing a new peer (`host:port`).
    pub(crate) fn add_peer(self: &Arc<Self>, addr: &str) -> Result<(), String> {
        let addr = addr.trim();
        let ok = addr.rsplit_once(':').is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok_and(|p| p > 0));
        if !ok {
            return Err(format!("'{addr}' is not host:port"));
        }
        let mut peers = self.peers.write();
        if peers.iter().any(|p| p.addr == addr) {
            return Err(format!("{addr} is already a peer"));
        }
        let (peer, rx) = Peer::new(addr, self.buffer);
        let t = tokio::spawn(dial_loop(self.clone(), peer.clone(), rx, self.reconnect));
        *peer.task.lock() = Some(t.abort_handle());
        peers.push(peer);
        info!(peer = addr, "cluster peer added");
        Ok(())
    }

    /// Stop dialing a peer and drop its link and queue.
    pub(crate) fn remove_peer(&self, addr: &str) -> bool {
        let mut peers = self.peers.write();
        let Some(i) = peers.iter().position(|p| p.addr == addr) else { return false };
        let p = peers.remove(i);
        if let Some(t) = p.task.lock().take() {
            t.abort();
        }
        info!(peer = addr, "cluster peer removed");
        true
    }

    pub(crate) fn stop_all(&self) {
        for p in self.peers.read().iter() {
            if let Some(t) = p.task.lock().take() {
                t.abort();
            }
        }
    }

    pub fn peers(&self) -> Vec<PeerStatus> {
        self.peers
            .read()
            .iter()
            .map(|p| PeerStatus {
                address: p.addr.clone(),
                node: p.node.read().as_deref().map(String::from),
                connected: p.connected.load(Ordering::Relaxed),
                routes: p.routes.read().len(),
                forwarded: p.forwarded.load(Ordering::Relaxed),
                dropped: p.dropped.load(Ordering::Relaxed),
                queued: p.buffer - p.tx.capacity(),
            })
            .collect()
    }

    pub(crate) fn interest_add(&self, filter: &str) {
        let f = base_filter(filter);
        let mut m = self.interest.lock();
        let n = m.entry(f.to_string()).or_insert(0);
        *n += 1;
        if *n == 1 {
            let _ = self.events.send(RouteEvent::Add(f.to_string()));
        }
    }

    pub(crate) fn interest_remove(&self, filter: &str) {
        let f = base_filter(filter);
        let mut m = self.interest.lock();
        if let Some(n) = m.get_mut(f) {
            *n -= 1;
            if *n == 0 {
                m.remove(f);
                let _ = self.events.send(RouteEvent::Del(f.to_string()));
            }
        }
    }

    fn snapshot(&self) -> Vec<String> {
        self.interest.lock().keys().cloned().collect()
    }

    /// Queue a locally published message for interested peers.
    pub(crate) fn forward(&self, msg: &Arc<Message>, stats: &crate::stats::Stats) -> usize {
        if msg.origin_node.is_some() {
            return 0;
        }
        let mut n = 0;
        for p in self.peers.read().iter() {
            if msg.retain || p.routes.read().matches(&msg.topic) {
                if p.tx.try_send(msg.clone()).is_ok() {
                    n += 1;
                } else {
                    p.dropped.fetch_add(1, Ordering::Relaxed);
                    stats.drop(crate::stats::DropReason::ClusterBuffer);
                }
            }
        }
        n
    }
}

// ----------------------------------------------------------------- framing

mod frame {
    pub const NONCE: u8 = 1;
    pub const HELLO: u8 = 2;
    pub const WELCOME: u8 = 3;
    pub const REJECT: u8 = 4;
    pub const SNAPSHOT: u8 = 5;
    pub const ROUTE_ADD: u8 = 6;
    pub const ROUTE_DEL: u8 = 7;
    pub const PUBLISH: u8 = 8;
    pub const PING: u8 = 9;
}

fn begin(out: &mut BytesMut, kind: u8) -> usize {
    let at = out.len();
    out.put_u32(0);
    out.put_u8(kind);
    at
}

fn finish(out: &mut BytesMut, at: usize) {
    let len = (out.len() - at - 4) as u32;
    out[at..at + 4].copy_from_slice(&len.to_be_bytes());
}

fn put_str(out: &mut BytesMut, s: &str) {
    out.put_u16(s.len() as u16);
    out.put_slice(s.as_bytes());
}

fn get_str(b: &mut Bytes) -> io::Result<String> {
    if b.remaining() < 2 {
        return Err(bad("short frame"));
    }
    let n = b.get_u16() as usize;
    if b.remaining() < n {
        return Err(bad("short frame"));
    }
    String::from_utf8(b.split_to(n).to_vec()).map_err(|_| bad("bad utf8"))
}

fn bad(m: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, m.to_string())
}

fn simple(kind: u8, body: impl FnOnce(&mut BytesMut)) -> BytesMut {
    let mut out = BytesMut::new();
    let at = begin(&mut out, kind);
    body(&mut out);
    finish(&mut out, at);
    out
}

fn encode_publish(out: &mut BytesMut, m: &Message) {
    let at = begin(out, frame::PUBLISH);
    put_str(out, &m.topic);
    put_str(out, &m.from);
    out.put_u8(m.qos as u8);
    out.put_u8(m.retain as u8);
    match &m.props {
        Some(p) => encode_properties(p, out),
        None => out.put_u8(0),
    }
    out.put_slice(&m.payload);
    finish(out, at);
}

fn decode_publish(mut b: Bytes, origin: &Arc<str>) -> io::Result<Message> {
    let topic = get_str(&mut b)?;
    let from = get_str(&mut b)?;
    if b.remaining() < 2 {
        return Err(bad("short publish"));
    }
    let qos = QoS::from_u8(b.get_u8()).map_err(|_| bad("qos"))?;
    let retain = b.get_u8() == 1;
    let props = decode_properties(&mut b).map_err(|e| bad(&e.to_string()))?;
    let mut m = Message::new(Str::from(topic), b, qos, retain, from.into()).with_props(props);
    m.origin_node = Some(origin.clone());
    Ok(m)
}

async fn read_frame<S: AsyncRead + Unpin>(s: &mut S, buf: &mut BytesMut, max: usize) -> io::Result<(u8, Bytes)> {
    loop {
        if buf.len() >= 5 {
            let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
            if len > max || len == 0 {
                return Err(bad("frame too large"));
            }
            if buf.len() >= 4 + len {
                let mut f = buf.split_to(4 + len).freeze();
                f.advance(4);
                let kind = f.get_u8();
                return Ok((kind, f));
            }
            buf.reserve(4 + len - buf.len());
        }
        if s.read_buf(buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
}

fn mac(secret: &str, nonce: &[u8], node: &str) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"indimq-link-v1");
    h.update(secret.as_bytes());
    h.update(nonce);
    h.update(node.as_bytes());
    h.finalize().into()
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

// ---------------------------------------------------------------- acceptor
//
// Incoming link: the peer sends us publishes; we send it our routes.

async fn accept_loop(c: Arc<Cluster>, shared: Weak<Shared>, l: TcpListener) {
    loop {
        let Ok((sock, peer)) = l.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let _ = sock.set_nodelay(true);
        let c = c.clone();
        let shared = shared.clone();
        let Some(mut stop) = shared.upgrade().map(|s| s.shutdown.subscribe()) else { return };
        tokio::spawn(async move {
            tokio::select! {
                r = accept_link(c, shared, sock) => if let Err(e) = r {
                    debug!(%peer, "cluster link closed: {e}");
                },
                // Broker shutdown closes inbound links too.
                _ = stop.wait_for(|v| *v) => {}
            }
        });
    }
}

async fn accept_link(c: Arc<Cluster>, shared: Weak<Shared>, sock: TcpStream) -> io::Result<()> {
    #[cfg(feature = "tls")]
    if let Some(t) = c.tls.clone() {
        let s = tokio::time::timeout(Duration::from_secs(10), tokio_rustls::TlsAcceptor::from(t.server).accept(sock))
            .await
            .map_err(|_| bad("TLS handshake timeout"))??;
        return serve_inbound(c, shared, s).await;
    }
    serve_inbound(c, shared, sock).await
}

async fn serve_inbound<S: LinkIo>(c: Arc<Cluster>, shared: Weak<Shared>, mut s: S) -> io::Result<()> {
    let mut nonce = [0u8; 32];
    getrandom::getrandom(&mut nonce).map_err(|e| io::Error::other(e.to_string()))?;
    send(
        &mut s,
        &simple(frame::NONCE, |o| {
            o.put_u8(LINK_VERSION);
            o.put_slice(&nonce)
        }),
    )
    .await?;
    let mut buf = BytesMut::with_capacity(16 * 1024);
    let (kind, mut body) =
        tokio::time::timeout(Duration::from_secs(10), read_frame(&mut s, &mut buf, MAX_HANDSHAKE_FRAME)).await.map_err(|_| bad("handshake timeout"))??;
    if kind != frame::HELLO {
        return Err(bad("expected HELLO"));
    }
    let node = get_str(&mut body)?;
    let ok = body.remaining() == 32 && ct_eq(&body, &mac(&c.secret, &nonce, &node));
    if !ok || node == *c.node {
        let why = if ok { "duplicate node name" } else { "bad cluster secret" };
        warn!(peer_node = %node, "rejecting cluster link: {why}");
        send(&mut s, &simple(frame::REJECT, |o| put_str(o, why))).await?;
        return Err(bad(why));
    }
    let origin: Arc<str> = node.as_str().into();
    // Subscribe to route changes *before* taking the snapshot so nothing is
    // missed; duplicates are harmless (routes are a set on the other side).
    let mut events = c.events.subscribe();
    let snapshot = c.snapshot();
    let mut out = simple(frame::WELCOME, |o| put_str(o, &c.node));
    let at = begin(&mut out, frame::SNAPSHOT);
    for f in &snapshot {
        put_str(&mut out, f);
    }
    finish(&mut out, at);
    send(&mut s, &out).await?;
    info!(peer_node = %origin, routes = snapshot.len(), "cluster peer linked (inbound)");

    let mut ping = tokio::time::interval(PING_EVERY);
    let mut last_rx = Instant::now();
    let mut out = BytesMut::new();
    let mut batch: Vec<Arc<Message>> = Vec::new();
    loop {
        tokio::select! {
            r = read_frame(&mut s, &mut buf, MAX_FRAME) => {
                let (kind, body) = r?;
                last_rx = Instant::now();
                match kind {
                    frame::PUBLISH => {
                        batch.push(Arc::new(decode_publish(body, &origin)?));
                        // Route everything already buffered in one go.
                        while let Some((k, b)) = try_frame(&mut buf)? {
                            if k == frame::PUBLISH {
                                batch.push(Arc::new(decode_publish(b, &origin)?));
                            }
                        }
                        let Some(sh) = shared.upgrade() else { return Ok(()) };
                        for m in batch.drain(..) {
                            sh.route(&m);
                        }
                    }
                    frame::PING => {}
                    k => return Err(bad(&format!("unexpected frame {k}"))),
                }
            }
            ev = events.recv() => {
                match ev {
                    Ok(RouteEvent::Add(f)) => {
                        let at = begin(&mut out, frame::ROUTE_ADD);
                        put_str(&mut out, &f);
                        finish(&mut out, at);
                    }
                    Ok(RouteEvent::Del(f)) => {
                        let at = begin(&mut out, frame::ROUTE_DEL);
                        put_str(&mut out, &f);
                        finish(&mut out, at);
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let at = begin(&mut out, frame::SNAPSHOT);
                        for f in c.snapshot() {
                            put_str(&mut out, &f);
                        }
                        finish(&mut out, at);
                    }
                    Err(broadcast::error::RecvError::Closed) => return Ok(()),
                }
                send(&mut s, &out).await?;
                out.clear();
            }
            _ = ping.tick() => {
                if last_rx.elapsed() > IDLE_TIMEOUT {
                    return Err(bad("peer idle timeout"));
                }
                send(&mut s, &simple(frame::PING, |_| {})).await?;
            }
        }
    }
}

async fn send<S: AsyncWrite + Unpin>(s: &mut S, b: &[u8]) -> io::Result<()> {
    s.write_all(b).await?;
    s.flush().await
}

fn try_frame(buf: &mut BytesMut) -> io::Result<Option<(u8, Bytes)>> {
    if buf.len() < 5 {
        return Ok(None);
    }
    let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
    if len > MAX_FRAME || len == 0 {
        return Err(bad("frame too large"));
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    let mut f = buf.split_to(4 + len).freeze();
    f.advance(4);
    let kind = f.get_u8();
    Ok(Some((kind, f)))
}

// ------------------------------------------------------------------ dialer
//
// Outgoing link: we send publishes; the peer sends us its routes.

async fn dial_loop(c: Arc<Cluster>, peer: Arc<Peer>, mut rx: mpsc::Receiver<Arc<Message>>, every: Duration) {
    loop {
        match link_outbound(&c, &peer, &mut rx).await {
            Ok(()) => return,
            Err(e) => {
                if peer.connected.swap(false, Ordering::AcqRel) {
                    warn!(peer = %peer.addr, "cluster link down: {e}");
                } else {
                    debug!(peer = %peer.addr, "cluster link attempt failed: {e}");
                }
            }
        }
        tokio::time::sleep(every).await;
    }
}

async fn link_outbound(c: &Cluster, peer: &Peer, rx: &mut mpsc::Receiver<Arc<Message>>) -> io::Result<()> {
    let s = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(&peer.addr)).await.map_err(|_| bad("connect timeout"))??;
    s.set_nodelay(true)?;
    #[cfg(feature = "tls")]
    if let Some(t) = c.tls.clone() {
        let name = rustls::pki_types::ServerName::try_from(t.server_name.clone()).map_err(|_| bad("bad cluster tls server_name"))?;
        let s = tokio::time::timeout(Duration::from_secs(10), tokio_rustls::TlsConnector::from(t.client).connect(name, s))
            .await
            .map_err(|_| bad("TLS handshake timeout"))??;
        return link_session(c, peer, rx, s).await;
    }
    link_session(c, peer, rx, s).await
}

async fn link_session<S: LinkIo>(c: &Cluster, peer: &Peer, rx: &mut mpsc::Receiver<Arc<Message>>, mut s: S) -> io::Result<()> {
    let mut buf = BytesMut::with_capacity(16 * 1024);
    let hs = Duration::from_secs(10);
    let (kind, mut body) = tokio::time::timeout(hs, read_frame(&mut s, &mut buf, MAX_HANDSHAKE_FRAME)).await.map_err(|_| bad("handshake timeout"))??;
    if kind != frame::NONCE || body.remaining() != 33 || body.get_u8() != LINK_VERSION {
        return Err(bad("bad NONCE / link version"));
    }
    let m = mac(&c.secret, &body, &c.node);
    send(
        &mut s,
        &simple(frame::HELLO, |o| {
            put_str(o, &c.node);
            o.put_slice(&m)
        }),
    )
    .await?;
    let (kind, mut body) = tokio::time::timeout(hs, read_frame(&mut s, &mut buf, MAX_HANDSHAKE_FRAME)).await.map_err(|_| bad("handshake timeout"))??;
    match kind {
        frame::WELCOME => {}
        frame::REJECT => return Err(bad(&format!("rejected by peer: {}", get_str(&mut body).unwrap_or_default()))),
        _ => return Err(bad("expected WELCOME")),
    }
    let name = get_str(&mut body)?;
    *peer.node.write() = Some(name.as_str().into());
    peer.connected.store(true, Ordering::Release);
    info!(peer = %peer.addr, peer_node = %name, "cluster peer linked (outbound)");

    let mut out = BytesMut::with_capacity(16 * 1024);
    let mut ping = tokio::time::interval(PING_EVERY);
    let mut last_rx = Instant::now();
    loop {
        tokio::select! {
            m = rx.recv() => {
                let Some(m) = m else { return Ok(()) };
                encode_publish(&mut out, &m);
                let mut n = 1;
                while out.len() < 256 * 1024 {
                    match rx.try_recv() {
                        Ok(m) => {
                            encode_publish(&mut out, &m);
                            n += 1;
                        }
                        Err(_) => break,
                    }
                }
                send(&mut s, &out).await?;
                out.clear();
                peer.forwarded.fetch_add(n, Ordering::Relaxed);
            }
            r = read_frame(&mut s, &mut buf, MAX_FRAME) => {
                let (kind, mut body) = r?;
                last_rx = Instant::now();
                match kind {
                    frame::SNAPSHOT => {
                        let mut set = FilterSet::default();
                        while body.has_remaining() {
                            set.insert(&get_str(&mut body)?);
                        }
                        debug!(peer = %peer.addr, routes = set.len(), "route snapshot");
                        *peer.routes.write() = set;
                    }
                    frame::ROUTE_ADD => {
                        let f = get_str(&mut body)?;
                        peer.routes.write().insert(&f);
                    }
                    frame::ROUTE_DEL => {
                        let f = get_str(&mut body)?;
                        peer.routes.write().remove(&f);
                    }
                    frame::PING => {}
                    k => return Err(bad(&format!("unexpected frame {k}"))),
                }
            }
            _ = ping.tick() => {
                if last_rx.elapsed() > IDLE_TIMEOUT {
                    return Err(bad("peer idle timeout"));
                }
                send(&mut s, &simple(frame::PING, |_| {})).await?;
            }
        }
    }
}

// --------------------------------------------------------------- FilterSet

/// A set of topic filters answering "does any filter match this topic?".
#[derive(Default)]
pub(crate) struct FilterSet {
    root: FNode,
    all: HashSet<String>,
}

#[derive(Default)]
struct FNode {
    children: HashMap<Box<str>, FNode>,
    plus: Option<Box<FNode>>,
    hash: bool,
    end: bool,
}

impl FNode {
    fn is_empty(&self) -> bool {
        self.children.is_empty() && self.plus.is_none() && !self.hash && !self.end
    }
}

impl FilterSet {
    pub(crate) fn len(&self) -> usize {
        self.all.len()
    }

    pub(crate) fn insert(&mut self, f: &str) {
        // Bounded depth (recursive match/remove) even for trusted peers.
        if f.split('/').count() > 1024 || !self.all.insert(f.to_string()) {
            return;
        }
        let mut n = &mut self.root;
        for l in f.split('/') {
            match l {
                "#" => {
                    n.hash = true;
                    return;
                }
                "+" => n = n.plus.get_or_insert_with(Default::default),
                l => n = n.children.entry(l.into()).or_default(),
            }
        }
        n.end = true;
    }

    pub(crate) fn remove(&mut self, f: &str) {
        if !self.all.remove(f) {
            return;
        }
        fn walk(n: &mut FNode, levels: &[&str]) {
            match levels.split_first() {
                None => n.end = false,
                Some((&"#", _)) => n.hash = false,
                Some((&"+", rest)) => {
                    if let Some(p) = n.plus.as_mut() {
                        walk(p, rest);
                        if p.is_empty() {
                            n.plus = None;
                        }
                    }
                }
                Some((l, rest)) => {
                    if let Some(c) = n.children.get_mut(*l) {
                        walk(c, rest);
                        if c.is_empty() {
                            n.children.remove(*l);
                        }
                    }
                }
            }
        }
        let levels: Vec<&str> = f.split('/').collect();
        walk(&mut self.root, &levels);
    }

    pub(crate) fn matches(&self, topic: &str) -> bool {
        if self.all.is_empty() {
            return false;
        }
        fn go(n: &FNode, levels: &[&str], first: bool, sys: bool) -> bool {
            let wild_ok = !(first && sys);
            if wild_ok && n.hash {
                return true;
            }
            match levels.split_first() {
                None => n.end,
                Some((l, rest)) => {
                    if let Some(c) = n.children.get(*l) {
                        if go(c, rest, false, sys) {
                            return true;
                        }
                    }
                    if wild_ok {
                        if let Some(p) = &n.plus {
                            if go(p, rest, false, sys) {
                                return true;
                            }
                        }
                    }
                    false
                }
            }
        }
        // "a/#" matches "a": checked by visiting the node for "a" with no
        // levels left, where `hash` is consulted first.
        let levels: Vec<&str> = topic.split('/').collect();
        go(&self.root, &levels, true, topic.starts_with('$'))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_set() {
        let mut s = FilterSet::default();
        s.insert("a/+/c");
        s.insert("x/#");
        s.insert("#");
        assert!(s.matches("a/b/c"));
        assert!(s.matches("q"));
        assert!(!s.matches("$SYS/x"));
        s.remove("#");
        assert!(!s.matches("q"));
        assert!(s.matches("x"));
        assert!(s.matches("x/y/z"));
        assert!(!s.matches("a/b"));
        s.remove("x/#");
        s.remove("a/+/c");
        assert!(s.root.is_empty());
        assert_eq!(s.len(), 0);
    }

    #[test]
    fn mac_binds_node_and_nonce() {
        assert_ne!(mac("s", b"n1", "a"), mac("s", b"n2", "a"));
        assert_ne!(mac("s", b"n1", "a"), mac("s", b"n1", "b"));
        assert_ne!(mac("s", b"n1", "a"), mac("t", b"n1", "a"));
    }
}
