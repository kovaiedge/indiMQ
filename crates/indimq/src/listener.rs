//! Listeners: any number of TCP, TLS, WebSocket, secure WebSocket, Unix
//! socket and QUIC endpoints, each with its own name and connection limit.
//! TCP-based listeners (and Unix sockets) can sit behind a load balancer
//! that sends the PROXY protocol.

use std::{
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

#[cfg(unix)]
use std::path::PathBuf;

use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::Shared;

#[derive(Clone)]
pub enum ListenerKind {
    Tcp,
    #[cfg(feature = "tls")]
    Tls(Arc<rustls::ServerConfig>),
    /// MQTT over WebSocket; `path` is matched exactly (e.g. `/mqtt`).
    #[cfg(feature = "ws")]
    Ws {
        path: String,
    },
    #[cfg(all(feature = "ws", feature = "tls"))]
    Wss {
        tls: Arc<rustls::ServerConfig>,
        path: String,
    },
    /// Unix domain socket (the listener's `bind` address is ignored). Fast
    /// local IPC for applications on the same host. `mode` sets the socket
    /// file's permissions (e.g. `0o660`).
    #[cfg(unix)]
    Unix {
        path: PathBuf,
        mode: Option<u32>,
    },
    /// MQTT over QUIC (UDP), one bidirectional stream per connection, ALPN
    /// `mqtt`. Reconnects faster than TCP on lossy or roaming links.
    #[cfg(feature = "quic")]
    Quic(Arc<rustls::ServerConfig>),
}

impl ListenerKind {
    pub fn scheme(&self) -> &'static str {
        match self {
            ListenerKind::Tcp => "mqtt",
            #[cfg(feature = "tls")]
            ListenerKind::Tls(_) => "mqtts",
            #[cfg(feature = "ws")]
            ListenerKind::Ws { .. } => "ws",
            #[cfg(all(feature = "ws", feature = "tls"))]
            ListenerKind::Wss { .. } => "wss",
            #[cfg(unix)]
            ListenerKind::Unix { .. } => "unix",
            #[cfg(feature = "quic")]
            ListenerKind::Quic(_) => "quic",
        }
    }
}

/// TCP socket options for a listener. They apply to `tcp`, `tls`, `ws` and
/// `wss` listeners; Unix sockets and QUIC ignore them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpOptions {
    /// TCP_NODELAY (no Nagle delay). `None`: the broker's `tcp_nodelay` (on by default).
    pub nodelay: Option<bool>,
    /// TCP keepalive: idle time before the first probe. `None` turns keepalive off.
    /// Catches dead peers that MQTT keep-alive misses (keep-alive 0, half-open NAT).
    pub keepalive: Option<Duration>,
    /// Time between keepalive probes (Linux, Android, macOS, iOS, FreeBSD, Windows).
    pub keepalive_interval: Option<Duration>,
    /// Unanswered probes before the connection is dropped (Linux, Android, macOS, iOS, FreeBSD).
    pub keepalive_probes: Option<u32>,
    /// SO_SNDBUF in bytes; `None` keeps the OS default (auto-tuned on Linux).
    pub send_buffer: Option<usize>,
    /// SO_RCVBUF in bytes; `None` keeps the OS default (auto-tuned on Linux).
    pub recv_buffer: Option<usize>,
    /// Length of the queue of connections not yet accepted.
    pub backlog: u32,
    /// SO_REUSEPORT (Unix): several processes may listen on the same port.
    pub reuse_port: bool,
    /// SO_LINGER: how long a close waits to send unsent data. `Some(0)` resets
    /// the connection at once (no TIME_WAIT). `None`: OS default.
    pub linger: Option<Duration>,
    /// TCP_USER_TIMEOUT (Linux): drop the connection when sent data stays
    /// unacknowledged this long.
    pub user_timeout: Option<Duration>,
}

impl Default for TcpOptions {
    fn default() -> Self {
        TcpOptions {
            nodelay: None,
            keepalive: Some(Duration::from_secs(60)),
            keepalive_interval: Some(Duration::from_secs(15)),
            keepalive_probes: Some(4),
            send_buffer: None,
            recv_buffer: None,
            backlog: 1024,
            reuse_port: false,
            linger: None,
            user_timeout: None,
        }
    }
}

impl TcpOptions {
    /// Check the values (called when the listener is bound).
    pub fn validate(&self) -> Result<(), String> {
        if self.backlog == 0 {
            return Err("tcp.backlog must be at least 1".into());
        }
        if self.keepalive.is_some_and(|d| d.is_zero()) || self.keepalive_interval.is_some_and(|d| d.is_zero()) {
            return Err("tcp keepalive times must be at least 1 second".into());
        }
        if self.keepalive_probes == Some(0) {
            return Err("tcp.keepalive_probes must be at least 1".into());
        }
        if self.send_buffer == Some(0) || self.recv_buffer == Some(0) {
            return Err("tcp buffer sizes must be greater than 0".into());
        }
        if self.user_timeout.is_some_and(|d| d.is_zero()) {
            return Err("tcp.user_timeout must be at least 1 ms".into());
        }
        #[cfg(not(unix))]
        if self.reuse_port {
            return Err("tcp.reuse_port needs a Unix system".into());
        }
        Ok(())
    }
}

/// A bound, listening TCP socket with the listener-level options.
fn tcp_listen(addr: SocketAddr, o: &TcpOptions) -> io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    o.validate().map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let s = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    // As std and tokio do: restart without waiting out TIME_WAIT.
    #[cfg(unix)]
    s.set_reuse_address(true)?;
    #[cfg(unix)]
    if o.reuse_port {
        s.set_reuse_port(true)?;
    }
    // Set before listen() so accepted sockets inherit them (and the TCP window scale fits).
    if let Some(n) = o.send_buffer {
        s.set_send_buffer_size(n)?;
    }
    if let Some(n) = o.recv_buffer {
        s.set_recv_buffer_size(n)?;
    }
    s.bind(&addr.into())?;
    s.listen(o.backlog.min(i32::MAX as u32) as i32)?;
    s.set_nonblocking(true)?;
    TcpListener::from_std(s.into())
}

/// Per-connection options, on each accepted socket.
fn tune(sock: &TcpStream, o: &TcpOptions, default_nodelay: bool) {
    let s = socket2::SockRef::from(sock);
    let mut res = Vec::new();
    if o.nodelay.unwrap_or(default_nodelay) {
        res.push(("nodelay", sock.set_nodelay(true)));
    }
    if let Some(idle) = o.keepalive {
        #[allow(unused_mut)]
        let mut k = socket2::TcpKeepalive::new().with_time(idle);
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos", target_os = "ios", target_os = "freebsd", windows))]
        if let Some(i) = o.keepalive_interval {
            k = k.with_interval(i);
        }
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos", target_os = "ios", target_os = "freebsd"))]
        if let Some(n) = o.keepalive_probes {
            k = k.with_retries(n);
        }
        res.push(("keepalive", s.set_tcp_keepalive(&k)));
    }
    if let Some(l) = o.linger {
        res.push(("linger", s.set_linger(Some(l))));
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if let Some(t) = o.user_timeout {
        res.push(("user_timeout", s.set_tcp_user_timeout(Some(t))));
    }
    for (opt, r) in res {
        if let Err(e) = r {
            debug!("tcp option {opt}: {e}");
        }
    }
}

#[derive(Clone)]
pub struct ListenerConfig {
    /// Shown to hooks as `ClientInfo::listener` (e.g. for per-listener ACLs).
    pub name: String,
    pub bind: SocketAddr,
    pub kind: ListenerKind,
    /// Per-listener connection cap (the global `max_connections` still applies).
    pub max_connections: Option<usize>,
    /// Expect a PROXY protocol v1/v2 header on every connection and use the
    /// client address it carries (not for QUIC). Only enable behind a proxy:
    /// otherwise clients can claim any address.
    pub proxy_protocol: bool,
    /// TCP socket options (`tcp`, `tls`, `ws`, `wss`).
    pub tcp: TcpOptions,
}

impl ListenerConfig {
    fn new(name: &str, bind: SocketAddr, kind: ListenerKind) -> ListenerConfig {
        ListenerConfig { name: name.into(), bind, kind, max_connections: None, proxy_protocol: false, tcp: TcpOptions::default() }
    }
    pub fn tcp(name: &str, bind: SocketAddr) -> ListenerConfig {
        Self::new(name, bind, ListenerKind::Tcp)
    }
    #[cfg(feature = "tls")]
    pub fn tls(name: &str, bind: SocketAddr, cfg: Arc<rustls::ServerConfig>) -> ListenerConfig {
        Self::new(name, bind, ListenerKind::Tls(cfg))
    }
    #[cfg(feature = "ws")]
    pub fn ws(name: &str, bind: SocketAddr, path: &str) -> ListenerConfig {
        Self::new(name, bind, ListenerKind::Ws { path: path.into() })
    }
    #[cfg(all(feature = "ws", feature = "tls"))]
    pub fn wss(name: &str, bind: SocketAddr, path: &str, cfg: Arc<rustls::ServerConfig>) -> ListenerConfig {
        Self::new(name, bind, ListenerKind::Wss { tls: cfg, path: path.into() })
    }
    #[cfg(unix)]
    pub fn unix(name: &str, path: impl Into<PathBuf>) -> ListenerConfig {
        Self::new(name, SocketAddr::from(([0, 0, 0, 0], 0)), ListenerKind::Unix { path: path.into(), mode: None })
    }
    #[cfg(feature = "quic")]
    pub fn quic(name: &str, bind: SocketAddr, cfg: Arc<rustls::ServerConfig>) -> ListenerConfig {
        Self::new(name, bind, ListenerKind::Quic(cfg))
    }
    pub fn with_proxy_protocol(mut self) -> ListenerConfig {
        self.proxy_protocol = true;
        self
    }
    pub fn with_max_connections(mut self, n: usize) -> ListenerConfig {
        self.max_connections = Some(n);
        self
    }
    pub fn with_tcp(mut self, tcp: TcpOptions) -> ListenerConfig {
        self.tcp = tcp;
        self
    }
}

enum Socket {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
    #[cfg(feature = "quic")]
    Quic(quinn::Endpoint),
}

pub(crate) struct Bound {
    sock: Socket,
    pub local_addr: SocketAddr,
    pub cfg: ListenerConfig,
}

impl Bound {
    pub(crate) fn info(&self) -> Arc<ListenerInfo> {
        let addr = match &self.cfg.kind {
            #[cfg(unix)]
            ListenerKind::Unix { path, .. } => path.display().to_string(),
            _ => self.local_addr.to_string(),
        };
        Arc::new(ListenerInfo {
            name: self.cfg.name.as_str().into(),
            active: AtomicUsize::new(0),
            max: self.cfg.max_connections,
            scheme: self.cfg.kind.scheme(),
            addr,
            proxy_protocol: self.cfg.proxy_protocol,
        })
    }
}

pub(crate) struct ListenerInfo {
    pub name: Arc<str>,
    pub active: AtomicUsize,
    pub max: Option<usize>,
    pub scheme: &'static str,
    pub addr: String,
    pub proxy_protocol: bool,
}

/// A listener as reported by [`crate::BrokerHandle::listeners`].
#[derive(Debug, Clone)]
pub struct ListenerSummary {
    pub name: String,
    /// mqtt, mqtts, ws, wss, unix or quic.
    pub scheme: String,
    /// Bound address (socket path for Unix listeners).
    pub address: String,
    /// Open connections, including ones still in CONNECT.
    pub connections: usize,
    pub max_connections: Option<usize>,
    pub proxy_protocol: bool,
}

impl ListenerInfo {
    pub(crate) fn summary(&self) -> ListenerSummary {
        ListenerSummary {
            name: self.name.to_string(),
            scheme: self.scheme.into(),
            address: self.addr.clone(),
            connections: self.active.load(Ordering::Relaxed),
            max_connections: self.max,
            proxy_protocol: self.proxy_protocol,
        }
    }
}

/// Address reported for Unix-socket clients (they have no IP address).
#[cfg(unix)]
const UNIX_PEER: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0);

pub(crate) async fn bind(cfg: &ListenerConfig) -> io::Result<Bound> {
    let ctx = |e: io::Error| io::Error::new(e.kind(), format!("listener '{}' on {}: {e}", cfg.name, cfg.bind));
    let (sock, local_addr) = match &cfg.kind {
        #[cfg(unix)]
        ListenerKind::Unix { path, mode } => {
            let ctx = |e: io::Error| io::Error::new(e.kind(), format!("listener '{}' on {}: {e}", cfg.name, path.display()));
            // Replace a stale socket file left by a previous run.
            {
                use std::os::unix::fs::FileTypeExt;
                if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_socket()) {
                    std::fs::remove_file(path).map_err(ctx)?;
                }
            }
            let l = tokio::net::UnixListener::bind(path).map_err(ctx)?;
            if let Some(m) = mode {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(*m)).map_err(ctx)?;
            }
            info!(name = %cfg.name, path = %path.display(), scheme = "unix", "listening");
            (Socket::Unix(l), SocketAddr::from(([0, 0, 0, 0], 0)))
        }
        #[cfg(feature = "quic")]
        ListenerKind::Quic(tls) => {
            let ep = quic_endpoint(cfg.bind, tls).map_err(ctx)?;
            let addr = ep.local_addr().map_err(ctx)?;
            info!(name = %cfg.name, %addr, scheme = "quic", "listening");
            (Socket::Quic(ep), addr)
        }
        _ => {
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            if cfg.tcp.user_timeout.is_some() {
                warn!(name = %cfg.name, "tcp.user_timeout is Linux-only; ignored");
            }
            let l = tcp_listen(cfg.bind, &cfg.tcp).map_err(ctx)?;
            let addr = l.local_addr()?;
            info!(name = %cfg.name, %addr, scheme = cfg.kind.scheme(), proxy_protocol = cfg.proxy_protocol, "listening");
            (Socket::Tcp(l), addr)
        }
    };
    Ok(Bound { sock, local_addr, cfg: cfg.clone() })
}

#[cfg(feature = "quic")]
fn quic_endpoint(bind: SocketAddr, tls: &Arc<rustls::ServerConfig>) -> io::Result<quinn::Endpoint> {
    let mut tls = (**tls).clone();
    tls.alpn_protocols = vec![b"mqtt".to_vec()];
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(|e| io::Error::other(format!("QUIC needs TLS 1.3: {e}")))?;
    let mut sc = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    let mut t = quinn::TransportConfig::default();
    // MQTT keep-alive governs liveness; QUIC only needs to outlast it.
    t.max_idle_timeout(Some(quinn::IdleTimeout::try_from(Duration::from_secs(600)).expect("idle timeout")));
    t.max_concurrent_bidi_streams(1u32.into());
    t.max_concurrent_uni_streams(0u32.into());
    sc.transport_config(Arc::new(t));
    quinn::Endpoint::server(sc, bind)
}

/// Decrements the listener's connection count when the connection ends.
pub(crate) struct Slot(Arc<ListenerInfo>, Arc<Shared>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
        self.1.stats.sockets.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Connection limits; a slot to hold for the connection's lifetime.
fn admit(shared: &Arc<Shared>, info: &Arc<ListenerInfo>, peer: &dyn std::fmt::Display) -> Option<Slot> {
    // Count sockets, not just completed CONNECTs, so half-open connections
    // can't exceed the limit (slowloris).
    if shared.stats.sockets.load(Ordering::Relaxed) as usize >= shared.cfg.load().max_connections {
        warn!(%peer, "max_connections reached, refusing");
        return None;
    }
    if info.max.is_some_and(|m| info.active.load(Ordering::Relaxed) >= m) {
        warn!(%peer, listener = %info.name, "listener max_connections reached, refusing");
        return None;
    }
    info.active.fetch_add(1, Ordering::Relaxed);
    shared.stats.sockets.fetch_add(1, Ordering::Relaxed);
    Some(Slot(info.clone(), shared.clone()))
}

async fn accept_err(name: &str, e: io::Error) {
    warn!("accept error on '{name}': {e}");
    tokio::time::sleep(Duration::from_millis(50)).await;
}

/// Read the PROXY header if the listener expects one. `None` = drop.
async fn real_peer<S: tokio::io::AsyncRead + Unpin>(shared: &Shared, sock: &mut S, peer: SocketAddr) -> Option<SocketAddr> {
    match tokio::time::timeout(shared.cfg.load().connect_timeout, crate::proxy::read_header(sock)).await {
        Ok(Ok(Some(a))) => Some(a),
        Ok(Ok(None)) => Some(peer),
        Ok(Err(e)) => {
            debug!(%peer, "{e}");
            None
        }
        Err(_) => {
            debug!(%peer, "PROXY header timed out");
            None
        }
    }
}

pub(crate) async fn accept_loop(shared: Arc<Shared>, b: Bound, info: Arc<ListenerInfo>) {
    let proxy = b.cfg.proxy_protocol;
    match b.sock {
        Socket::Tcp(l) => loop {
            let (mut sock, peer) = match l.accept().await {
                Ok(x) => x,
                Err(e) => {
                    accept_err(&info.name, e).await;
                    continue;
                }
            };
            // Behind a proxy the socket peer is the proxy: check bans later.
            if !proxy && shared.protect.ip_banned(peer.ip()) {
                shared.stats.refused_banned.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let Some(slot) = admit(&shared, &info, &peer) else { continue };
            tune(&sock, &b.cfg.tcp, shared.cfg.load().tcp_nodelay);
            let shared = shared.clone();
            let kind = b.cfg.kind.clone();
            let name = info.name.clone();
            tokio::spawn(async move {
                let _slot = slot;
                let peer = if proxy {
                    match real_peer(&shared, &mut sock, peer).await {
                        Some(p) => p,
                        None => return,
                    }
                } else {
                    peer
                };
                serve(shared, kind, sock, peer, name).await;
            });
        },
        #[cfg(unix)]
        Socket::Unix(l) => loop {
            let mut sock = match l.accept().await {
                Ok((s, _)) => s,
                Err(e) => {
                    accept_err(&info.name, e).await;
                    continue;
                }
            };
            let Some(slot) = admit(&shared, &info, &"unix") else { continue };
            let shared = shared.clone();
            let name = info.name.clone();
            tokio::spawn(async move {
                let _slot = slot;
                let peer = if proxy {
                    match real_peer(&shared, &mut sock, UNIX_PEER).await {
                        Some(p) => p,
                        None => return,
                    }
                } else {
                    UNIX_PEER
                };
                crate::conn::run(shared, sock, peer, name).await;
            });
        },
        #[cfg(feature = "quic")]
        Socket::Quic(ep) => {
            while let Some(incoming) = ep.accept().await {
                let peer = incoming.remote_address();
                if shared.protect.ip_banned(peer.ip()) {
                    shared.stats.refused_banned.fetch_add(1, Ordering::Relaxed);
                    incoming.refuse();
                    continue;
                }
                let Some(slot) = admit(&shared, &info, &peer) else {
                    incoming.refuse();
                    continue;
                };
                let shared = shared.clone();
                let name = info.name.clone();
                tokio::spawn(Box::pin(async move {
                    let _slot = slot;
                    serve_quic(shared, incoming, peer, name).await;
                }));
            }
        }
    }
}

pub(crate) async fn serve(shared: Arc<Shared>, kind: ListenerKind, sock: TcpStream, peer: SocketAddr, name: Arc<str>) {
    // TLS and WebSocket state is large; box those paths so plain TCP
    // connections (the common case) keep a small task allocation.
    match kind {
        ListenerKind::Tcp => crate::conn::run(shared, sock, peer, name).await,
        #[cfg(feature = "tls")]
        ListenerKind::Tls(cfg) => Box::pin(serve_tls(shared, cfg, sock, peer, name)).await,
        #[cfg(feature = "ws")]
        ListenerKind::Ws { path } => Box::pin(serve_ws(shared, path, sock, peer, name)).await,
        #[cfg(all(feature = "ws", feature = "tls"))]
        ListenerKind::Wss { tls, path } => Box::pin(serve_wss(shared, tls, path, sock, peer, name)).await,
        #[cfg(unix)]
        ListenerKind::Unix { .. } => {}
        #[cfg(feature = "quic")]
        ListenerKind::Quic(_) => {}
    }
}

#[cfg(feature = "quic")]
async fn serve_quic(shared: Arc<Shared>, incoming: quinn::Incoming, peer: SocketAddr, name: Arc<str>) {
    let t = shared.cfg.load().connect_timeout;
    let conn = match tokio::time::timeout(t, async { incoming.accept()?.await }).await {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => return debug!(%peer, "QUIC handshake failed: {e}"),
        Err(_) => return debug!(%peer, "QUIC handshake timed out"),
    };
    let (send, recv) = match tokio::time::timeout(t, conn.accept_bi()).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return debug!(%peer, "QUIC stream not opened: {e}"),
        Err(_) => return debug!(%peer, "QUIC stream timed out"),
    };
    crate::conn::run(shared, tokio::io::join(recv, send), peer, name).await;
    conn.close(0u32.into(), b"");
}

#[cfg(feature = "tls")]
async fn serve_tls(shared: Arc<Shared>, cfg: Arc<rustls::ServerConfig>, sock: TcpStream, peer: SocketAddr, name: Arc<str>) {
    let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
    match tokio::time::timeout(shared.cfg.load().connect_timeout, acceptor.accept(sock)).await {
        Ok(Ok(s)) => crate::conn::run(shared, s, peer, name).await,
        Ok(Err(e)) => debug!(%peer, "TLS handshake failed: {e}"),
        Err(_) => debug!(%peer, "TLS handshake timed out"),
    }
}

#[cfg(feature = "ws")]
async fn serve_ws(shared: Arc<Shared>, path: String, sock: TcpStream, peer: SocketAddr, name: Arc<str>) {
    match tokio::time::timeout(shared.cfg.load().connect_timeout, crate::ws::accept(sock, &path, shared.cfg.load().max_packet_size)).await {
        Ok(Ok(s)) => crate::conn::run(shared, s, peer, name).await,
        Ok(Err(e)) => debug!(%peer, "WebSocket handshake failed: {e}"),
        Err(_) => debug!(%peer, "WebSocket handshake timed out"),
    }
}

#[cfg(all(feature = "ws", feature = "tls"))]
async fn serve_wss(shared: Arc<Shared>, tls: Arc<rustls::ServerConfig>, path: String, sock: TcpStream, peer: SocketAddr, name: Arc<str>) {
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let r = tokio::time::timeout(shared.cfg.load().connect_timeout, async {
        let s = acceptor.accept(sock).await?;
        crate::ws::accept(s, &path, shared.cfg.load().max_packet_size).await
    })
    .await;
    match r {
        Ok(Ok(s)) => crate::conn::run(shared, s, peer, name).await,
        Ok(Err(e)) => debug!(%peer, "WSS handshake failed: {e}"),
        Err(_) => debug!(%peer, "WSS handshake timed out"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn listener_and_socket_options() {
        let o = TcpOptions {
            nodelay: Some(true),
            keepalive: Some(Duration::from_secs(30)),
            keepalive_interval: Some(Duration::from_secs(7)),
            keepalive_probes: Some(3),
            recv_buffer: Some(256 * 1024),
            backlog: 16,
            reuse_port: cfg!(unix),
            linger: Some(Duration::ZERO),
            user_timeout: Some(Duration::from_millis(20_000)),
            ..TcpOptions::default()
        };
        let l = tcp_listen("127.0.0.1:0".parse().unwrap(), &o).unwrap();
        let addr = l.local_addr().unwrap();
        #[cfg(unix)]
        assert!(socket2::SockRef::from(&l).reuse_port().unwrap());
        let (_c, (srv, _)) = tokio::join!(TcpStream::connect(addr), async { l.accept().await.unwrap() });
        tune(&srv, &o, false);
        let s = socket2::SockRef::from(&srv);
        assert!(srv.nodelay().unwrap());
        assert!(s.keepalive().unwrap());
        assert_eq!(s.linger().unwrap(), Some(Duration::ZERO));
        // Linux doubles SO_RCVBUF for bookkeeping; accepted sockets inherit it.
        assert!(s.recv_buffer_size().unwrap() >= 256 * 1024);
        #[cfg(target_os = "linux")]
        {
            assert_eq!(s.tcp_keepalive_time().unwrap(), Duration::from_secs(30));
            assert_eq!(s.tcp_keepalive_interval().unwrap(), Duration::from_secs(7));
            assert_eq!(s.tcp_keepalive_retries().unwrap(), 3);
            assert_eq!(s.tcp_user_timeout().unwrap(), Some(Duration::from_millis(20_000)));
        }
        // Keepalive off and the broker default for nodelay.
        let off = TcpOptions { keepalive: None, ..TcpOptions::default() };
        let l = tcp_listen("127.0.0.1:0".parse().unwrap(), &off).unwrap();
        let addr = l.local_addr().unwrap();
        let (_c, (srv, _)) = tokio::join!(TcpStream::connect(addr), async { l.accept().await.unwrap() });
        tune(&srv, &off, false);
        assert!(!srv.nodelay().unwrap());
        assert!(!socket2::SockRef::from(&srv).keepalive().unwrap());
        // Two listeners on one port need reuse_port on both.
        #[cfg(unix)]
        {
            let rp = TcpOptions { reuse_port: true, ..TcpOptions::default() };
            let a = tcp_listen("127.0.0.1:0".parse().unwrap(), &rp).unwrap();
            let port = a.local_addr().unwrap();
            assert!(tcp_listen(port, &rp).is_ok());
            assert!(tcp_listen(port, &TcpOptions::default()).is_err());
        }
        assert!(tcp_listen("127.0.0.1:0".parse().unwrap(), &TcpOptions { backlog: 0, ..TcpOptions::default() }).is_err());
    }
}
