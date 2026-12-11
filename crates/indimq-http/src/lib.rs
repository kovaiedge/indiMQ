//! A deliberately small HTTP/1.1 server and client, with TLS, for IndiMQ's
//! plugins: the MCP server, the dashboard and webhooks. No web framework:
//! requests are size-limited and time-limited, and only what those plugins
//! need is implemented (fixed-length bodies, keep-alive, no chunked requests).
//!
//! * [`HttpServer`]: plain HTTP or HTTPS (rustls, ring), optional mutual TLS.
//! * [`post`] / [`request`] / [`Connector`]: `http://` and `https://` client.
//!   Server certificates are verified against the Mozilla root store
//!   (`webpki-roots`) plus any CA you add; client certificates are supported.

use std::{future::Future, io, net::SocketAddr, path::Path, sync::Arc, time::Duration};

pub use indimq::tls::rustls;
use rustls::{pki_types::ServerName, ClientConfig, RootCertStore, ServerConfig};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};
use tracing::debug;

pub const MAX_HEAD: usize = 16 * 1024;
pub const MAX_BODY: usize = 1024 * 1024;

/// Any byte stream: TCP or TLS over TCP.
pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

fn bad(m: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, m.into())
}

// ------------------------------------------------------------------ server

pub struct Request {
    pub method: String,
    /// Path including the query string.
    pub path: String,
    /// Lower-cased header names.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub peer: SocketAddr,
    /// Arrived over TLS.
    pub tls: bool,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    /// Path without the query string.
    pub fn route(&self) -> &str {
        self.path.split('?').next().unwrap_or("")
    }

    /// A query parameter, percent-decoded.
    pub fn query(&self, key: &str) -> Option<String> {
        let q = self.path.split_once('?')?.1;
        q.split('&').filter_map(|kv| kv.split_once('=')).find(|(k, _)| *k == key).map(|(_, v)| percent_decode(v))
    }

    /// A cookie value.
    pub fn cookie(&self, name: &str) -> Option<&str> {
        self.header("cookie")?.split(';').filter_map(|c| c.trim().split_once('=')).find(|(k, _)| *k == name).map(|(_, v)| v)
    }
}

/// Decode `%XX` and `+` (as space).
pub fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => match u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16) {
                Ok(v) => {
                    out.push(v);
                    i += 2;
                }
                Err(_) => out.push(b'%'),
            },
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Encode a path segment or query value.
pub fn percent_encode(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => o.push(b as char),
            _ => o.push_str(&format!("%{b:02X}")),
        }
    }
    o
}

pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn new(status: u16, content_type: Option<&str>, extra: &[(&str, &str)], body: impl Into<Vec<u8>>) -> Response {
        let mut headers: Vec<(String, String)> = extra.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        if let Some(c) = content_type {
            headers.push(("Content-Type".into(), c.into()));
        }
        Response { status, headers, body: body.into() }
    }

    pub fn json(status: u16, body: impl Into<Vec<u8>>) -> Response {
        Response::new(status, Some("application/json"), &[], body)
    }

    pub fn empty(status: u16) -> Response {
        Response::new(status, None, &[], Vec::new())
    }

    pub fn header(mut self, k: &str, v: &str) -> Response {
        self.headers.push((k.into(), v.into()));
        self
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        301 => "Moved Permanently",
        302 => "Found",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "",
    }
}

/// Read one request from a keep-alive connection; `Ok(None)` on clean EOF
/// or idle timeout.
pub async fn read_request<S: Stream>(s: &mut S, buf: &mut Vec<u8>, idle: Duration, peer: SocketAddr, tls: bool) -> io::Result<Option<Request>> {
    let head_end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > MAX_HEAD {
            return Err(bad("request head too large"));
        }
        let mut chunk = [0u8; 4096];
        let n = match tokio::time::timeout(idle, s.read(&mut chunk)).await {
            Ok(r) => r?,
            Err(_) => return Ok(None),
        };
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = std::str::from_utf8(&buf[..head_end]).map_err(|_| bad("head not UTF-8"))?.to_string();
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split(' ');
    let method = first.next().unwrap_or_default().to_string();
    let path = first.next().unwrap_or_default().to_string();
    if method.is_empty() || !path.starts_with('/') {
        return Err(bad("bad request line"));
    }
    let mut headers = Vec::new();
    for l in lines.filter(|l| !l.is_empty()) {
        let (k, v) = l.split_once(':').ok_or_else(|| bad("bad header"))?;
        headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
    }
    if headers.iter().any(|(k, _)| k == "transfer-encoding") {
        return Err(bad("chunked requests are not supported"));
    }
    let len: usize =
        headers.iter().find(|(k, _)| k == "content-length").map(|(_, v)| v.parse().map_err(|_| bad("bad content-length"))).transpose()?.unwrap_or(0);
    if len > MAX_BODY {
        return Err(bad("body too large"));
    }
    buf.drain(..head_end);
    while buf.len() < len {
        let mut chunk = vec![0u8; (len - buf.len()).min(64 * 1024)];
        let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut chunk)).await.map_err(|_| bad("body timeout"))??;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body: Vec<u8> = buf.drain(..len).collect();
    Ok(Some(Request { method, path, headers, body, peer, tls }))
}

/// Write a response. Security headers suitable for an admin UI are added.
pub async fn write_response<S: Stream>(s: &mut S, r: &Response, tls: bool) -> io::Result<()> {
    let mut head = format!("HTTP/1.1 {} {}\r\nContent-Length: {}\r\nX-Content-Type-Options: nosniff\r\n", r.status, reason(r.status), r.body.len());
    let has = |k: &str| r.headers.iter().any(|(h, _)| h.eq_ignore_ascii_case(k));
    if !has("cache-control") {
        head.push_str("Cache-Control: no-store\r\n");
    }
    if tls && !has("strict-transport-security") {
        head.push_str("Strict-Transport-Security: max-age=31536000\r\n");
    }
    for (k, v) in &r.headers {
        // Header values are ours, but never let CR/LF through.
        if k.contains(['\r', '\n']) || v.contains(['\r', '\n']) {
            continue;
        }
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    s.write_all(head.as_bytes()).await?;
    s.write_all(&r.body).await?;
    s.flush().await
}

/// TLS settings for an HTTPS server, from PEM files.
pub fn server_tls(cert: &Path, key: &Path, client_ca: Option<&Path>, require_client_cert: bool) -> io::Result<Arc<ServerConfig>> {
    let base = indimq::tls::server_config(cert, key, client_ca, require_client_cert)?;
    let mut c = (*base).clone();
    c.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(c))
}

/// An HTTP or HTTPS listener.
pub struct HttpServer {
    listener: TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    max_connections: usize,
}

impl HttpServer {
    /// Bind now (so port conflicts surface early). Call from a Tokio
    /// runtime, or use [`HttpServer::from_std`].
    pub async fn bind(addr: SocketAddr, tls: Option<Arc<ServerConfig>>) -> io::Result<HttpServer> {
        let l = TcpListener::bind(addr).await?;
        Ok(Self::new(l, tls))
    }

    /// Wrap a bound std listener (e.g. bound before the runtime started).
    pub fn from_std(l: std::net::TcpListener, tls: Option<Arc<ServerConfig>>) -> io::Result<HttpServer> {
        l.set_nonblocking(true)?;
        Ok(Self::new(TcpListener::from_std(l)?, tls))
    }

    fn new(listener: TcpListener, tls: Option<Arc<ServerConfig>>) -> HttpServer {
        HttpServer { listener, tls: tls.map(tokio_rustls::TlsAcceptor::from), max_connections: 256 }
    }

    pub fn with_max_connections(mut self, n: usize) -> HttpServer {
        self.max_connections = n.max(1);
        self
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }

    /// Serve requests until the task is dropped. `handler` gets each
    /// request and returns the response.
    pub async fn serve<H, F>(self, handler: H)
    where
        H: Fn(Request) -> F + Clone + Send + Sync + 'static,
        F: Future<Output = Response> + Send,
    {
        let limit = Arc::new(Semaphore::new(self.max_connections));
        loop {
            let (tcp, peer) = match self.listener.accept().await {
                Ok(x) => x,
                Err(e) => {
                    debug!("http accept: {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let Ok(permit) = limit.clone().try_acquire_owned() else {
                debug!(%peer, "http: too many connections");
                continue;
            };
            let _ = tcp.set_nodelay(true);
            let h = handler.clone();
            let tls = self.tls.clone();
            tokio::spawn(async move {
                let _permit = permit;
                match tls {
                    Some(acc) => match tokio::time::timeout(Duration::from_secs(10), acc.accept(tcp)).await {
                        Ok(Ok(s)) => conn_loop(s, peer, true, h).await,
                        Ok(Err(e)) => debug!(%peer, "https handshake failed: {e}"),
                        Err(_) => debug!(%peer, "https handshake timed out"),
                    },
                    None => conn_loop(tcp, peer, false, h).await,
                }
            });
        }
    }
}

async fn conn_loop<S, H, F>(mut s: S, peer: SocketAddr, tls: bool, handler: H)
where
    S: Stream,
    H: Fn(Request) -> F,
    F: Future<Output = Response>,
{
    let mut buf = Vec::new();
    loop {
        match read_request(&mut s, &mut buf, Duration::from_secs(60), peer, tls).await {
            Ok(Some(req)) => {
                let close = req.header("connection").is_some_and(|v| v.eq_ignore_ascii_case("close"));
                let mut resp = handler(req).await;
                if close {
                    resp.headers.push(("Connection".into(), "close".into()));
                }
                if write_response(&mut s, &resp, tls).await.is_err() || close {
                    let _ = s.shutdown().await;
                    return;
                }
            }
            Ok(None) => return,
            Err(e) => {
                debug!(%peer, "http request error: {e}");
                let _ = write_response(&mut s, &Response::new(400, None, &[("Connection", "close")], Vec::new()), tls).await;
                return;
            }
        }
    }
}

// ------------------------------------------------------------------ client

/// A parsed `http://` or `https://` URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Url {
    pub https: bool,
    /// Host without brackets (for SNI and certificate checks).
    pub host: String,
    pub port: u16,
    /// `Host` header value.
    pub authority: String,
    pub path: String,
}

impl Url {
    pub fn parse(url: &str) -> io::Result<Url> {
        let err = || io::Error::new(io::ErrorKind::InvalidInput, format!("expected http(s)://host[:port]/path, got '{url}'"));
        let (https, rest) = if let Some(r) = url.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = url.strip_prefix("http://") {
            (false, r)
        } else {
            return Err(err());
        };
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, "/"),
        };
        if authority.is_empty() || authority.contains('@') {
            return Err(err());
        }
        let default = if https { 443 } else { 80 };
        let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
            let (h, after) = v6.split_once(']').ok_or_else(err)?;
            let port = match after.strip_prefix(':') {
                Some(p) => p.parse().map_err(|_| err())?,
                None if after.is_empty() => default,
                None => return Err(err()),
            };
            (h.to_string(), port)
        } else {
            match authority.rsplit_once(':') {
                Some((h, p)) => (h.to_string(), p.parse().map_err(|_| err())?),
                None => (authority.to_string(), default),
            }
        };
        if host.is_empty() {
            return Err(err());
        }
        Ok(Url { https, host, port, authority: authority.to_string(), path: path.to_string() })
    }
}

/// TLS settings for the client: Mozilla roots plus an optional extra CA
/// (PEM) and an optional client certificate for mutual TLS.
pub fn client_tls(extra_ca: Option<&Path>, client_cert: Option<(&Path, &Path)>) -> io::Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(ca) = extra_ca {
        for c in indimq::tls::load_certs(ca)? {
            roots.add(c).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("{}: {e}", ca.display())))?;
        }
    }
    let b = ClientConfig::builder_with_provider(indimq::tls::outbound_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::other(e.to_string()))?
        .with_root_certificates(roots);
    let mut c = match client_cert {
        Some((cert, key)) => b
            .with_client_auth_cert(indimq::tls::load_certs(cert)?, indimq::tls::load_key(key)?)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("client certificate: {e}")))?,
        None => b.with_no_client_auth(),
    };
    c.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(c))
}

/// Opens connections to one URL's server, over TLS when it is `https://`.
#[derive(Clone)]
pub struct Connector {
    tls: Option<tokio_rustls::TlsConnector>,
}

impl Connector {
    /// `tls`: client TLS settings; `None` = Mozilla roots, no client cert.
    pub fn new(tls: Option<Arc<ClientConfig>>) -> io::Result<Connector> {
        let cfg = match tls {
            Some(c) => c,
            None => client_tls(None, None)?,
        };
        Ok(Connector { tls: Some(tokio_rustls::TlsConnector::from(cfg)) })
    }

    pub async fn connect(&self, url: &Url) -> io::Result<Box<dyn Stream>> {
        let tcp = TcpStream::connect((url.host.as_str(), url.port)).await?;
        tcp.set_nodelay(true)?;
        if !url.https {
            return Ok(Box::new(tcp));
        }
        let name =
            ServerName::try_from(url.host.clone()).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("bad TLS server name '{}'", url.host)))?;
        let s = self.tls.as_ref().expect("connector tls").connect(name, tcp).await?;
        Ok(Box::new(s))
    }
}

/// Send one request (with `Connection: close`) and return (status, body).
pub async fn request(connector: &Connector, method: &str, url: &str, headers: &[(&str, &str)], body: &[u8]) -> io::Result<(u16, Vec<u8>)> {
    let u = Url::parse(url)?;
    let mut s = connector.connect(&u).await?;
    let mut req = format!(
        "{method} {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n",
        u.path,
        u.authority,
        body.len()
    );
    for (k, v) in headers {
        if k.contains(['\r', '\n']) || v.contains(['\r', '\n']) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "header contains CR/LF"));
        }
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes()).await?;
    s.write_all(body).await?;
    s.flush().await?;
    let mut out = Vec::new();
    // Some TLS servers close without close_notify: keep what was read.
    match s.read_to_end(&mut out).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && !out.is_empty() => {}
        Err(e) => return Err(e),
    }
    let he = out.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(|| bad("no response head"))? + 4;
    let head = String::from_utf8_lossy(&out[..he]).to_string();
    let status = head.split_whitespace().nth(1).and_then(|s| s.parse().ok()).ok_or_else(|| bad("bad status"))?;
    Ok((status, out[he..].to_vec()))
}

/// POST JSON to an `http://` or `https://` URL (Mozilla roots).
pub async fn post(url: &str, headers: &[(&str, &str)], body: &[u8]) -> io::Result<(u16, Vec<u8>)> {
    request(&Connector::new(None)?, "POST", url, headers, body).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        let u = Url::parse("https://hooks.example.com/a/b?x=1").unwrap();
        assert_eq!((u.https, u.host.as_str(), u.port, u.path.as_str()), (true, "hooks.example.com", 443, "/a/b?x=1"));
        let u = Url::parse("http://10.0.0.5:8080").unwrap();
        assert_eq!((u.https, u.port, u.path.as_str(), u.authority.as_str()), (false, 8080, "/", "10.0.0.5:8080"));
        let u = Url::parse("https://[::1]:8443/h").unwrap();
        assert_eq!((u.host.as_str(), u.port), ("::1", 8443));
        for bad in ["ftp://x", "https://", "http://:80/", "https://user@host/", "http://h:x/", "https://[::1"] {
            assert!(Url::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn percent_coding() {
        assert_eq!(percent_decode("a%2Fb+c%"), "a/b c%");
        assert_eq!(percent_decode("%zz%4"), "%zz%4");
        assert_eq!(percent_encode("plant/line 1#"), "plant%2Fline%201%23");
        assert_eq!(percent_decode(&percent_encode("温度/x")), "温度/x");
    }
}
