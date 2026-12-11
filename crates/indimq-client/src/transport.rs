//! Opens the byte stream for each URL scheme.

use std::time::Duration;

use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};

#[cfg(feature = "tls")]
use crate::options::TlsOptions;
use crate::{
    error::{Error, Result},
    options::{Endpoint, Options},
};

pub(crate) trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
pub(crate) type BoxIo = Box<dyn Io>;

pub(crate) async fn open(o: &Options) -> Result<BoxIo> {
    tokio::time::timeout(o.connect_timeout, open_inner(o)).await.map_err(|_| Error::Timeout)?
}

async fn tcp(host: &str, port: u16) -> Result<TcpStream> {
    let s = TcpStream::connect((host, port)).await?;
    s.set_nodelay(true)?;
    Ok(s)
}

#[allow(unused_variables)]
async fn open_inner(o: &Options) -> Result<BoxIo> {
    match &o.endpoint {
        Endpoint::Tcp { host, port } => Ok(Box::new(tcp(host, *port).await?)),
        #[cfg(feature = "tls")]
        Endpoint::Tls { host, port } => {
            let s = tcp(host, *port).await?;
            Ok(Box::new(tls::wrap(s, host, &o.tls).await?))
        }
        #[cfg(not(feature = "tls"))]
        Endpoint::Tls { .. } => Err(Error::Unsupported("mqtts:// (enable the `tls` feature)")),
        #[cfg(feature = "ws")]
        Endpoint::Ws { host, port, path, tls } => {
            let s = tcp(host, *port).await?;
            if *tls {
                #[cfg(feature = "tls")]
                {
                    let s = tls::wrap(s, host, &o.tls).await?;
                    return Ok(Box::new(ws::handshake(s, host, *port, path, o.max_packet_size).await?));
                }
                #[cfg(not(feature = "tls"))]
                return Err(Error::Unsupported("wss:// (enable the `tls` feature)"));
            }
            Ok(Box::new(ws::handshake(s, host, *port, path, o.max_packet_size).await?))
        }
        #[cfg(not(feature = "ws"))]
        Endpoint::Ws { .. } => Err(Error::Unsupported("ws:// and wss:// (enable the `ws` feature)")),
        #[cfg(feature = "quic")]
        Endpoint::Quic { host, port } => Ok(Box::new(quic::open(host, *port, &o.tls).await?)),
        #[cfg(not(feature = "quic"))]
        Endpoint::Quic { .. } => Err(Error::Unsupported("quic:// (enable the `quic` feature)")),
        #[cfg(unix)]
        Endpoint::Unix(path) => Ok(Box::new(tokio::net::UnixStream::connect(path).await?)),
        #[cfg(not(unix))]
        Endpoint::Unix(_) => Err(Error::Unsupported("unix:// on this platform")),
    }
}

/// Keep-alive pings must reach the server before it gives up on us.
pub(crate) fn ping_every(keep_alive: Duration) -> Duration {
    if keep_alive.is_zero() {
        Duration::from_secs(3600 * 24)
    } else {
        keep_alive.mul_f32(0.75).max(Duration::from_millis(500))
    }
}

#[cfg(feature = "tls")]
pub(crate) mod tls {
    use std::sync::Arc;

    use rustls::{
        crypto::CryptoProvider,
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName},
        ClientConfig, RootCertStore,
    };
    use tokio::net::TcpStream;
    use tokio_rustls::client::TlsStream;

    use super::*;
    use crate::options::KeyExchange;

    fn tls_err(e: impl std::fmt::Display) -> Error {
        Error::Tls(e.to_string())
    }

    pub(crate) fn provider(k: KeyExchange) -> Result<Arc<CryptoProvider>> {
        #[cfg(feature = "pq")]
        {
            use rustls::crypto::aws_lc_rs::{default_provider, kx_group as g};
            if k != KeyExchange::Classic {
                let mut p = default_provider();
                p.kx_groups = match k {
                    KeyExchange::PqOnly => vec![g::X25519MLKEM768, g::SECP256R1MLKEM768, g::MLKEM768],
                    _ => vec![g::X25519MLKEM768, g::X25519, g::SECP256R1, g::SECP384R1],
                };
                return Ok(Arc::new(p));
            }
        }
        #[cfg(not(feature = "pq"))]
        if k != KeyExchange::Classic {
            return Err(Error::Unsupported("post-quantum key exchange (enable the `pq` feature)"));
        }
        #[allow(deprecated)]
        Ok(Arc::new(rustls::crypto::ring::default_provider()))
    }

    static TLS13_ONLY: [&rustls::SupportedProtocolVersion; 1] = [&rustls::version::TLS13];

    /// Build the rustls config for these options. `quic` forces TLS 1.3 and ALPN "mqtt".
    pub(crate) fn config(o: &TlsOptions, quic: bool) -> Result<Arc<ClientConfig>> {
        let mut cfg = if let Some(c) = &o.config {
            (**c).clone()
        } else {
            let versions: &[&rustls::SupportedProtocolVersion] =
                if quic || o.key_exchange == KeyExchange::PqOnly { &TLS13_ONLY } else { rustls::DEFAULT_VERSIONS };
            let mut roots = RootCertStore::empty();
            match &o.ca_pem {
                Some(pem) => {
                    for c in CertificateDer::pem_slice_iter(pem) {
                        roots.add(c.map_err(tls_err)?).map_err(tls_err)?;
                    }
                    if roots.is_empty() {
                        return Err(Error::Tls("no certificates in the CA PEM".into()));
                    }
                }
                None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
            }
            let b =
                ClientConfig::builder_with_provider(provider(o.key_exchange)?).with_protocol_versions(versions).map_err(tls_err)?.with_root_certificates(roots);
            match &o.client_auth {
                Some((cert, key)) => {
                    let chain = CertificateDer::pem_slice_iter(cert).collect::<Result<Vec<_>, _>>().map_err(tls_err)?;
                    let key = PrivateKeyDer::from_pem_slice(key).map_err(tls_err)?;
                    b.with_client_auth_cert(chain, key).map_err(tls_err)?
                }
                None => b.with_no_client_auth(),
            }
        };
        if quic {
            cfg.alpn_protocols = vec![b"mqtt".to_vec()];
        }
        Ok(Arc::new(cfg))
    }

    pub(crate) fn server_name(host: &str, o: &TlsOptions) -> Result<ServerName<'static>> {
        let name = o.server_name.as_deref().unwrap_or(host);
        ServerName::try_from(name.to_string()).map_err(|_| Error::Tls(format!("invalid server name '{name}'")))
    }

    pub(crate) async fn wrap(s: TcpStream, host: &str, o: &TlsOptions) -> Result<TlsStream<TcpStream>> {
        let c = tokio_rustls::TlsConnector::from(config(o, false)?);
        c.connect(server_name(host, o)?, s).await.map_err(|e| Error::Tls(e.to_string()))
    }
}

#[cfg(feature = "ws")]
mod ws {
    use std::{
        io,
        pin::Pin,
        task::{ready, Context, Poll},
    };

    use bytes::{Buf, Bytes};
    use futures_util::{Sink, Stream};
    use tokio::io::ReadBuf;
    use tokio_tungstenite::{
        tungstenite::{client::IntoClientRequest, http::HeaderValue, protocol::WebSocketConfig, Message},
        WebSocketStream,
    };

    use super::*;

    /// A WebSocket carrying the MQTT byte stream in binary frames.
    pub(crate) struct WsIo<S> {
        inner: WebSocketStream<S>,
        rbuf: Bytes,
    }

    pub(crate) async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(s: S, host: &str, port: u16, path: &str, max_packet: usize) -> Result<WsIo<S>> {
        let host = if host.contains(':') { format!("[{host}]") } else { host.to_string() };
        let mut req = format!("ws://{host}:{port}{path}").into_client_request().map_err(|e| Error::InvalidUrl(e.to_string()))?;
        req.headers_mut().insert("Sec-WebSocket-Protocol", HeaderValue::from_static("mqtt"));
        let limit = max_packet.saturating_add(16 * 1024);
        let mut cfg = WebSocketConfig::default();
        cfg.max_message_size = Some(limit);
        cfg.max_frame_size = Some(limit);
        let (inner, _) = tokio_tungstenite::client_async_with_config(req, s, Some(cfg)).await.map_err(|e| Error::Io(io::Error::other(e)))?;
        Ok(WsIo { inner, rbuf: Bytes::new() })
    }

    impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for WsIo<S> {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            loop {
                if !self.rbuf.is_empty() {
                    let n = self.rbuf.len().min(buf.remaining());
                    buf.put_slice(&self.rbuf[..n]);
                    self.rbuf.advance(n);
                    return Poll::Ready(Ok(()));
                }
                match ready!(Pin::new(&mut self.inner).poll_next(cx)) {
                    Some(Ok(Message::Binary(b))) => self.rbuf = b,
                    Some(Ok(Message::Close(_))) | None => return Poll::Ready(Ok(())),
                    Some(Ok(_)) => continue,
                    Some(Err(e)) => return Poll::Ready(Err(io::Error::other(e))),
                }
            }
        }
    }

    impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for WsIo<S> {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            ready!(Pin::new(&mut self.inner).poll_ready(cx)).map_err(io::Error::other)?;
            Pin::new(&mut self.inner).start_send(Message::Binary(Bytes::copy_from_slice(buf))).map_err(io::Error::other)?;
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx).map_err(io::Error::other)
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_close(cx).map_err(io::Error::other)
        }
    }
}

#[cfg(feature = "quic")]
mod quic {
    use std::{
        io,
        net::SocketAddr,
        pin::Pin,
        sync::Arc,
        task::{Context, Poll},
    };

    use tokio::io::ReadBuf;

    use super::*;

    /// One bidirectional QUIC stream; keeps the endpoint and connection alive.
    pub(crate) struct QuicIo {
        _ep: quinn::Endpoint,
        conn: quinn::Connection,
        send: quinn::SendStream,
        recv: quinn::RecvStream,
    }

    impl Drop for QuicIo {
        fn drop(&mut self) {
            self.conn.close(0u32.into(), b"bye");
        }
    }

    pub(crate) async fn open(host: &str, port: u16, o: &TlsOptions) -> Result<QuicIo> {
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
        if addrs.is_empty() {
            return Err(Error::InvalidUrl(format!("{host}: no address")));
        }
        let tls = super::tls::config(o, true)?;
        let qc = quinn::crypto::rustls::QuicClientConfig::try_from((*tls).clone()).map_err(|e| Error::Tls(e.to_string()))?;
        let cc = quinn::ClientConfig::new(Arc::new(qc));
        let name = o.server_name.as_deref().unwrap_or(host).to_string();
        // UDP has no connection refusal to fall back on, so a name that
        // resolves to both ::1 and 127.0.0.1 (like localhost) would wait out
        // the handshake timeout on the wrong one: try every address at once
        // and keep the first that answers.
        let mut tries = tokio::task::JoinSet::new();
        for addr in addrs {
            let (cc, name) = (cc.clone(), name.clone());
            tries.spawn(async move { connect(addr, cc, &name).await });
        }
        let mut last = None;
        while let Some(r) = tries.join_next().await {
            match r {
                Ok(Ok((ep, conn))) => {
                    let (send, recv) = conn.open_bi().await.map_err(|e| Error::Io(io::Error::other(e)))?;
                    return Ok(QuicIo { _ep: ep, conn, send, recv });
                }
                Ok(Err(e)) => last = Some(e),
                Err(e) => last = Some(Error::Io(io::Error::other(e))),
            }
        }
        Err(last.unwrap_or_else(|| Error::InvalidUrl(format!("{host}: no address"))))
    }

    async fn connect(addr: SocketAddr, cc: quinn::ClientConfig, name: &str) -> Result<(quinn::Endpoint, quinn::Connection)> {
        let bind: SocketAddr = if addr.is_ipv6() { "[::]:0".parse().unwrap() } else { "0.0.0.0:0".parse().unwrap() };
        let mut ep = quinn::Endpoint::client(bind)?;
        ep.set_default_client_config(cc);
        let conn = ep.connect(addr, name).map_err(|e| Error::Tls(e.to_string()))?.await.map_err(|e| Error::Io(io::Error::other(e)))?;
        Ok((ep, conn))
    }

    impl AsyncRead for QuicIo {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.recv).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for QuicIo {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.send).poll_write(cx, buf).map_err(io::Error::from)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.send).poll_flush(cx)
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.send).poll_shutdown(cx)
        }
    }
}
