//! MQTT over WebSocket: binary frames carry the MQTT byte stream.
//! The adapter exposes a WebSocket as `AsyncRead + AsyncWrite` so the
//! connection code is identical for every transport.

use std::{
    io,
    pin::Pin,
    task::{ready, Context, Poll},
};

use bytes::{Buf, Bytes};
use futures_util::{Sink, Stream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::{
    tungstenite::{
        handshake::server::{ErrorResponse, Request, Response},
        http::{HeaderValue, StatusCode},
        Message,
    },
    WebSocketStream,
};

/// A WebSocket carrying an MQTT byte stream, usable as `AsyncRead + AsyncWrite`.
pub struct WsStream<S> {
    inner: WebSocketStream<S>,
    rbuf: Bytes,
}

pub(crate) async fn accept_inner<S: AsyncRead + AsyncWrite + Unpin>(sock: S, path: &str, max_packet: usize) -> io::Result<WsStream<S>> {
    let want = path.to_string();
    let cb = move |req: &Request, mut resp: Response| -> Result<Response, ErrorResponse> {
        if !want.is_empty() && req.uri().path() != want {
            let mut e = ErrorResponse::new(Some("not found".into()));
            *e.status_mut() = StatusCode::NOT_FOUND;
            return Err(e);
        }
        // Echo the MQTT subprotocol (required by browsers / MQTT.js).
        let protos = req.headers().get("Sec-WebSocket-Protocol").and_then(|v| v.to_str().ok()).unwrap_or("");
        if let Some(p) = protos.split(',').map(str::trim).find(|p| p.eq_ignore_ascii_case("mqtt") || p.eq_ignore_ascii_case("mqttv3.1")) {
            resp.headers_mut().insert("Sec-WebSocket-Protocol", HeaderValue::from_str(p).unwrap());
        }
        Ok(resp)
    };
    // Cap WebSocket frames/messages near the MQTT packet limit (the library
    // defaults of 16/64 MiB would let an unauthenticated client force big
    // allocations).
    let limit = max_packet.saturating_add(16 * 1024);
    let mut cfg = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default();
    cfg.max_message_size = Some(limit);
    cfg.max_frame_size = Some(limit);
    let inner = tokio_tungstenite::accept_hdr_async_with_config(sock, cb, Some(cfg)).await.map_err(io::Error::other)?;
    Ok(WsStream { inner, rbuf: Bytes::new() })
}

/// Server-side handshake (used by `ws` / `wss` listeners).
pub(crate) async fn accept<S: AsyncRead + AsyncWrite + Unpin>(sock: S, path: &str, max_packet: usize) -> io::Result<WsStream<S>> {
    accept_inner(sock, path, max_packet).await
}

impl<S> WsStream<S> {
    /// Wrap an established WebSocket (e.g. from `tokio_tungstenite::client_async`).
    pub fn new(inner: WebSocketStream<S>) -> WsStream<S> {
        WsStream { inner, rbuf: Bytes::new() }
    }
}

pub use tokio_tungstenite;

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for WsStream<S> {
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
                Some(Ok(_)) => continue, // ping/pong handled by tungstenite; text ignored
                Some(Err(e)) => return Poll::Ready(Err(io::Error::other(e))),
            }
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for WsStream<S> {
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
