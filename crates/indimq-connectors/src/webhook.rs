//! HTTP webhook: POSTs each payload over a reused HTTP/1.1 connection, to
//! `http://` or `https://` URLs. HTTPS verifies the server against the
//! Mozilla root store plus an optional private CA (`ca_file`), and can
//! present a client certificate (`client_cert` / `client_key`).

use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use indimq_http::{Connector, Stream, Url};
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
};
use tracing::warn;

use crate::{ConnectorStats, Outgoing};

/// Settings for `type = "webhook"`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct WebhookConfig {
    /// `http(s)://host[:port]/path`.
    pub url: String,
    /// Extra CA (PEM) trusted for `https://`, e.g. a private PKI.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    /// Client certificate (PEM) for mutual TLS.
    #[serde(default)]
    pub client_cert: Option<PathBuf>,
    /// Private key (PEM) for `client_cert`.
    #[serde(default)]
    pub client_key: Option<PathBuf>,
    /// Extra HTTP headers, e.g. `{ Authorization = "Bearer ..." }`.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Request timeout in milliseconds.
    #[serde(default = "d_timeout")]
    pub timeout_ms: u64,
    /// `Content-Type` of the request body.
    #[serde(default = "d_ct")]
    pub content_type: String,
}

fn d_timeout() -> u64 {
    5000
}
fn d_ct() -> String {
    "application/json".into()
}

pub(crate) struct Target {
    url: Url,
    connector: Connector,
}

impl Target {
    pub(crate) fn new(cfg: &WebhookConfig) -> io::Result<Target> {
        let url = Url::parse(&cfg.url).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("webhook url: {e}")))?;
        let cert = match (&cfg.client_cert, &cfg.client_key) {
            (Some(c), Some(k)) => Some((c.as_path(), k.as_path())),
            (None, None) => None,
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "webhook: client_cert and client_key go together")),
        };
        if !url.https && (cfg.ca_file.is_some() || cert.is_some()) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "webhook: ca_file / client_cert need an https:// url"));
        }
        let tls = if url.https { Some(indimq_http::client_tls(cfg.ca_file.as_deref(), cert)?) } else { None };
        Ok(Target { url, connector: Connector::new(tls)? })
    }
}

pub(crate) async fn run(name: String, cfg: WebhookConfig, t: Target, mut rx: mpsc::Receiver<Outgoing>, stats: Arc<ConnectorStats>) {
    let timeout = Duration::from_millis(cfg.timeout_ms);
    let mut extra = String::new();
    for (k, v) in &cfg.headers {
        extra.push_str(&format!("{k}: {v}\r\n"));
    }
    let mut conn: Option<Box<dyn Stream>> = None;
    while let Some(m) = rx.recv().await {
        let mut ok = false;
        // One retry on a fresh connection (the kept-alive one may be stale).
        for _ in 0..2 {
            let r = tokio::time::timeout(timeout, post(&mut conn, &t, &cfg.content_type, &extra, &m)).await;
            match r {
                Ok(Ok(status)) if (200..300).contains(&status) => {
                    ok = true;
                    break;
                }
                Ok(Ok(status)) => {
                    warn!(connector = %name, status, "webhook returned non-2xx");
                    break;
                }
                Ok(Err(_)) | Err(_) => conn = None,
            }
        }
        if ok {
            stats.sent.fetch_add(1, Ordering::Relaxed);
        } else {
            stats.failed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn post(conn: &mut Option<Box<dyn Stream>>, t: &Target, ct: &str, extra: &str, m: &Outgoing) -> io::Result<u16> {
    if conn.is_none() {
        *conn = Some(t.connector.connect(&t.url).await?);
    }
    let s = conn.as_mut().unwrap();
    // Topics can come from rule templates fed by payload data: never let
    // CR/LF or other control characters reach the HTTP header block.
    let topic: String = m.topic.chars().map(|c| if c.is_control() { '_' } else { c }).collect();
    let head = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nX-MQTT-Topic: {}\r\nConnection: keep-alive\r\n{}\r\n",
        t.url.path,
        t.url.authority,
        ct,
        m.payload.len(),
        topic,
        extra
    );
    s.write_all(head.as_bytes()).await?;
    s.write_all(&m.payload).await?;
    s.flush().await?;

    // Read status line + headers.
    let mut buf = Vec::with_capacity(512);
    let header_end = loop {
        let mut chunk = [0u8; 512];
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > 64 * 1024 {
            return Err(io::ErrorKind::InvalidData.into());
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_ascii_lowercase();
    let status: u16 = head.split_whitespace().nth(1).and_then(|s| s.parse().ok()).ok_or(io::ErrorKind::InvalidData)?;
    let len = head.lines().find_map(|l| l.strip_prefix("content-length:")).and_then(|v| v.trim().parse::<usize>().ok());
    let close = head.contains("connection: close") || head.contains("transfer-encoding:");
    match len {
        Some(len) if !close => {
            let mut have = buf.len() - header_end;
            let mut sink = [0u8; 1024];
            while have < len {
                let n = s.read(&mut sink).await?;
                if n == 0 {
                    break;
                }
                have += n;
            }
        }
        _ => *conn = None,
    }
    Ok(status)
}
