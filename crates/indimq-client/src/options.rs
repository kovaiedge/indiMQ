use std::{fmt, sync::Arc, time::Duration};

use bytes::Bytes;
use indimq_codec::{LastWill, Properties, QoS, V311, V5};

use crate::error::{Error, Result};

/// Where to connect, parsed from a URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Endpoint {
    Tcp { host: String, port: u16 },
    Tls { host: String, port: u16 },
    Ws { host: String, port: u16, path: String, tls: bool },
    Quic { host: String, port: u16 },
    Unix(String),
}

impl Endpoint {
    /// `mqtt://host:1883`, `mqtts://host:8883`, `ws://host:8083/mqtt`,
    /// `wss://host:8084/mqtt`, `quic://host:14567`, `unix:///run/indimq.sock`,
    /// or a bare `host:port` (plain TCP).
    pub(crate) fn parse(url: &str) -> Result<Endpoint> {
        let bad = || Error::InvalidUrl(url.to_string());
        let (scheme, rest) = match url.split_once("://") {
            Some((s, r)) => (s.to_ascii_lowercase(), r),
            None => ("mqtt".to_string(), url),
        };
        if scheme == "unix" {
            return if rest.is_empty() { Err(bad()) } else { Ok(Endpoint::Unix(rest.to_string())) };
        }
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, ""),
        };
        let authority = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
            let (h, after) = v6.split_once(']').ok_or_else(bad)?;
            (h.to_string(), after.strip_prefix(':').map(|p| p.parse::<u16>().map_err(|_| bad())).transpose()?)
        } else {
            match authority.rsplit_once(':') {
                Some((h, p)) => (h.to_string(), Some(p.parse::<u16>().map_err(|_| bad())?)),
                None => (authority.to_string(), None),
            }
        };
        if host.is_empty() {
            return Err(bad());
        }
        let ws_path = |p: &str| if p.is_empty() { "/mqtt".to_string() } else { p.to_string() };
        Ok(match scheme.as_str() {
            "mqtt" | "tcp" => Endpoint::Tcp { host, port: port.unwrap_or(1883) },
            "mqtts" | "ssl" | "tls" => Endpoint::Tls { host, port: port.unwrap_or(8883) },
            "ws" => Endpoint::Ws { host, port: port.unwrap_or(8083), path: ws_path(path), tls: false },
            "wss" => Endpoint::Ws { host, port: port.unwrap_or(8084), path: ws_path(path), tls: true },
            "quic" => Endpoint::Quic { host, port: port.unwrap_or(14567) },
            _ => return Err(Error::InvalidUrl(format!("{url} (unknown scheme '{scheme}')"))),
        })
    }
}

/// The last-will message the server publishes if this client vanishes.
#[derive(Debug, Clone)]
pub struct Will {
    pub(crate) topic: String,
    pub(crate) payload: Bytes,
    pub(crate) qos: QoS,
    pub(crate) retain: bool,
    pub(crate) props: Properties,
}

impl Will {
    pub fn new(topic: impl Into<String>, payload: impl Into<Bytes>) -> Will {
        Will { topic: topic.into(), payload: payload.into(), qos: QoS::AtMostOnce, retain: false, props: Properties::default() }
    }
    pub fn qos(mut self, qos: QoS) -> Will {
        self.qos = qos;
        self
    }
    pub fn retain(mut self, retain: bool) -> Will {
        self.retain = retain;
        self
    }
    /// MQTT 5: wait this long after the connection drops before publishing.
    pub fn delay(mut self, d: Duration) -> Will {
        self.props.will_delay_interval = Some(d.as_secs().min(u32::MAX as u64) as u32);
        self
    }
    /// MQTT 5 will properties (content type, user properties, ...).
    pub fn properties(mut self, props: Properties) -> Will {
        let delay = self.props.will_delay_interval;
        self.props = props;
        self.props.will_delay_interval = self.props.will_delay_interval.or(delay);
        self
    }
    pub(crate) fn to_codec(&self) -> LastWill {
        LastWill { topic: self.topic.as_str().into(), payload: self.payload.clone(), qos: self.qos, retain: self.retain, props: self.props.clone() }
    }
}

/// How to retry after the connection drops.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Reconnect {
    /// Wait before the first retry.
    pub initial: Duration,
    /// The wait doubles after each failure, up to this.
    pub max: Duration,
    /// Spread retries randomly (by up to half the wait) so a fleet of devices
    /// does not reconnect in lockstep after a broker restart.
    pub jitter: bool,
    pub enabled: bool,
}

impl Default for Reconnect {
    fn default() -> Self {
        Reconnect { initial: Duration::from_millis(500), max: Duration::from_secs(30), jitter: true, enabled: true }
    }
}

impl Reconnect {
    /// Do not reconnect: the client closes when the connection drops.
    pub fn never() -> Reconnect {
        Reconnect { enabled: false, ..Default::default() }
    }
    /// Exponential backoff between `initial` and `max`.
    pub fn backoff(initial: Duration, max: Duration) -> Reconnect {
        Reconnect { initial, max, ..Default::default() }
    }
    pub(crate) fn delay(&self, attempt: u32, rnd: u64) -> Duration {
        let base = self.initial.saturating_mul(1u32 << attempt.min(16)).min(self.max).max(Duration::from_millis(1));
        if !self.jitter {
            return base;
        }
        let half = base.as_millis() as u64 / 2;
        Duration::from_millis(half + rnd % (half + 1))
    }
}

/// TLS key exchange for `mqtts://`, `wss://` and `quic://`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KeyExchange {
    /// X25519 / P-256 / P-384 only.
    #[cfg_attr(not(feature = "pq"), default)]
    Classic,
    /// Offer post-quantum X25519MLKEM768 first, fall back to classic groups.
    /// The default when the `pq` feature is on.
    #[cfg_attr(feature = "pq", default)]
    Hybrid,
    /// Post-quantum groups only, TLS 1.3 only. Fails against servers without ML-KEM.
    PqOnly,
}

/// TLS settings. The defaults trust the Mozilla root store and check the
/// server name against the URL host.
#[derive(Clone, Default)]
pub struct TlsOptions {
    pub(crate) ca_pem: Option<Vec<u8>>,
    pub(crate) client_auth: Option<(Vec<u8>, Vec<u8>)>,
    pub(crate) server_name: Option<String>,
    pub(crate) key_exchange: KeyExchange,
    #[cfg(feature = "tls")]
    pub(crate) config: Option<Arc<rustls::ClientConfig>>,
}

impl fmt::Debug for TlsOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsOptions")
            .field("custom_ca", &self.ca_pem.is_some())
            .field("client_cert", &self.client_auth.is_some())
            .field("server_name", &self.server_name)
            .field("key_exchange", &self.key_exchange)
            .finish_non_exhaustive()
    }
}

impl TlsOptions {
    pub fn new() -> TlsOptions {
        TlsOptions::default()
    }
    /// Trust only these CA certificates (PEM) instead of the public roots.
    pub fn ca_pem(mut self, pem: impl Into<Vec<u8>>) -> TlsOptions {
        self.ca_pem = Some(pem.into());
        self
    }
    /// Read the CA certificates from a PEM file.
    pub fn ca_file(self, path: impl AsRef<std::path::Path>) -> Result<TlsOptions> {
        Ok(self.ca_pem(std::fs::read(path)?))
    }
    /// Client certificate chain and private key (PEM) for mutual TLS.
    pub fn client_cert_pem(mut self, cert_chain: impl Into<Vec<u8>>, key: impl Into<Vec<u8>>) -> TlsOptions {
        self.client_auth = Some((cert_chain.into(), key.into()));
        self
    }
    /// Read the client certificate and key from PEM files.
    pub fn client_cert_files(self, cert: impl AsRef<std::path::Path>, key: impl AsRef<std::path::Path>) -> Result<TlsOptions> {
        Ok(self.client_cert_pem(std::fs::read(cert)?, std::fs::read(key)?))
    }
    /// Name to verify the certificate against, when it differs from the URL host
    /// (for example when connecting by IP address).
    pub fn server_name(mut self, name: impl Into<String>) -> TlsOptions {
        self.server_name = Some(name.into());
        self
    }
    /// Classic, hybrid post-quantum, or post-quantum only. Anything but
    /// `Classic` needs the `pq` feature.
    pub fn key_exchange(mut self, k: KeyExchange) -> TlsOptions {
        self.key_exchange = k;
        self
    }
    /// Use a ready-made rustls config; the other settings are then ignored
    /// (the ALPN "mqtt" is still set for QUIC).
    #[cfg(feature = "tls")]
    pub fn config(mut self, config: Arc<rustls::ClientConfig>) -> TlsOptions {
        self.config = Some(config);
        self
    }
}

/// Produces the will for each new connection (for wills whose content
/// changes between connections, such as a Sparkplug NDEATH with its bdSeq).
pub type WillFn = Arc<dyn Fn() -> Option<Will> + Send + Sync>;

/// Everything the builder collects.
#[derive(Clone)]
pub(crate) struct Options {
    pub endpoint: Endpoint,
    pub url: String,
    pub client_id: String,
    pub version: u8,
    pub username: Option<String>,
    pub password: Option<Bytes>,
    pub keep_alive: Duration,
    pub clean_start: bool,
    pub session_expiry: Option<u32>,
    pub will: Option<WillFn>,
    pub props: Properties,
    pub tls: TlsOptions,
    pub reconnect: Reconnect,
    pub connect_timeout: Duration,
    pub max_packet_size: usize,
    pub receive_maximum: u16,
    pub offline_queue: usize,
    pub queue_qos0: bool,
    pub store: Option<std::path::PathBuf>,
    pub subscription_limit: crate::queue::Limit,
}

impl Options {
    pub(crate) fn new(url: &str) -> Result<Options> {
        Ok(Options {
            endpoint: Endpoint::parse(url)?,
            url: url.to_string(),
            client_id: String::new(),
            version: V5,
            username: None,
            password: None,
            keep_alive: Duration::from_secs(30),
            clean_start: true,
            session_expiry: None,
            will: None,
            props: Properties::default(),
            tls: TlsOptions::default(),
            reconnect: Reconnect::default(),
            connect_timeout: Duration::from_secs(10),
            max_packet_size: 1 << 20,
            receive_maximum: 64,
            offline_queue: 10_000,
            queue_qos0: true,
            store: None,
            subscription_limit: crate::queue::Limit::default(),
        })
    }

    pub(crate) fn v5(&self) -> bool {
        self.version == V5
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != V5 && self.version != V311 {
            return Err(Error::Unsupported("protocol versions other than 3.1.1 (4) and 5"));
        }
        if self.version == V311 && self.client_id.is_empty() && !self.clean_start {
            return Err(Error::Unsupported("an empty client id with a persistent MQTT 3.1.1 session"));
        }
        Ok(())
    }
}
