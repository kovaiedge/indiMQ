//! Listener and cluster definitions for IndiMQ, shared by the daemon (TOML)
//! and the dashboard (edited at runtime).
//!
//! Changes made at runtime are saved to a `runtime.json` file. When that
//! file exists at startup, its `listeners` and `cluster` sections replace
//! the ones in `indimq.toml` (like EMQX's override file), so edits made in
//! the dashboard survive restarts. Delete the file to go back to the TOML.
//!
//! * Listeners are added, changed and removed live.
//! * Cluster peers are added and removed live; other cluster settings
//!   (node name, bind address, secret, TLS) are saved and apply after a
//!   restart.

use std::{
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use indimq::{BrokerHandle, ClusterConfig, ListenerConfig, ListenerKind};
mod settings;
/// Rules as saved in `runtime.json` (raw JSON when built without the rule engine).
#[cfg(feature = "rules")]
pub type RuleList = Vec<indimq_rules::RuleConfig>;
#[cfg(not(feature = "rules"))]
pub type RuleList = Vec<serde_json::Value>;
/// Connectors as saved in `runtime.json` (raw JSON when built without the rule engine).
#[cfg(feature = "rules")]
pub type ConnectorList = Vec<indimq_connectors::ConnectorConfig>;
#[cfg(not(feature = "rules"))]
pub type ConnectorList = Vec<serde_json::Value>;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
pub use settings::{AuthFailures, Flapping, MqttSettings, SlowSubscriber};
use tracing::{info, warn};

fn d_tcp() -> String {
    "tcp".into()
}
fn d_bind() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 0))
}
fn is_false(b: &bool) -> bool {
    !*b
}

/// One listener, as written in `[[listeners]]`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ListenerSpec {
    /// Name shown in the dashboard, logs and `$SYS`; ACL rules can match on it.
    /// Default: `<type>-<index>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Address and port to listen on, e.g. `0.0.0.0:1883`. Required except for `type = "unix"`.
    #[serde(default = "d_bind")]
    #[cfg_attr(feature = "schema", schemars(transform = no_default))]
    pub bind: SocketAddr,
    /// Transport: `tcp`, `tls`, `ws` (WebSocket), `wss` (WebSocket over TLS),
    /// `unix` (Unix domain socket) or `quic` (MQTT over QUIC, needs the `quic` build feature).
    #[serde(rename = "type", default = "d_tcp")]
    #[cfg_attr(feature = "schema", schemars(extend("enum" = ["tcp", "tls", "ws", "wss", "unix", "quic"])))]
    pub kind: String,
    /// WebSocket path for `ws` and `wss`. Default `/mqtt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Socket file for `type = "unix"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket: Option<PathBuf>,
    /// Socket file permissions for `type = "unix"`, e.g. `0o660`. Default `0o660`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<u32>,
    /// Expect a PROXY protocol v1/v2 header on every connection (behind HAProxy,
    /// AWS NLB and similar), so the real client address is used for bans, ACLs and logs.
    #[serde(default, skip_serializing_if = "is_false")]
    pub proxy_protocol: bool,
    /// Server certificate chain (PEM) for `tls`, `wss` and `quic`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert: Option<PathBuf>,
    /// Private key (PEM) for `cert`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<PathBuf>,
    /// CA bundle (PEM) that client certificates must chain to (mutual TLS).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_ca: Option<PathBuf>,
    /// Refuse clients without a valid certificate. Needs `client_ca`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub require_client_cert: bool,
    /// Connection limit for this listener. Default: only the broker-wide `max_connections`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<usize>,
    /// Set to false to keep the listener defined but not accept connections.
    #[serde(default = "d_true", skip_serializing_if = "is_true")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = true)))]
    pub enabled: bool,
    /// TCP socket options (`tcp`, `tls`, `ws` and `wss` listeners).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp: Option<TcpSpec>,
}

/// TCP socket options of a listener: `[listeners.tcp]` after its `[[listeners]]`
/// entry, or `tcp = { nodelay = true, keepalive_idle_secs = 30 }` inside it.
/// Leave a key out for the default.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TcpSpec {
    /// TCP_NODELAY: send small packets at once instead of batching them (Nagle). Default true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = true)))]
    pub nodelay: Option<bool>,
    /// TCP keepalive probes, which find dead peers that MQTT keep-alive misses
    /// (clients with keep-alive 0, connections cut by NAT). Default true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = true)))]
    pub keepalive: Option<bool>,
    /// Seconds of silence before the first keepalive probe. Default 60.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = 60)))]
    pub keepalive_idle_secs: Option<u64>,
    /// Seconds between keepalive probes. Default 15.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = 15)))]
    pub keepalive_interval_secs: Option<u64>,
    /// Unanswered probes before the connection is dropped. Default 4
    /// (a dead peer is found after about 2 minutes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = 4)))]
    pub keepalive_probes: Option<u32>,
    /// SO_SNDBUF in bytes. Default: the OS's (auto-tuned on Linux).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_buffer: Option<usize>,
    /// SO_RCVBUF in bytes. Default: the OS's (auto-tuned on Linux).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recv_buffer: Option<usize>,
    /// Connections waiting to be accepted; raise it for connection storms
    /// (the OS caps it at `net.core.somaxconn`). Default 1024.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = 1024)))]
    pub backlog: Option<u32>,
    /// SO_REUSEPORT (Unix): let several processes listen on the same port. Default false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("default" = false)))]
    pub reuse_port: Option<bool>,
    /// SO_LINGER in seconds: how long closing waits to send unsent data. `0` resets
    /// the connection at once (no TIME_WAIT). Default: the OS's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linger_secs: Option<u64>,
    /// TCP_USER_TIMEOUT in milliseconds (Linux): drop a connection whose sent data
    /// stays unacknowledged this long. Default: the OS's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_timeout_ms: Option<u64>,
}

impl TcpSpec {
    /// The socket options, with defaults for the keys left out.
    pub fn build(&self) -> Result<indimq::TcpOptions, String> {
        let d = indimq::TcpOptions::default();
        let secs = Duration::from_secs;
        let o = indimq::TcpOptions {
            nodelay: self.nodelay,
            keepalive: match self.keepalive {
                Some(false) => None,
                _ => self.keepalive_idle_secs.map(secs).or(d.keepalive),
            },
            keepalive_interval: self.keepalive_interval_secs.map(secs).or(d.keepalive_interval),
            keepalive_probes: self.keepalive_probes.or(d.keepalive_probes),
            send_buffer: self.send_buffer,
            recv_buffer: self.recv_buffer,
            backlog: self.backlog.unwrap_or(d.backlog),
            reuse_port: self.reuse_port.unwrap_or(false),
            linger: self.linger_secs.map(secs),
            user_timeout: self.user_timeout_ms.map(Duration::from_millis),
        };
        o.validate()?;
        Ok(o)
    }
}

fn d_true() -> bool {
    true
}

/// `bind` has a serde default only so `unix` listeners can omit it; do not
/// advertise `0.0.0.0:0` as a default.
#[cfg(feature = "schema")]
fn no_default(s: &mut schemars::Schema) {
    s.remove("default");
}
fn is_true(b: &bool) -> bool {
    *b
}

impl ListenerSpec {
    /// The listener's name (`<type>-<index>` when unnamed).
    pub fn name_or(&self, idx: usize) -> String {
        self.name.clone().unwrap_or_else(|| format!("{}-{idx}", self.kind))
    }

    /// Check the definition and load certificates.
    pub fn build(&self, idx: usize) -> Result<ListenerConfig, String> {
        let name = self.name_or(idx);
        if name.is_empty() || name.len() > 64 || name.contains(char::is_whitespace) {
            return Err(format!("listener name '{name}' must be 1-64 characters without spaces"));
        }
        #[cfg(feature = "tls")]
        let tls = || -> Result<Arc<indimq::tls::rustls::ServerConfig>, String> {
            let (Some(cert), Some(key)) = (&self.cert, &self.key) else { return Err(format!("listener '{name}': type {} needs cert and key", self.kind)) };
            indimq::tls::server_config(cert, key, self.client_ca.as_deref(), self.require_client_cert).map_err(|e| format!("listener '{name}': {e}"))
        };
        #[cfg(not(all(feature = "tls", feature = "ws", feature = "quic")))]
        let missing = |feature: &str| Err(format!("listener '{name}': type {} needs IndiMQ built with the \"{feature}\" feature", self.kind));
        let path = self.path.clone().unwrap_or_else(|| "/mqtt".into());
        if !path.starts_with('/') {
            return Err(format!("listener '{name}': path must start with '/'"));
        }
        let needs_port = || -> Result<(), String> {
            if self.bind.port() == 0 && self.bind.ip().is_unspecified() {
                return Err(format!("listener '{name}': type {} needs bind = \"host:port\"", self.kind));
            }
            Ok(())
        };
        let kind = match self.kind.as_str() {
            "tcp" | "mqtt" => {
                needs_port()?;
                ListenerKind::Tcp
            }
            #[cfg(feature = "tls")]
            "tls" | "mqtts" | "ssl" => {
                needs_port()?;
                ListenerKind::Tls(tls()?)
            }
            #[cfg(not(feature = "tls"))]
            "tls" | "mqtts" | "ssl" => return missing("tls"),
            #[cfg(feature = "ws")]
            "ws" => {
                needs_port()?;
                ListenerKind::Ws { path }
            }
            #[cfg(all(feature = "ws", feature = "tls"))]
            "wss" => {
                needs_port()?;
                ListenerKind::Wss { tls: tls()?, path }
            }
            #[cfg(all(feature = "ws", not(feature = "tls")))]
            "wss" => return missing("tls"),
            #[cfg(not(feature = "ws"))]
            "ws" | "wss" => return missing("ws"),
            #[cfg(unix)]
            "unix" => {
                let Some(socket) = self.socket.clone() else { return Err(format!("listener '{name}': type unix needs socket = \"/path/to.sock\"")) };
                ListenerKind::Unix { path: socket, mode: self.mode }
            }
            #[cfg(feature = "quic")]
            "quic" => {
                needs_port()?;
                if self.proxy_protocol {
                    return Err(format!("listener '{name}': proxy_protocol is not available for QUIC"));
                }
                ListenerKind::Quic(tls()?)
            }
            #[cfg(not(feature = "quic"))]
            "quic" => return missing("quic"),
            other => return Err(format!("listener '{name}': unknown type '{other}' (tcp, tls, ws, wss, unix, quic)")),
        };
        let tcp = match &self.tcp {
            Some(_) if matches!(self.kind.as_str(), "unix" | "quic") => {
                return Err(format!("listener '{name}': tcp options apply to tcp, tls, ws and wss listeners, not {}", self.kind));
            }
            Some(t) => t.build().map_err(|e| format!("listener '{name}': {e}"))?,
            None => indimq::TcpOptions::default(),
        };
        Ok(ListenerConfig { name, bind: self.bind, kind, max_connections: self.max_connections, proxy_protocol: self.proxy_protocol, tcp })
    }
}

fn d_buffer() -> usize {
    100_000
}
fn d_reconnect() -> u64 {
    2
}
fn d_cluster_name() -> String {
    "indimq-cluster".into()
}

impl Default for ListenerSpec {
    fn default() -> Self {
        ListenerSpec {
            name: None,
            bind: d_bind(),
            kind: d_tcp(),
            path: None,
            socket: None,
            mode: None,
            proxy_protocol: false,
            cert: None,
            key: None,
            client_ca: None,
            require_client_cert: false,
            max_connections: None,
            enabled: true,
            tcp: None,
        }
    }
}

/// The `[cluster]` section.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ClusterSpec {
    /// This node's name; unique within the cluster.
    pub node_name: String,
    /// Address and port for links from other nodes, e.g. `0.0.0.0:7883`.
    pub bind: SocketAddr,
    /// Other nodes, as `host:port` of their cluster `bind`.
    #[serde(default)]
    pub peers: Vec<String>,
    /// Shared secret, the same on every node (at least 16 characters).
    pub secret: String,
    /// Messages queued per peer while its link is down; older ones are dropped.
    #[serde(default = "d_buffer")]
    pub buffer: usize,
    /// Seconds between reconnect attempts to a peer.
    #[serde(default = "d_reconnect")]
    pub reconnect_secs: u64,
    /// This node's certificate (PEM) for mutual TLS between nodes. Strongly advised
    /// unless the network is trusted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert: Option<PathBuf>,
    /// Private key (PEM) for `cert`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<PathBuf>,
    /// Cluster CA (PEM); peers must present a certificate signed by it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca: Option<PathBuf>,
    /// Name in the node certificates' subject alternative names (all nodes share it).
    #[serde(default = "d_cluster_name")]
    pub server_name: String,
}

impl ClusterSpec {
    pub fn build(&self) -> Result<ClusterConfig, String> {
        if self.node_name.trim().is_empty() {
            return Err("cluster.node_name is required".into());
        }
        if self.secret.is_empty() {
            return Err("cluster.secret is required".into());
        }
        for p in &self.peers {
            if !valid_peer(p) {
                return Err(format!("cluster peer '{p}' is not host:port"));
            }
        }
        #[cfg(feature = "tls")]
        let tls = match (&self.cert, &self.key, &self.ca) {
            (Some(cert), Some(key), Some(ca)) => Some(indimq::ClusterTls {
                server: indimq::tls::server_config(cert, key, Some(ca), true).map_err(|e| format!("cluster TLS: {e}"))?,
                client: indimq::tls::client_config(ca, cert, key).map_err(|e| format!("cluster TLS: {e}"))?,
                server_name: self.server_name.clone(),
            }),
            (None, None, None) => None,
            _ => return Err("cluster TLS needs all of cert, key and ca".into()),
        };
        #[cfg(not(feature = "tls"))]
        if self.cert.is_some() || self.key.is_some() || self.ca.is_some() {
            return Err("cluster TLS needs IndiMQ built with the \"tls\" feature".into());
        }
        #[allow(clippy::needless_update, unused_mut)] // `tls` exists only when indimq has TLS
        let mut c = ClusterConfig {
            node_name: self.node_name.clone(),
            bind: self.bind,
            peers: self.peers.clone(),
            secret: self.secret.clone(),
            buffer: self.buffer,
            reconnect_interval: Duration::from_secs(self.reconnect_secs.max(1)),
            ..ClusterConfig::default()
        };
        #[cfg(feature = "tls")]
        {
            c.tls = tls;
        }
        Ok(c)
    }

    pub fn tls(&self) -> bool {
        self.cert.is_some()
    }
}

pub fn valid_peer(p: &str) -> bool {
    p.rsplit_once(':').is_some_and(|(h, port)| !h.is_empty() && port.parse::<u16>().is_ok_and(|v| v > 0))
}

/// Contents of `runtime.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listeners: Option<Vec<ListenerSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<ClusterSpec>,
    /// The cluster was switched off from the dashboard.
    #[serde(default, skip_serializing_if = "is_false")]
    pub cluster_disabled: bool,
    /// Rules edited in the dashboard; replace `[[rules]]` when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules: Option<RuleList>,
    /// Connectors edited in the dashboard; replace `[[connectors]]` when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connectors: Option<ConnectorList>,
    /// MQTT settings edited in the dashboard; override `[broker]` and
    /// `[protection]` when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<MqttSettings>,
    /// Dashboard logins edited in the dashboard (password hashes only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dashboard_users: Option<Vec<serde_json::Value>>,
    /// Log filter set in the dashboard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_filter: Option<String>,
}

impl RuntimeFile {
    /// `Ok(None)` if the file does not exist.
    pub fn load(path: &Path) -> Result<Option<RuntimeFile>, String> {
        match std::fs::read(path) {
            Ok(b) => serde_json::from_slice(&b).map(Some).map_err(|e| format!("{}: {e}", path.display())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    /// Write atomically (temp file + rename), readable by the owner only:
    /// it contains the cluster secret.
    pub fn save(&self, path: &Path) -> io::Result<()> {
        if let Some(d) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(d)?;
        }
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(self).map_err(io::Error::other)?)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
        }
        std::fs::rename(&tmp, path)
    }
}

/// Apply a runtime file over the TOML rule engine sections.
pub fn effective_rules(rt: Option<&RuntimeFile>, rules: RuleList, connectors: ConnectorList) -> (RuleList, ConnectorList) {
    match rt {
        Some(RuntimeFile { rules: Some(r), connectors: c, .. }) => {
            warn!("rules and connectors come from runtime.json (edited in the dashboard), not indimq.toml");
            (r.clone(), c.clone().unwrap_or(connectors))
        }
        Some(RuntimeFile { rules: None, connectors: Some(c), .. }) => (rules, c.clone()),
        _ => (rules, connectors),
    }
}

/// Apply a runtime file over the TOML sections. Returns the effective
/// listeners and cluster.
pub fn effective(rt: Option<&RuntimeFile>, listeners: Vec<ListenerSpec>, cluster: Option<ClusterSpec>) -> (Vec<ListenerSpec>, Option<ClusterSpec>) {
    let Some(rt) = rt else { return (listeners, cluster) };
    let l = match &rt.listeners {
        Some(v) => {
            warn!("listeners come from runtime.json (edited in the dashboard), not indimq.toml");
            v.clone()
        }
        None => listeners,
    };
    let c = if rt.cluster_disabled {
        None
    } else {
        match &rt.cluster {
            Some(c) => {
                warn!("cluster settings come from runtime.json (edited in the dashboard), not indimq.toml");
                Some(c.clone())
            }
            None => cluster,
        }
    };
    (l, c)
}

struct State {
    listeners: Vec<ListenerSpec>,
    /// Cluster settings the broker started with.
    cluster_running: Option<ClusterSpec>,
    /// Cluster settings saved for the next start (differs after edits).
    cluster_saved: Option<ClusterSpec>,
    /// Rules and connectors, once edited (or loaded from the runtime file).
    rules: Option<(RuleList, ConnectorList)>,
    settings: Option<MqttSettings>,
    dashboard_users: Option<Vec<serde_json::Value>>,
    log_filter: Option<String>,
}

/// Live listener and cluster settings, editable while the broker runs.
pub struct Runtime {
    path: Option<PathBuf>,
    state: Mutex<State>,
    /// Serialises edits (they await the broker).
    edit: tokio::sync::Mutex<()>,
}

/// A listener as the dashboard shows it.
#[derive(Debug, Clone, Serialize)]
pub struct ListenerView {
    pub name: String,
    #[serde(flatten)]
    pub spec: ListenerSpec,
    pub running: bool,
}

impl Runtime {
    /// `path`: where to save changes (`None` = changes are not saved).
    pub fn new(path: Option<PathBuf>, listeners: Vec<ListenerSpec>, cluster: Option<ClusterSpec>) -> Arc<Runtime> {
        let listeners = listeners.into_iter().enumerate().map(|(i, mut l)| {
            l.name = Some(l.name_or(i));
            l
        });
        Arc::new(Runtime {
            path,
            state: Mutex::new(State {
                listeners: listeners.collect(),
                cluster_running: cluster.clone(),
                cluster_saved: cluster,
                rules: None,
                settings: None,
                dashboard_users: None,
                log_filter: None,
            }),
            edit: tokio::sync::Mutex::new(()),
        })
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    pub fn listeners(&self) -> Vec<ListenerSpec> {
        self.state.lock().listeners.clone()
    }

    pub fn cluster_saved(&self) -> Option<ClusterSpec> {
        self.state.lock().cluster_saved.clone()
    }

    pub fn cluster_running(&self) -> Option<ClusterSpec> {
        self.state.lock().cluster_running.clone()
    }

    /// Cluster settings changed since start (a restart applies them).
    pub fn restart_pending(&self) -> bool {
        let s = self.state.lock();
        let strip = |c: &Option<ClusterSpec>| {
            c.clone().map(|mut c| {
                c.peers.clear();
                c
            })
        };
        strip(&s.cluster_running) != strip(&s.cluster_saved)
    }

    fn save(&self) -> Result<(), String> {
        let Some(p) = &self.path else { return Ok(()) };
        let s = self.state.lock();
        let f = RuntimeFile {
            listeners: Some(s.listeners.clone()),
            cluster: s.cluster_saved.clone(),
            cluster_disabled: s.cluster_saved.is_none() && s.cluster_running.is_some(),
            rules: s.rules.as_ref().map(|r| r.0.clone()),
            connectors: s.rules.as_ref().map(|r| r.1.clone()),
            settings: s.settings.clone(),
            dashboard_users: s.dashboard_users.clone(),
            log_filter: s.log_filter.clone(),
        };
        drop(s);
        f.save(p).map_err(|e| format!("could not save {}: {e}", p.display()))?;
        info!(path = %p.display(), "runtime configuration saved");
        Ok(())
    }

    /// Keep these rules and connectors in the runtime file (they came from it).
    pub fn keep_rules(&self, rules: RuleList, connectors: ConnectorList) {
        self.state.lock().rules = Some((rules, connectors));
    }

    /// Keep what the runtime file had for the other sections, so saving one
    /// section does not drop them.
    pub fn keep_from_file(&self, f: &RuntimeFile) {
        let mut s = self.state.lock();
        s.settings = f.settings.clone();
        s.dashboard_users = f.dashboard_users.clone();
        s.log_filter = f.log_filter.clone();
    }

    /// Dashboard logins saved in the runtime file, if any.
    pub fn dashboard_users(&self) -> Option<Vec<serde_json::Value>> {
        self.state.lock().dashboard_users.clone()
    }

    /// Restore listeners and cluster settings: saved for the next start, the
    /// running ones are not touched.
    pub fn restore_network(&self, listeners: Option<Vec<ListenerSpec>>, cluster: Option<ClusterSpec>) -> Result<(), String> {
        {
            let mut s = self.state.lock();
            if let Some(l) = listeners {
                s.listeners = l;
            }
            s.cluster_saved = cluster;
        }
        self.save()
    }

    /// Save MQTT settings (already applied to the broker).
    pub fn save_settings(&self, settings: MqttSettings) -> Result<(), String> {
        self.state.lock().settings = Some(settings);
        self.save()
    }

    /// Save dashboard logins (serialized `DashboardUser`s with hashes).
    pub fn save_dashboard_users(&self, users: Vec<serde_json::Value>) -> Result<(), String> {
        self.state.lock().dashboard_users = Some(users);
        self.save()
    }

    /// Save the log filter.
    pub fn save_log_filter(&self, filter: String) -> Result<(), String> {
        self.state.lock().log_filter = Some(filter);
        self.save()
    }

    /// Everything the runtime file would hold now (for backups).
    pub fn snapshot(&self) -> RuntimeFile {
        let s = self.state.lock();
        RuntimeFile {
            listeners: Some(s.listeners.clone()),
            cluster: s.cluster_saved.clone(),
            cluster_disabled: s.cluster_saved.is_none() && s.cluster_running.is_some(),
            rules: s.rules.as_ref().map(|r| r.0.clone()),
            connectors: s.rules.as_ref().map(|r| r.1.clone()),
            settings: s.settings.clone(),
            dashboard_users: s.dashboard_users.clone(),
            log_filter: s.log_filter.clone(),
        }
    }

    /// Save the rule engine's current rules and connectors.
    pub fn save_rules(&self, rules: RuleList, connectors: ConnectorList) -> Result<(), String> {
        self.state.lock().rules = Some((rules, connectors));
        self.save()
    }

    /// Add or replace a listener. Returns its address, or `None` when the
    /// spec is disabled (saved, not started).
    pub async fn upsert_listener(&self, broker: &BrokerHandle, mut spec: ListenerSpec, replace: Option<&str>) -> Result<Option<SocketAddr>, String> {
        let _g = self.edit.lock().await;
        let name = spec.name.clone().filter(|n| !n.is_empty()).ok_or("listener name is required")?;
        spec.name = Some(name.clone());
        let cfg = spec.build(0)?;
        let old = replace.and_then(|r| self.state.lock().listeners.iter().find(|l| l.name.as_deref() == Some(r)).cloned());
        if let (Some(r), None) = (replace, &old) {
            return Err(format!("no listener named '{r}' is managed here"));
        }
        if replace != Some(name.as_str()) && self.state.lock().listeners.iter().any(|l| l.name.as_deref() == Some(&name)) {
            return Err(format!("a listener named '{name}' already exists"));
        }
        // Replacing: stop the old one first (it may hold the same address),
        // and put it back if the new one cannot start.
        if let Some(o) = &old {
            broker.remove_listener(o.name.as_deref().unwrap_or_default(), false);
        }
        let addr = if !spec.enabled {
            None
        } else {
            Some(match broker.add_listener(cfg).await {
                Ok(a) => a,
                Err(e) => {
                    if let Some(o) = old.as_ref().filter(|o| o.enabled) {
                        if let Ok(c) = o.build(0) {
                            let _ = broker.add_listener(c).await;
                        }
                    }
                    return Err(format!("listener '{name}': {e}"));
                }
            })
        };
        {
            let mut s = self.state.lock();
            match replace {
                Some(r) => {
                    if let Some(x) = s.listeners.iter_mut().find(|l| l.name.as_deref() == Some(r)) {
                        *x = spec;
                    }
                }
                None => s.listeners.push(spec),
            }
        }
        self.save()?;
        Ok(addr)
    }

    /// Start or stop a managed listener and save the choice. Stopping refuses
    /// new connections; `disconnect_clients` also closes the open ones.
    pub async fn set_listener_enabled(&self, broker: &BrokerHandle, name: &str, enabled: bool, disconnect_clients: bool) -> Result<Option<SocketAddr>, String> {
        let _g = self.edit.lock().await;
        let spec =
            self.state.lock().listeners.iter().find(|l| l.name.as_deref() == Some(name)).cloned().ok_or_else(|| format!("no listener named '{name}'"))?;
        let addr = if enabled {
            match broker.listeners().into_iter().find(|l| l.name == name) {
                Some(l) => l.address.parse().ok(),
                None => Some(broker.add_listener(spec.build(0)?).await.map_err(|e| format!("listener '{name}': {e}"))?),
            }
        } else {
            broker.remove_listener(name, disconnect_clients);
            None
        };
        if let Some(x) = self.state.lock().listeners.iter_mut().find(|l| l.name.as_deref() == Some(name)) {
            x.enabled = enabled;
        }
        self.save()?;
        Ok(addr)
    }

    pub async fn remove_listener(&self, broker: &BrokerHandle, name: &str, disconnect_clients: bool) -> Result<(), String> {
        let _g = self.edit.lock().await;
        let known = self.state.lock().listeners.iter().any(|l| l.name.as_deref() == Some(name));
        if !known {
            return Err(format!("no listener named '{name}'"));
        }
        broker.remove_listener(name, disconnect_clients);
        self.state.lock().listeners.retain(|l| l.name.as_deref() != Some(name));
        self.save()
    }

    pub async fn add_peer(&self, broker: &BrokerHandle, addr: &str) -> Result<(), String> {
        let _g = self.edit.lock().await;
        broker.add_cluster_peer(addr)?;
        let mut g = self.state.lock();
        let s = &mut *g;
        for c in [&mut s.cluster_running, &mut s.cluster_saved].into_iter().flatten() {
            if !c.peers.iter().any(|p| p == addr) {
                c.peers.push(addr.to_string());
            }
        }
        drop(g);
        self.save()
    }

    pub async fn remove_peer(&self, broker: &BrokerHandle, addr: &str) -> Result<(), String> {
        let _g = self.edit.lock().await;
        let live = broker.remove_cluster_peer(addr);
        let mut g = self.state.lock();
        let s = &mut *g;
        let mut known = live;
        for c in [&mut s.cluster_running, &mut s.cluster_saved].into_iter().flatten() {
            let before = c.peers.len();
            c.peers.retain(|p| p != addr);
            known |= c.peers.len() != before;
        }
        drop(g);
        if !known {
            return Err(format!("{addr} is not a peer"));
        }
        self.save()
    }

    /// Save cluster settings for the next start (`None` = switch clustering
    /// off). An empty secret keeps the current one.
    pub async fn set_cluster(&self, spec: Option<ClusterSpec>) -> Result<(), String> {
        let _g = self.edit.lock().await;
        let spec = match spec {
            Some(mut c) => {
                {
                    // Peers are edited one by one; settings keep the list.
                    let st = self.state.lock();
                    let prev = st.cluster_saved.as_ref().or(st.cluster_running.as_ref());
                    if c.secret.is_empty() {
                        c.secret = prev.map(|o| o.secret.clone()).unwrap_or_default();
                    }
                    if c.peers.is_empty() {
                        c.peers = prev.map(|o| o.peers.clone()).unwrap_or_default();
                    }
                }
                if c.secret.len() < 16 {
                    return Err("cluster secret must be at least 16 characters".into());
                }
                c.build()?;
                Some(c)
            }
            None => None,
        };
        self.state.lock().cluster_saved = spec;
        self.save()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcp_options() {
        let d = TcpSpec::default().build().unwrap();
        assert_eq!(d, indimq::TcpOptions::default());
        assert_eq!(d.keepalive, Some(Duration::from_secs(60)));
        let t: TcpSpec =
            toml::from_str("nodelay = false\nkeepalive_idle_secs = 20\nbacklog = 4096\nsend_buffer = 65536\nlinger_secs = 0\nuser_timeout_ms = 30000").unwrap();
        let o = t.build().unwrap();
        assert_eq!(o.nodelay, Some(false));
        assert_eq!(o.keepalive, Some(Duration::from_secs(20)));
        assert_eq!(o.keepalive_interval, Some(Duration::from_secs(15)));
        assert_eq!(o.backlog, 4096);
        assert_eq!(o.send_buffer, Some(65536));
        assert_eq!(o.linger, Some(Duration::ZERO));
        assert_eq!(o.user_timeout, Some(Duration::from_secs(30)));
        let off: TcpSpec = toml::from_str("keepalive = false\nkeepalive_idle_secs = 20").unwrap();
        assert_eq!(off.build().unwrap().keepalive, None);
        for bad in ["backlog = 0", "keepalive_idle_secs = 0", "keepalive_probes = 0", "recv_buffer = 0", "nagle = true"] {
            assert!(toml::from_str::<TcpSpec>(bad).map_err(|e| e.to_string()).and_then(|t| t.build()).is_err(), "{bad}");
        }
        // In a listener, and refused where it does not apply.
        let mut l = tcp("t", "127.0.0.1:1883");
        l.tcp = Some(toml::from_str("backlog = 64").unwrap());
        assert_eq!(l.build(0).unwrap().tcp.backlog, 64);
        let u: ListenerSpec = toml::from_str("type = \"unix\"\nsocket = \"/tmp/x.sock\"\n[tcp]\nnodelay = true").unwrap();
        assert!(u.build(0).err().unwrap().contains("tcp options apply"));
    }

    fn tcp(name: &str, bind: &str) -> ListenerSpec {
        serde_json::from_value(serde_json::json!({ "name": name, "bind": bind })).unwrap()
    }

    #[test]
    fn listener_specs_build_and_validate() {
        assert!(tcp("a", "127.0.0.1:1883").build(0).is_ok());
        assert!(tcp("a", "0.0.0.0:0").build(0).err().unwrap().contains("needs bind"));
        assert!(tcp("has space", "127.0.0.1:1").build(0).is_err());
        let tls: ListenerSpec = serde_json::from_value(serde_json::json!({ "name": "t", "type": "tls", "bind": "127.0.0.1:8883" })).unwrap();
        assert!(tls.build(0).err().unwrap().contains("needs cert and key"));
        let bad: Result<ListenerSpec, _> = serde_json::from_value(serde_json::json!({ "name": "x", "bogus": 1 }));
        assert!(bad.is_err());
    }

    #[test]
    fn runtime_file_overrides_and_roundtrips() {
        let dir = std::env::temp_dir().join(format!("indimq-rt-{}", std::process::id()));
        let p = dir.join("runtime.json");
        assert!(RuntimeFile::load(&p).unwrap().is_none());
        let f = RuntimeFile { listeners: Some(vec![tcp("rt", "127.0.0.1:1999")]), cluster: None, cluster_disabled: true, ..Default::default() };
        f.save(&p).unwrap();
        let back = RuntimeFile::load(&p).unwrap().unwrap();
        let toml_l = vec![tcp("toml", "127.0.0.1:1883")];
        let cl = ClusterSpec {
            node_name: "n".into(),
            bind: "127.0.0.1:7883".parse().unwrap(),
            peers: vec![],
            secret: "0123456789abcdefgh".into(),
            buffer: 10,
            reconnect_secs: 2,
            cert: None,
            key: None,
            ca: None,
            server_name: "x".into(),
        };
        let (l, c) = effective(Some(&back), toml_l.clone(), Some(cl.clone()));
        assert_eq!(l[0].name.as_deref(), Some("rt"));
        assert!(c.is_none(), "cluster switched off in runtime.json");
        let (l, c) = effective(None, toml_l, Some(cl));
        assert_eq!((l[0].name.as_deref(), c.is_some()), (Some("toml"), true));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        }
    }

    #[test]
    fn peers_are_validated() {
        assert!(valid_peer("node-b:7883"));
        assert!(valid_peer("[::1]:7883"));
        assert!(!valid_peer("node-b"));
        assert!(!valid_peer(":7883"));
        assert!(!valid_peer("node-b:0"));
    }
}

/// One captured log line (for the dashboard's log viewer).
#[derive(Debug, Clone, Serialize)]
pub struct LogLine {
    /// Unix ms.
    pub ts: u64,
    pub level: &'static str,
    pub target: String,
    pub message: String,
}

/// Runtime control of the daemon's logging, implemented by `indimqd`.
pub trait LogControl: Send + Sync {
    /// The current filter, e.g. `info` or `info,indimq::conn=debug`.
    fn filter(&self) -> String;
    /// Replace the filter (takes effect at once).
    fn set_filter(&self, filter: &str) -> Result<(), String>;
    /// Recent lines, newest last: at least `min_level`, containing `q`.
    fn recent(&self, limit: usize, min_level: Option<&str>, q: Option<&str>) -> Vec<LogLine>;
    /// Log file and rotation, if logging to a file.
    fn file(&self) -> Option<String>;
}
