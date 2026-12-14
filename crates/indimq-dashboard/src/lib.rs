//! Web dashboard for IndiMQ: a REST API and a single-page UI served by the
//! broker itself, with no external assets (works on air-gapped plant
//! networks).
//!
//! Pages: overview (interactive charts over the last 1 hour to 30 days),
//! clients (EMQX-style metrics, details, kick, ban), subscriptions, retained
//! messages, a message tester (live subscribe + publish), bans,
//! authentication (MQTT users), ACL rules, listeners and cluster (both
//! editable while the broker runs) and Sparkplug state.
//!
//! Security:
//! * Binds `127.0.0.1:18083` by default; HTTPS with `cert`/`key`, optional
//!   client certificates with `client_ca`.
//! * Users log in with a password (PBKDF2 hash from
//!   `indimqd --password-hash`); sessions are HttpOnly, SameSite=Strict
//!   cookies. Roles: `admin` (everything) and `viewer` (read-only).
//! * Scripts can use API tokens (`Authorization: Bearer ...`).
//! * State-changing requests made with a cookie must carry
//!   `X-Requested-With: indimq` (CSRF protection); repeated failed logins
//!   from one address are throttled.
//!
//! ```toml
//! [dashboard]
//! bind = "127.0.0.1:18083"
//! [[dashboard.users]]
//! username = "admin"
//! password_hash = "SCRAM-SHA-256$4096:...$...:..."   # indimqd --password-hash
//! role = "admin"
//! ```

use std::{
    collections::{HashMap, VecDeque},
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use indimq::{BanTarget, BrokerHandle, ClientInfo, Hook, Message, QoS, StatsSnapshot, SubOptions, WeakBrokerHandle};
use indimq_auth::{
    scram::{random_bytes, ScramCred},
    AclRule, AuthStore,
};
use indimq_config::{ClusterSpec, ListenerSpec, Runtime};
use indimq_http::{percent_decode, rustls::ServerConfig, HttpServer, Request, Response};
#[cfg(feature = "sparkplug")]
type Sparkplug = Arc<indimq_sparkplug::SparkplugPlugin>;
#[cfg(not(feature = "sparkplug"))]
type Sparkplug = std::convert::Infallible;
#[cfg(feature = "rules")]
pub(crate) type Rules = indimq_rules::RuleEngine;
#[cfg(not(feature = "rules"))]
pub(crate) type Rules = std::convert::Infallible;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tracing::{info, warn};

/// The UI: one HTML file with inline CSS and JS.
#[cfg(feature = "ui")]
pub const UI_HTML: &str = include_str!("ui.html");

/// What a dashboard user or API token may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, serde::Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Can change everything the dashboard offers.
    Admin,
    /// Read-only.
    Viewer,
}

/// A dashboard login (`[[dashboard.users]]`). Give `password_hash` or `password`.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DashboardUser {
    /// Login name.
    pub username: String,
    /// Credential from `indimqd --password-hash '<password>'` (preferred).
    #[serde(default)]
    pub password_hash: Option<String>,
    /// Plain password (development only; prefer `password_hash`).
    #[serde(default)]
    pub password: Option<String>,
    /// `admin` or `viewer`.
    #[serde(default = "d_role")]
    pub role: Role,
}

fn d_role() -> Role {
    Role::Viewer
}

/// A token for scripts (`[[dashboard.api_tokens]]`, `[[api.tokens]]`), sent as
/// `Authorization: Bearer <token>`. Give `token_sha256` (preferred) or `token`.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ApiToken {
    /// Label shown in logs.
    pub name: String,
    /// SHA-256 of the token in hex, from `indimqd --new-token` or `indimqd --token-hash <token>`.
    /// The config then holds no usable secret.
    #[serde(default)]
    pub token_sha256: Option<String>,
    /// The token itself, at least 24 characters (prefer `token_sha256`).
    #[serde(default)]
    pub token: Option<String>,
    /// `admin` or `viewer`.
    #[serde(default = "d_role")]
    pub role: Role,
}

/// SHA-256 of an API token, as hex (what `token_sha256` holds).
pub fn token_sha256(token: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(token.trim().as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// A new random API token (64 hex characters).
pub fn new_token() -> String {
    random_token()
}

/// The `[api]` section: the REST API on its own port, without the web console.
/// For automation (scripts, Ansible, Terraform, monitoring) on nodes where the
/// dashboard is off. Clients send `Authorization: Bearer <token>`, or HTTP Basic
/// with the token name as user and the token as password.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ApiConfig {
    /// Address and port of the API. Use HTTPS (`cert`, `key`) off localhost.
    pub bind: SocketAddr,
    /// API tokens (`[[api.tokens]]`); at least one is required.
    pub tokens: Vec<ApiToken>,
    /// HTTPS certificate chain (PEM).
    pub cert: Option<PathBuf>,
    /// Private key (PEM) for `cert`.
    pub key: Option<PathBuf>,
    /// Also require client certificates signed by this CA (mutual TLS).
    pub client_ca: Option<PathBuf>,
    /// Seconds between metric samples for `/api/metrics`.
    pub sample_secs: u64,
    /// Most messages one live sample (`/api/live`) may collect.
    pub max_sample_messages: usize,
    /// Longest a live sample may run, in milliseconds.
    pub max_sample_ms: u64,
    /// Payload bytes returned per message; longer payloads are truncated.
    pub max_payload_bytes: usize,
}

impl Default for ApiConfig {
    fn default() -> Self {
        let d = DashboardConfig::default();
        ApiConfig {
            bind: SocketAddr::from(([127, 0, 0, 1], 18084)),
            tokens: Vec::new(),
            cert: None,
            key: None,
            client_ca: None,
            sample_secs: d.sample_secs,
            max_sample_messages: d.max_sample_messages,
            max_sample_ms: d.max_sample_ms,
            max_payload_bytes: d.max_payload_bytes,
        }
    }
}

/// The `[dashboard]` section: the web console and its REST API.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct DashboardConfig {
    /// Address and port of the dashboard. Use HTTPS (`cert`, `key`) off localhost.
    pub bind: SocketAddr,
    /// Logins (`[[dashboard.users]]`).
    pub users: Vec<DashboardUser>,
    /// Tokens for scripts (`[[dashboard.api_tokens]]`).
    pub api_tokens: Vec<ApiToken>,
    /// HTTPS certificate chain (PEM).
    pub cert: Option<PathBuf>,
    /// Private key (PEM) for `cert`.
    pub key: Option<PathBuf>,
    /// Also require client certificates signed by this CA (mutual TLS).
    pub client_ca: Option<PathBuf>,
    /// Minutes a login stays valid.
    pub session_minutes: u64,
    /// Seconds between metric samples (the finest chart resolution).
    pub sample_secs: u64,
    /// Ignored; kept so older configs still load. See `metrics_days`.
    #[cfg_attr(feature = "schema", schemars(extend("deprecated" = true)))]
    pub history: usize,
    /// File for the chart history (redb). Unset: kept in memory and lost on
    /// restart. `indimqd` uses `metrics.redb` next to the `[persistence]` path.
    pub metrics_path: Option<PathBuf>,
    /// Days of chart history: every sample for 1 day, one point per minute for
    /// 7 days, one per 5 minutes after that.
    pub metrics_days: u32,
    /// Most messages one live sample (message tester) may collect.
    pub max_sample_messages: usize,
    /// Longest a live sample may run, in milliseconds.
    pub max_sample_ms: u64,
    /// Payload bytes shown per message; longer payloads are truncated.
    pub max_payload_bytes: usize,
}

impl Default for DashboardConfig {
    fn default() -> Self {
        DashboardConfig {
            bind: SocketAddr::from(([127, 0, 0, 1], 18083)),
            users: Vec::new(),
            api_tokens: Vec::new(),
            cert: None,
            key: None,
            client_ca: None,
            session_minutes: 480,
            sample_secs: 10,
            history: 720,
            metrics_path: None,
            metrics_days: 30,
            max_sample_messages: 200,
            max_sample_ms: 15_000,
            max_payload_bytes: 4096,
        }
    }
}

struct User {
    cred: ScramCred,
    role: Role,
    /// From the config file (`[[dashboard.users]]`) or added in the dashboard.
    from_config: bool,
}

struct Session {
    username: String,
    role: Role,
    expires: Instant,
}

#[derive(Clone, Copy)]
struct Sample {
    t: u64,
    st: Snap,
}

#[derive(Clone, Copy, Default)]
struct Snap {
    connected: u64,
    sessions: usize,
    subscriptions: usize,
    retained: usize,
    msgs_in: u64,
    msgs_out: u64,
    bytes_in: u64,
    bytes_out: u64,
    dropped: u64,
    drops: [u64; history::REASONS],
}

impl From<&StatsSnapshot> for Snap {
    fn from(s: &StatsSnapshot) -> Snap {
        Snap {
            connected: s.connected,
            sessions: s.sessions,
            subscriptions: s.subscriptions,
            retained: s.retained,
            msgs_in: s.msgs_in,
            msgs_out: s.msgs_out,
            bytes_in: s.bytes_in,
            bytes_out: s.bytes_out,
            dropped: s.dropped,
            drops: s.drops,
        }
    }
}

struct Inner {
    cfg: DashboardConfig,
    /// `[api]`: REST API only (no web console, no logins, tokens only).
    api_only: bool,
    /// (name, SHA-256 of the token, role).
    tokens: Vec<(String, [u8; 32], Role)>,
    users: Mutex<HashMap<String, User>>,
    tls: Option<Arc<ServerConfig>>,
    broker: OnceLock<WeakBrokerHandle>,
    auth: Option<Arc<AuthStore>>,
    sparkplug: Option<Sparkplug>,
    rules: Option<Rules>,
    logs: Option<Arc<dyn indimq_config::LogControl>>,
    sessions: Mutex<HashMap<String, Session>>,
    login_failures: Mutex<HashMap<IpAddr, (Instant, u32)>>,
    samples: Mutex<VecDeque<Sample>>,
    history: Mutex<Option<history::History>>,
    runtime: Option<Arc<Runtime>>,
    addr: OnceLock<SocketAddr>,
    next_sampler: std::sync::atomic::AtomicU64,
}

/// The dashboard, registered as a broker plugin.
pub struct DashboardPlugin {
    inner: Arc<Inner>,
    std: Mutex<Option<std::net::TcpListener>>,
}

#[derive(Clone)]
pub struct DashboardHandle(Arc<Inner>);

impl DashboardHandle {
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.0.addr.get().copied()
    }
}

impl DashboardPlugin {
    /// The REST API alone (`[api]`), on its own port.
    pub fn api(cfg: ApiConfig) -> Result<DashboardPlugin, String> {
        if cfg.tokens.is_empty() {
            return Err("api: add at least one [[api.tokens]] entry (indimqd --new-token)".into());
        }
        let d = DashboardConfig {
            bind: cfg.bind,
            api_tokens: cfg.tokens,
            cert: cfg.cert,
            key: cfg.key,
            client_ca: cfg.client_ca,
            sample_secs: cfg.sample_secs,
            max_sample_messages: cfg.max_sample_messages,
            max_sample_ms: cfg.max_sample_ms,
            max_payload_bytes: cfg.max_payload_bytes,
            ..DashboardConfig::default()
        };
        Self::build(d, true)
    }

    /// Validate the configuration, hash plain passwords and bind now.
    pub fn new(cfg: DashboardConfig) -> Result<DashboardPlugin, String> {
        if cfg.users.is_empty() && cfg.api_tokens.is_empty() {
            return Err("dashboard: add at least one [[dashboard.users]] entry".into());
        }
        Self::build(cfg, false)
    }

    fn build(cfg: DashboardConfig, api_only: bool) -> Result<DashboardPlugin, String> {
        let what = if api_only { "api" } else { "dashboard" };
        let mut users = HashMap::new();
        for u in &cfg.users {
            let cred = match (&u.password_hash, &u.password) {
                (Some(h), _) => ScramCred::parse(h).map_err(|e| format!("dashboard user '{}': {e}", u.username))?,
                (None, Some(p)) => {
                    if p.len() < 8 {
                        return Err(format!("dashboard user '{}': password must be at least 8 characters", u.username));
                    }
                    warn!(user = %u.username, "dashboard: plain-text password in config; use password_hash (indimqd --password-hash)");
                    ScramCred::new(p, 4096)
                }
                (None, None) => return Err(format!("dashboard user '{}': set password_hash", u.username)),
            };
            if users.insert(u.username.clone(), User { cred, role: u.role, from_config: true }).is_some() {
                return Err(format!("dashboard: duplicate user '{}'", u.username));
            }
        }
        let mut tokens = Vec::new();
        for t in &cfg.api_tokens {
            let hash = match (&t.token_sha256, &t.token) {
                (Some(h), _) => {
                    let h = h.trim().to_ascii_lowercase();
                    if h.len() != 64 || !h.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(format!("{what} token '{}': token_sha256 must be 64 hex characters", t.name));
                    }
                    h
                }
                (None, Some(tok)) if tok.trim().len() >= 24 => token_sha256(tok),
                (None, Some(_)) => return Err(format!("{what} token '{}' must be at least 24 characters", t.name)),
                (None, None) => return Err(format!("{what} token '{}': set token_sha256 (indimqd --new-token)", t.name)),
            };
            let mut b = [0u8; 32];
            for (i, chunk) in hash.as_bytes().chunks(2).enumerate() {
                b[i] = u8::from_str_radix(std::str::from_utf8(chunk).unwrap(), 16).unwrap();
            }
            tokens.push((t.name.clone(), b, t.role));
        }
        let tls = match (&cfg.cert, &cfg.key) {
            (Some(c), Some(k)) => {
                Some(indimq_http::server_tls(c, k, cfg.client_ca.as_deref(), cfg.client_ca.is_some()).map_err(|e| format!("{what} TLS: {e}"))?)
            }
            (None, None) if cfg.client_ca.is_some() => return Err(format!("{what}.client_ca needs cert and key")),
            (None, None) => None,
            _ => return Err(format!("{what} TLS needs both cert and key")),
        };
        let std = std::net::TcpListener::bind(cfg.bind).map_err(|e| format!("{what} on {}: {e}", cfg.bind))?;
        let addr = std.local_addr().map_err(|e| e.to_string())?;
        let inner = Inner {
            cfg,
            api_only,
            tokens,
            users: Mutex::new(users),
            tls,
            broker: OnceLock::new(),
            auth: None,
            sparkplug: None,
            rules: None,
            logs: None,
            sessions: Mutex::default(),
            login_failures: Mutex::default(),
            samples: Mutex::default(),
            history: Mutex::default(),
            runtime: None,
            addr: OnceLock::new(),
            next_sampler: 1.into(),
        };
        let _ = inner.addr.set(addr);
        Ok(DashboardPlugin { inner: Arc::new(inner), std: Mutex::new(Some(std)) })
    }

    /// Show and edit ACL rules from this auth store.
    pub fn with_auth(mut self, store: Arc<AuthStore>) -> Self {
        Arc::get_mut(&mut self.inner).expect("configure before start").auth = Some(store);
        self
    }

    /// Allow editing listeners and the cluster.
    pub fn with_runtime(mut self, rt: Arc<Runtime>) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("configure before start");
        // Logins edited in the dashboard replace [[dashboard.users]].
        if let Some(saved) = rt.dashboard_users() {
            let mut m = HashMap::new();
            for v in saved {
                let (Some(u), Some(h)) = (v["username"].as_str(), v["password_hash"].as_str()) else { continue };
                if let Ok(cred) = ScramCred::parse(h) {
                    let role = if v["role"] == "admin" { Role::Admin } else { Role::Viewer };
                    m.insert(u.to_string(), User { cred, role, from_config: false });
                }
            }
            if m.values().any(|u| u.role == Role::Admin) {
                warn!("dashboard logins come from runtime.json (edited in the dashboard), not [[dashboard.users]]");
                *inner.users.lock().unwrap() = m;
            }
        }
        inner.runtime = Some(rt);
        self
    }

    /// Show Sparkplug edge node state.
    /// Show the log viewer and change the log filter.
    pub fn with_logs(mut self, logs: Arc<dyn indimq_config::LogControl>) -> Self {
        Arc::get_mut(&mut self.inner).expect("configure before start").logs = Some(logs);
        self
    }

    /// Show and edit rules and connectors.
    #[cfg(feature = "rules")]
    pub fn with_rules(mut self, engine: Rules) -> Self {
        Arc::get_mut(&mut self.inner).expect("configure before start").rules = Some(engine);
        self
    }

    #[cfg(feature = "sparkplug")]
    pub fn with_sparkplug(mut self, sp: Sparkplug) -> Self {
        Arc::get_mut(&mut self.inner).expect("configure before start").sparkplug = Some(sp);
        self
    }

    pub fn local_addr(&self) -> SocketAddr {
        *self.inner.addr.get().unwrap()
    }

    pub fn handle(&self) -> DashboardHandle {
        DashboardHandle(self.inner.clone())
    }
}

impl Hook for DashboardPlugin {
    fn name(&self) -> &str {
        if self.inner.api_only {
            "api"
        } else {
            "dashboard"
        }
    }

    fn on_start(&self, broker: &BrokerHandle) {
        let _ = self.inner.broker.set(broker.downgrade());
        let Some(std) = self.std.lock().unwrap().take() else { return };
        let server = match HttpServer::from_std(std, self.inner.tls.clone()) {
            Ok(s) => s,
            Err(e) => return warn!("dashboard not started: {e}"),
        };
        let a = self.local_addr();
        let scheme = if server.is_tls() { "https" } else { "http" };
        let what = self.name().to_string();
        if self.inner.api_only {
            info!(url = %format!("{scheme}://{a}/api/"), "REST API listening");
        } else {
            info!(url = %format!("{scheme}://{a}/"), "dashboard listening");
        }
        if !a.ip().is_loopback() && !server.is_tls() {
            warn!("{what} is reachable from the network over plain HTTP: set {what}.cert and {what}.key");
        }
        let inner = self.inner.clone();
        tokio::spawn(server.serve(move |req| {
            let inner = inner.clone();
            async move { route(&inner, req).await }
        }));
        tokio::spawn(sampler(Arc::downgrade(&self.inner)));
    }
}

mod docs;
mod history;
pub use docs::OPENAPI_JSON;
mod admin_api;
#[cfg(feature = "rules")]
mod rules_api;
#[cfg(not(feature = "rules"))]
mod rules_api {
    use crate::{err, Inner, Request, Response};

    pub(crate) fn handle(_: &Inner, _: &str, _: &str, rest: &str, _: &Request) -> Option<Response> {
        let ours = rest == "rules" || rest.starts_with("rules/") || rest == "connectors" || rest.starts_with("connectors/");
        ours.then(|| err(404, "IndiMQ was built without the rule engine"))
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

async fn sampler(weak: std::sync::Weak<Inner>) {
    let Some(inner) = weak.upgrade() else { return };
    let secs = inner.cfg.sample_secs.max(1);
    let (path, days) = (inner.cfg.metrics_path.clone(), inner.cfg.metrics_days);
    drop(inner);
    // Opening and loading the file does blocking I/O.
    let h = tokio::task::spawn_blocking(move || history::History::new(path.as_deref(), days)).await.ok();
    match weak.upgrade() {
        Some(i) => *i.history.lock().unwrap() = h,
        None => return,
    }
    let mut tick = tokio::time::interval(Duration::from_secs(secs));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut prev: Option<Sample> = None;
    loop {
        tick.tick().await;
        let Some(inner) = weak.upgrade() else { return };
        let Some(b) = inner.broker.get().and_then(|w| w.upgrade()) else { return };
        let mut now = Sample { t: now_ms(), st: Snap::from(&b.stats()) };
        now.st.retained = now.st.retained.saturating_sub(b.system_retained()); // application data only, as on the Retained page
        {
            let mut s = inner.samples.lock().unwrap();
            s.push_back(now);
            while s.len() > 2 {
                s.pop_front();
            }
        }
        if let Some(a) = prev.replace(now) {
            let d = |x: u64, y: u64| y.saturating_sub(x);
            let p = history::Point {
                t: now.t,
                span: now.t.saturating_sub(a.t),
                connected: now.st.connected,
                connected_max: now.st.connected.max(a.st.connected),
                sessions: now.st.sessions as u64,
                subscriptions: now.st.subscriptions as u64,
                retained: now.st.retained as u64,
                msgs_in: d(a.st.msgs_in, now.st.msgs_in),
                msgs_out: d(a.st.msgs_out, now.st.msgs_out),
                bytes_in: d(a.st.bytes_in, now.st.bytes_in),
                bytes_out: d(a.st.bytes_out, now.st.bytes_out),
                dropped: d(a.st.dropped, now.st.dropped),
                drops: std::array::from_fn(|i| d(a.st.drops[i], now.st.drops[i])),
            };
            let inner2 = inner.clone();
            // redb commits block briefly.
            let _ = tokio::task::spawn_blocking(move || {
                if let Some(h) = inner2.history.lock().unwrap().as_mut() {
                    h.push(p);
                }
            })
            .await;
        }
    }
}

// ------------------------------------------------------------------ auth

fn random_token() -> String {
    let mut b = [0u8; 32];
    getrandom::fill(&mut b).expect("OS random source");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

struct Caller {
    name: String,
    role: Role,
}

fn token_caller(inner: &Inner, token: &str, name: Option<&str>) -> Option<Caller> {
    use sha2::Digest;
    let h: [u8; 32] = sha2::Sha256::digest(token.trim().as_bytes()).into();
    inner.tokens.iter().find(|(n, th, _)| ct_eq(th, &h) && name.is_none_or(|x| x == n)).map(|(n, _, role)| Caller { name: n.clone(), role: *role })
}

fn caller(inner: &Inner, req: &Request) -> Option<Caller> {
    let auth = req.header("authorization").map(str::trim);
    if let Some(t) = auth.and_then(|v| v.strip_prefix("Bearer ")) {
        return token_caller(inner, t, None);
    }
    // HTTP Basic: token name as user, token as password (curl -u name:token).
    if let Some(b) = auth.and_then(|v| v.strip_prefix("Basic ")) {
        let decoded = B64.decode(b.trim()).ok()?;
        let (n, t) = std::str::from_utf8(&decoded).ok()?.split_once(':')?;
        return token_caller(inner, t, Some(n));
    }
    if inner.api_only {
        return None; // no logins, no cookies
    }
    let sid = req.cookie(COOKIE)?;
    let mut s = inner.sessions.lock().unwrap();
    let now = Instant::now();
    s.retain(|_, v| v.expires > now);
    s.get(sid).map(|v| Caller { name: v.username.clone(), role: v.role })
}

const COOKIE: &str = "indimq_sid";

fn throttled(inner: &Inner, ip: IpAddr) -> bool {
    let mut f = inner.login_failures.lock().unwrap();
    f.retain(|_, (t, _)| t.elapsed() < Duration::from_secs(300));
    f.get(&ip).is_some_and(|(_, n)| *n >= 10)
}

fn login(inner: &Inner, req: &Request) -> Response {
    let ip = req.peer.ip();
    if throttled(inner, ip) {
        return err(429, "too many failed logins; try again in a few minutes");
    }
    let v: Value = serde_json::from_slice(&req.body).unwrap_or_default();
    let (Some(u), Some(p)) = (v["username"].as_str(), v["password"].as_str()) else {
        return err(400, "username and password are required");
    };
    // Same work for unknown users, so timing does not reveal names.
    let ok = match inner.users.lock().unwrap().get(u) {
        Some(user) => user.cred.verify_password(p.as_bytes()).then_some(user.role),
        None => {
            let _ = ScramCred::derive(p.as_bytes(), &random_bytes::<16>(), 4096);
            None
        }
    };
    let Some(role) = ok else {
        let mut f = inner.login_failures.lock().unwrap();
        let e = f.entry(ip).or_insert((Instant::now(), 0));
        e.1 += 1;
        warn!(user = %u, %ip, "dashboard login failed");
        return err(401, "wrong username or password");
    };
    inner.login_failures.lock().unwrap().remove(&ip);
    let sid = random_token();
    let ttl = Duration::from_secs(inner.cfg.session_minutes.max(1) * 60);
    inner.sessions.lock().unwrap().insert(sid.clone(), Session { username: u.into(), role, expires: Instant::now() + ttl });
    info!(user = %u, %ip, "dashboard login");
    let secure = if req.tls { "; Secure" } else { "" };
    let cookie = format!("{COOKIE}={sid}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{secure}", ttl.as_secs());
    Response::json(200, json!({ "username": u, "role": role_str(role) }).to_string()).header("Set-Cookie", &cookie)
}

pub(crate) fn role_str(r: Role) -> &'static str {
    match r {
        Role::Admin => "admin",
        Role::Viewer => "viewer",
    }
}

fn err(status: u16, msg: &str) -> Response {
    Response::json(status, json!({ "error": msg }).to_string())
}

fn ok(v: Value) -> Response {
    Response::json(200, v.to_string())
}

#[cfg(feature = "ui")]
const CSP: &str = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

async fn route(inner: &Arc<Inner>, req: Request) -> Response {
    let path = req.route().to_string();
    let m = req.method.as_str();
    #[cfg(feature = "ui")]
    if !inner.api_only && m == "GET" && (path == "/" || path == "/index.html") {
        return Response::new(
            200,
            Some("text/html; charset=utf-8"),
            &[("Content-Security-Policy", CSP), ("X-Frame-Options", "DENY"), ("Referrer-Policy", "no-referrer")],
            UI_HTML,
        );
    }
    if let Some(r) = docs::serve(m, &path) {
        return r;
    }
    let Some(rest) = path.strip_prefix("/api/") else { return err(404, "not found") };
    let rest = rest.to_string();
    let writes = m != "GET";
    if writes && req.header("x-requested-with") != Some("indimq") && req.header("authorization").is_none() {
        return err(403, "missing X-Requested-With: indimq");
    }
    if rest == "login" && m == "POST" && !inner.api_only {
        return login(inner, &req);
    }
    let Some(who) = caller(inner, &req) else { return err(401, "login required") };
    if inner.api_only && (rest == "logout" || rest.starts_with("dashboard/") || rest == "me/password") {
        return err(404, "not part of the REST API (dashboard only)");
    }
    if rest == "logout" && m == "POST" {
        if let Some(sid) = req.cookie(COOKIE) {
            inner.sessions.lock().unwrap().remove(sid);
        }
        return Response::empty(204).header("Set-Cookie", &format!("{COOKIE}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0"));
    }
    // Dry-running a rule changes nothing, and anyone may change their own
    // password.
    if writes && who.role != Role::Admin && rest != "rules/test" && rest != "me/password" {
        return err(403, "read-only user");
    }
    if let Some(r) = rules_api::handle(inner, &who.name, m, &rest, &req) {
        return r;
    }
    if let Some(r) = admin_api::handle(inner, &who, m, &rest, &req).await {
        return r;
    }
    let Some(b) = inner.broker.get().and_then(|w| w.upgrade()) else { return err(503, "broker stopping") };
    match (m, rest.as_str()) {
        ("GET", "me") => ok(json!({ "username": who.name, "role": role_str(who.role) })),
        ("GET", "overview") => ok(overview(inner, &b)),
        ("GET", "metrics") => metrics(inner, &req),
        ("GET", "drops") => ok(drops(inner, &b)),
        ("GET", "clients") => ok(clients(&b, &req)),
        ("GET", r) if r.starts_with("clients/") => match b.client(&percent_decode(&r["clients/".len()..])) {
            Some((c, subs)) => ok(client_detail(&c, &subs)),
            None => err(404, "no such client"),
        },
        ("DELETE", r) if r.starts_with("clients/") => {
            let id = percent_decode(&r["clients/".len()..]);
            if b.kick(&id) {
                ok(json!({ "kicked": id }))
            } else {
                err(404, "client is not connected")
            }
        }
        ("GET", "subscriptions") => ok(subscriptions(&b, &req)),
        ("GET", "retained") => {
            let f = req.query("filter").unwrap_or_else(|| "#".into());
            if !indimq::codec::valid_filter(&f) {
                return err(400, "invalid topic filter");
            }
            let limit = req.query("limit").and_then(|v| v.parse().ok()).unwrap_or(200usize).min(2000);
            let items: Vec<Value> = b.retained(&f, limit).iter().map(|m| render(m, inner.cfg.max_payload_bytes)).collect();
            ok(json!({ "filter": f, "items": items }))
        }
        ("DELETE", "retained") => match req.query("topic") {
            Some(t) if b.delete_retained(&t) => ok(json!({ "deleted": t })),
            _ => err(404, "no retained message on that topic"),
        },
        ("POST", "publish") => publish(&b, &who, &req),
        ("GET", "live") => live(inner, &b, &req).await,
        ("GET", "bans") => ok(
            json!({ "items": b.bans().iter().map(|x| json!({ "target": x.target.to_string(), "reason": x.reason, "seconds_left": x.remaining.map(|d| d.as_secs()) })).collect::<Vec<_>>() }),
        ),
        ("POST", "bans") => {
            let v: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            match ban_target(v["kind"].as_str().unwrap_or(""), v["value"].as_str().unwrap_or("")) {
                Ok(t) => {
                    b.ban(t.clone(), v["seconds"].as_u64().map(Duration::from_secs), v["reason"].as_str().unwrap_or("dashboard"));
                    ok(json!({ "banned": t.to_string() }))
                }
                Err(e) => err(400, &e),
            }
        }
        ("DELETE", "bans") => match ban_target(&req.query("kind").unwrap_or_default(), &req.query("value").unwrap_or_default()) {
            Ok(t) if b.unban(&t) => ok(json!({ "unbanned": t.to_string() })),
            Ok(_) => err(404, "no such ban"),
            Err(e) => err(400, &e),
        },
        ("GET", "acl") => match &inner.auth {
            Some(st) => ok(json!({ "users": st.users(), "rules": st.rules(), "default": st.default_permission() })),
            None => err(404, "auth plugin not enabled"),
        },
        ("POST", "acl/rules") => match &inner.auth {
            Some(st) => {
                let mut obj: Map<String, Value> = serde_json::from_slice(&req.body).unwrap_or_default();
                let pos = obj.remove("position").and_then(|v| v.as_u64()).map(|v| v as usize);
                match serde_json::from_value::<AclRule>(Value::Object(obj)) {
                    Ok(rule) => match st.add_rule(rule, pos) {
                        Ok(id) => {
                            b.revalidate_subscriptions();
                            ok(json!({ "id": id }))
                        }
                        Err(e) => err(400, &e),
                    },
                    Err(e) => err(400, &format!("rule: {e}")),
                }
            }
            None => err(404, "auth plugin not enabled"),
        },
        ("DELETE", r) if r.starts_with("acl/rules/") => match &inner.auth {
            Some(st) if st.remove_rule(&percent_decode(&r["acl/rules/".len()..])) => {
                b.revalidate_subscriptions();
                ok(json!({ "removed": true }))
            }
            Some(_) => err(404, "no such rule"),
            None => err(404, "auth plugin not enabled"),
        },
        ("GET", "auth/users") => match &inner.auth {
            Some(st) => ok(json!({ "items": st.users(), "default": st.default_permission() })),
            None => err(404, "auth plugin not enabled"),
        },
        ("POST", "auth/users") => match &inner.auth {
            Some(st) => {
                let v: Value = serde_json::from_slice(&req.body).unwrap_or_default();
                let u = v["username"].as_str().unwrap_or("").trim();
                let p = v["password"].as_str().unwrap_or("");
                if p.len() < 8 {
                    return err(400, "password must be at least 8 characters");
                }
                if u.chars().any(|c| c.is_control() || c == '+' || c == '#' || c == '/') {
                    return err(400, "username must not contain control characters, '+', '#' or '/'");
                }
                match st.upsert_user(u, p, v["superuser"].as_bool().unwrap_or(false)) {
                    Ok(()) => {
                        info!(by = %who.name, user = %u, "dashboard: MQTT user saved");
                        ok(json!({ "saved": u }))
                    }
                    Err(e) => err(400, &e),
                }
            }
            None => err(404, "auth plugin not enabled"),
        },
        ("PATCH", r) if r.starts_with("auth/users/") => match &inner.auth {
            Some(st) => {
                let v: Value = serde_json::from_slice(&req.body).unwrap_or_default();
                let Some(su) = v["superuser"].as_bool() else { return err(400, "superuser (true/false) is required") };
                if st.set_superuser(&percent_decode(&r["auth/users/".len()..]), su) {
                    b.revalidate_subscriptions();
                    ok(json!({ "superuser": su }))
                } else {
                    err(404, "no such user")
                }
            }
            None => err(404, "auth plugin not enabled"),
        },
        ("DELETE", r) if r.starts_with("auth/users/") => match &inner.auth {
            Some(st) if st.remove_user(&percent_decode(&r["auth/users/".len()..])) => ok(json!({ "removed": true })),
            Some(_) => err(404, "no such user"),
            None => err(404, "auth plugin not enabled"),
        },
        ("GET", "listeners") => ok(listeners_full(inner, &b)),
        ("POST", "listeners") => match &inner.runtime {
            Some(rt) => match serde_json::from_slice::<ListenerSpec>(&req.body) {
                Ok(spec) => match rt.upsert_listener(&b, spec, None).await {
                    Ok(a) => ok(json!({ "address": a.map(|a| a.to_string()), "running": a.is_some(), "saved": rt.path().is_some() })),
                    Err(e) => err(400, &e),
                },
                Err(e) => err(400, &format!("listener: {e}")),
            },
            None => err(404, "listener editing is not enabled"),
        },
        ("PUT", r) if r.starts_with("listeners/") => match &inner.runtime {
            Some(rt) => match serde_json::from_slice::<ListenerSpec>(&req.body) {
                Ok(spec) => match rt.upsert_listener(&b, spec, Some(&percent_decode(&r["listeners/".len()..]))).await {
                    Ok(a) => ok(json!({ "address": a.map(|a| a.to_string()), "running": a.is_some(), "saved": rt.path().is_some() })),
                    Err(e) => err(400, &e),
                },
                Err(e) => err(400, &format!("listener: {e}")),
            },
            None => err(404, "listener editing is not enabled"),
        },
        ("POST", r) if r.starts_with("listeners/") && (r.ends_with("/enable") || r.ends_with("/disable")) => match &inner.runtime {
            Some(rt) => {
                let (name, on) = match r.strip_suffix("/enable") {
                    Some(n) => (n, true),
                    None => (r.strip_suffix("/disable").unwrap_or(r), false),
                };
                let kick = req.query("disconnect").is_some_and(|v| v == "1" || v == "true");
                match rt.set_listener_enabled(&b, &percent_decode(&name["listeners/".len()..]), on, kick).await {
                    Ok(a) => {
                        info!(by = %who.name, listener = %&name["listeners/".len()..], enabled = on, "dashboard: listener toggled");
                        ok(json!({ "enabled": on, "address": a.map(|a| a.to_string()) }))
                    }
                    Err(e) => err(400, &e),
                }
            }
            None => err(404, "listener editing is not enabled"),
        },
        ("DELETE", r) if r.starts_with("listeners/") => match &inner.runtime {
            Some(rt) => {
                let kick = req.query("disconnect").is_some_and(|v| v == "1" || v == "true");
                match rt.remove_listener(&b, &percent_decode(&r["listeners/".len()..]), kick).await {
                    Ok(()) => ok(json!({ "removed": true })),
                    Err(e) => err(404, &e),
                }
            }
            None => err(404, "listener editing is not enabled"),
        },
        ("GET", "cluster") => ok(cluster_full(inner, &b)),
        ("POST", "cluster/peers") => match &inner.runtime {
            Some(rt) => {
                let v: Value = serde_json::from_slice(&req.body).unwrap_or_default();
                match rt.add_peer(&b, v["address"].as_str().unwrap_or("").trim()).await {
                    Ok(()) => ok(json!({ "added": true })),
                    Err(e) => err(400, &e),
                }
            }
            None => err(404, "cluster editing is not enabled"),
        },
        ("DELETE", "cluster/peers") => match &inner.runtime {
            Some(rt) => match rt.remove_peer(&b, &req.query("address").unwrap_or_default()).await {
                Ok(()) => ok(json!({ "removed": true })),
                Err(e) => err(404, &e),
            },
            None => err(404, "cluster editing is not enabled"),
        },
        ("PUT", "cluster") => match &inner.runtime {
            Some(rt) => {
                let v: Value = serde_json::from_slice(&req.body).unwrap_or_default();
                let spec = if v["enabled"].as_bool() == Some(false) {
                    None
                } else {
                    let mut obj = v.as_object().cloned().unwrap_or_default();
                    obj.remove("enabled");
                    obj.entry("secret").or_insert(json!(""));
                    match serde_json::from_value::<ClusterSpec>(Value::Object(obj)) {
                        Ok(c) => Some(c),
                        Err(e) => return err(400, &format!("cluster: {e}")),
                    }
                };
                match rt.set_cluster(spec).await {
                    Ok(()) => ok(json!({ "saved": rt.path().is_some(), "restart_required": rt.restart_pending() })),
                    Err(e) => err(400, &e),
                }
            }
            None => err(404, "cluster editing is not enabled"),
        },
        #[cfg(feature = "sparkplug")]
        ("GET", "sparkplug") => match &inner.sparkplug {
            Some(sp) => ok(sp.snapshot()),
            None => err(404, "sparkplug plugin not enabled"),
        },
        #[cfg(not(feature = "sparkplug"))]
        ("GET", "sparkplug") => err(404, "IndiMQ was built without Sparkplug B"),
        _ => err(404, "not found"),
    }
}

fn ban_target(kind: &str, value: &str) -> Result<BanTarget, String> {
    if value.is_empty() {
        return Err("value is required".into());
    }
    Ok(match kind {
        "client_id" => BanTarget::ClientId(value.into()),
        "username" => BanTarget::Username(value.into()),
        "ip" => BanTarget::Ip(value.parse().map_err(|_| format!("'{value}' is not an IP address"))?),
        _ => return Err("kind must be client_id, username or ip".into()),
    })
}

fn listeners(b: &BrokerHandle) -> Vec<Value> {
    b.listeners()
        .into_iter()
        .map(|l| json!({ "name": l.name, "scheme": l.scheme, "address": l.address, "connections": l.connections, "max_connections": l.max_connections, "proxy_protocol": l.proxy_protocol }))
        .collect()
}

fn cluster(b: &BrokerHandle) -> Value {
    json!({
        "node": b.node_name(),
        "peers": b.cluster_peers().iter().map(|p| json!({ "address": p.address, "node": p.node, "connected": p.connected, "routes": p.routes, "forwarded": p.forwarded, "dropped": p.dropped, "queued": p.queued })).collect::<Vec<_>>(),
    })
}

fn listeners_full(inner: &Inner, b: &BrokerHandle) -> Value {
    let live = listeners(b);
    let specs: Vec<Value> = match &inner.runtime {
        Some(rt) => rt
            .listeners()
            .into_iter()
            .map(|s| {
                let mut v = serde_json::to_value(&s).unwrap_or_default();
                let running = live.iter().find(|l| l["name"] == v["name"]).cloned();
                v["running"] = json!(running.is_some());
                v["enabled"] = json!(s.enabled);
                v["live"] = running.unwrap_or(Value::Null);
                v
            })
            .collect(),
        None => Vec::new(),
    };
    json!({
        "items": live,
        "specs": specs,
        "editable": inner.runtime.is_some(),
        "saved_to": inner.runtime.as_ref().and_then(|r| r.path()).map(|p| p.display().to_string()),
    })
}

fn masked(c: Option<ClusterSpec>) -> Value {
    match c {
        Some(c) => {
            let mut v = serde_json::to_value(&c).unwrap_or_default();
            v["secret"] = json!(if c.secret.is_empty() { "" } else { "********" });
            v
        }
        None => Value::Null,
    }
}

fn cluster_full(inner: &Inner, b: &BrokerHandle) -> Value {
    let mut v = cluster(b);
    v["running"] = json!(b.node_name().is_some());
    if let Some(rt) = &inner.runtime {
        v["editable"] = json!(true);
        v["settings"] = masked(rt.cluster_saved());
        v["running_settings"] = masked(rt.cluster_running());
        v["restart_required"] = json!(rt.restart_pending());
        v["saved_to"] = json!(rt.path().map(|p| p.display().to_string()));
    } else {
        v["editable"] = json!(false);
    }
    v
}

fn ts(ms: u64) -> Value {
    if ms == 0 {
        Value::Null
    } else {
        json!(ms)
    }
}

fn client_row(c: &indimq::ClientSummary) -> Value {
    json!({
        "client_id": c.client_id, "username": c.username, "connected": c.connected, "protocol": c.protocol,
        "listener": c.listener, "peer": c.peer, "subscriptions": c.subscriptions, "subscriptions_count": c.subscriptions.len(), "queued": c.queued,
        "session_expiry": if c.session_expiry == u32::MAX { Value::Null } else { json!(c.session_expiry) },
        "keep_alive": c.keep_alive, "clean_start": c.clean_start,
        "msgs_in": c.msgs_in, "msgs_out": c.msgs_out, "bytes_in": c.bytes_in, "bytes_out": c.bytes_out, "dropped": c.dropped,
        "created_at": ts(c.created_at), "connected_at": ts(c.connected_at), "disconnected_at": ts(c.disconnected_at),
        "inflight": c.inflight, "inflight_max": c.inflight_max, "pending": c.pending, "max_queued": c.max_queued,
        "awaiting_rel": c.awaiting_rel, "receive_maximum": c.receive_maximum,
    })
}

fn client_detail(c: &indimq::ClientSummary, subs: &[indimq::SubscriptionInfo]) -> Value {
    let mut v = client_row(c);
    v["subscription_details"] = json!(subs
        .iter()
        .map(|s| json!({
            "filter": s.filter, "qos": s.qos as u8, "no_local": s.no_local, "retain_as_published": s.retain_as_published,
            "retain_handling": s.retain_handling, "subscription_id": s.subscription_id, "shared": s.filter.starts_with("$share/"),
        }))
        .collect::<Vec<_>>());
    v["now"] = json!(now_ms());
    v
}

/// Per-second rates between two samples.
fn rates(a: &Sample, b: &Sample) -> Value {
    let dt = ((b.t.saturating_sub(a.t)) as f64 / 1000.0).max(0.001);
    let r = |x: u64, y: u64| (y.saturating_sub(x) as f64 / dt).round();
    json!({
        "msgs_in": r(a.st.msgs_in, b.st.msgs_in), "msgs_out": r(a.st.msgs_out, b.st.msgs_out),
        "bytes_in": r(a.st.bytes_in, b.st.bytes_in), "bytes_out": r(a.st.bytes_out, b.st.bytes_out),
        "dropped": r(a.st.dropped, b.st.dropped),
        "no_subscribers": r(a.st.drops[0], b.st.drops[0]),
        "drops": indimq::DropReason::ALL.iter().enumerate().map(|(i, k)| (k.name().to_string(), json!(r(a.st.drops[i], b.st.drops[i])))).collect::<serde_json::Map<_, _>>(),
    })
}

/// What each drop reason means and what to do about it.
fn drop_info(r: indimq::DropReason) -> (&'static str, &'static str, &'static str) {
    use indimq::DropReason as D;
    match r {
        D::NoSubscribers => (
            "No subscribers",
            "Published to a topic no client subscribes to. Normal for telemetry nobody reads yet; not counted as dropped.",
            "Subscribe to the topic, or ignore.",
        ),
        D::QueueFull => (
            "Queue full",
            "A subscriber's queue was full, so newer messages for it were discarded.",
            "Find the slow client below. Raise Max queued messages in MQTT settings, or make the client read faster.",
        ),
        D::Offline => (
            "Subscriber offline",
            "The subscriber was disconnected: QoS 0 messages and sessions that do not persist are not queued.",
            "Have the subscriber use QoS 1 and a persistent session, so messages wait for it while it is away.",
        ),
        D::Expired => (
            "Expired",
            "The MQTT 5 Message Expiry Interval passed before the message could be delivered.",
            "Raise the publisher's expiry, or make the subscriber keep up.",
        ),
        D::TooLarge => (
            "Too large for subscriber",
            "Bigger than the Maximum Packet Size the subscriber accepts.",
            "Raise the subscriber's maximum packet size or send smaller payloads.",
        ),
        D::NotAuthorized => (
            "Not authorized",
            "The publish was refused by the authorization rules, or it went to a reserved $ topic.",
            "Check the Authorization rules for the publisher's username or client id.",
        ),
        D::Plugin => (
            "Rejected by a plugin",
            "A plugin discarded the message, for example a Sparkplug payload that failed validation.",
            "Check the plugin's events topic and logs.",
        ),
        D::ClusterBuffer => (
            "Cluster link full",
            "A peer's link buffer was full (peer down or slow), so the copy for that node was discarded.",
            "Check the Cluster page. If links drop often, raise the cluster buffer in the configuration file.",
        ),
        D::RetainedFull => (
            "Retained store full",
            "The retained store was full, so the message was delivered but not kept.",
            "Raise Max retained messages in MQTT settings, or delete retained topics you no longer need.",
        ),
        _ => ("Other", "", ""),
    }
}

/// `GET /api/drops`: totals and current rate per reason, and where they happen.
fn drops(inner: &Inner, b: &BrokerHandle) -> Value {
    let st = b.stats();
    let s = inner.samples.lock().unwrap();
    let rate = |i: usize| match (s.len() >= 2).then(|| (s[s.len() - 2], s[s.len() - 1])) {
        Some((a, z)) => (z.st.drops[i].saturating_sub(a.st.drops[i]) as f64 / ((z.t.saturating_sub(a.t)) as f64 / 1000.0).max(0.001) * 100.0).round() / 100.0,
        None => 0.0,
    };
    let reasons: Vec<Value> = indimq::DropReason::ALL
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let (label, about, fix) = drop_info(*r);
            json!({ "reason": r.name(), "label": label, "about": about, "fix": fix, "total": st.drops[i], "rate": rate(i), "counts_as_dropped": r.counts_as_dropped() })
        })
        .collect();
    let mut cl: Vec<_> = b.clients().into_iter().filter(|c| c.dropped > 0).collect();
    cl.sort_by_key(|c| std::cmp::Reverse(c.dropped));
    cl.truncate(10);
    json!({
        "dropped": st.dropped,
        "msgs_in": st.msgs_in,
        "reasons": reasons,
        "clients": cl.iter().map(|c| json!({ "client_id": c.client_id, "username": c.username, "connected": c.connected, "dropped": c.dropped, "pending": c.pending, "max_queued": c.max_queued, "inflight": c.inflight, "inflight_max": c.inflight_max })).collect::<Vec<_>>(),
        "peers": b.cluster_peers().iter().filter(|p| p.dropped > 0).map(|p| json!({ "address": p.address, "node": p.node, "dropped": p.dropped, "queued": p.queued, "connected": p.connected })).collect::<Vec<_>>(),
    })
}

fn overview(inner: &Inner, b: &BrokerHandle) -> Value {
    let st = b.stats();
    let sys_retained = b.system_retained();
    let s = inner.samples.lock().unwrap();
    let mut now = Sample { t: now_ms(), st: Snap::from(&st) };
    now.st.retained = now.st.retained.saturating_sub(sys_retained);
    let rate = match s.back() {
        Some(last) if now.t > last.t + 200 => rates(last, &now),
        _ => match (s.len() >= 2).then(|| (s[s.len() - 2], s[s.len() - 1])) {
            Some((a, z)) => rates(&a, &z),
            None => rates(&now, &now),
        },
    };
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "node": b.node_name(),
        "uptime_secs": st.uptime.as_secs(),
        "persistence": b.persistence_enabled(),
        "stats": {
            "connected": st.connected, "connections_total": st.connections_total, "sessions": st.sessions,
            "subscriptions": st.subscriptions, "retained": st.retained.saturating_sub(sys_retained), "retained_sys": sys_retained, "msgs_in": st.msgs_in, "msgs_out": st.msgs_out,
            "bytes_in": st.bytes_in, "bytes_out": st.bytes_out, "dropped": st.dropped, "delayed": st.delayed,
            "no_subscribers": st.drops_for(indimq::DropReason::NoSubscribers),
            "slow_subscribers": st.slow_subscribers, "refused_banned": st.refused_banned,
        },
        "rates": rate,
        "bans": b.bans().len(),
        "listeners": listeners(b),
        "cluster": cluster(b),
        "features": { "acl": inner.auth.is_some(), "sparkplug": inner.sparkplug.is_some(), "rules": inner.rules.is_some() },
        "tls": { "key_exchange": indimq::tls::key_exchange().as_str(), "pq_available": indimq::tls::PQ_AVAILABLE },
    })
}

/// `?range=1h|1d|3d|7d|15d|30d` (any `<n>m|h|d`), `&points=720`.
fn metrics(inner: &Inner, req: &Request) -> Response {
    let range = req.query("range").unwrap_or_else(|| "1h".into());
    let Some(ms) = history::parse_range(&range) else { return err(400, "range must look like 1h, 1d, 7d or 30d") };
    let max = req.query("points").and_then(|v| v.parse().ok()).unwrap_or(720usize);
    let now = now_ms();
    let h = inner.history.lock().unwrap();
    let mut v = match h.as_ref() {
        Some(h) => h.query(now, ms, max),
        None => json!({ "range_ms": ms, "from": now - ms.min(now), "to": now, "points": [] }),
    };
    v["range"] = json!(range);
    v["interval_secs"] = json!(inner.cfg.sample_secs);
    v["days_kept"] = json!(inner.cfg.metrics_days);
    v["stored"] = json!(inner.cfg.metrics_path.is_some());
    ok(v)
}

fn clients(b: &BrokerHandle, req: &Request) -> Value {
    let q = req.query("q").unwrap_or_default().to_lowercase();
    let only = req.query("connected").is_some_and(|v| v == "1" || v == "true");
    let offset = req.query("offset").and_then(|v| v.parse().ok()).unwrap_or(0usize);
    let limit = req.query("limit").and_then(|v| v.parse().ok()).unwrap_or(50usize).min(500);
    let mut all: Vec<_> = b
        .clients()
        .into_iter()
        .filter(|c| !c.client_id.starts_with('$'))
        .filter(|c| !only || c.connected)
        .filter(|c| {
            q.is_empty()
                || c.client_id.to_lowercase().contains(&q)
                || c.username.as_deref().is_some_and(|u| u.to_lowercase().contains(&q))
                || c.peer.as_deref().is_some_and(|p| p.contains(&q))
        })
        .collect();
    all.sort_by(|a, b| b.connected.cmp(&a.connected).then(a.client_id.cmp(&b.client_id)));
    let total = all.len();
    let items: Vec<Value> = all.into_iter().skip(offset).take(limit).map(|c| client_row(&c)).collect();
    json!({ "total": total, "offset": offset, "items": items })
}

fn subscriptions(b: &BrokerHandle, req: &Request) -> Value {
    let q = req.query("q").unwrap_or_default().to_lowercase();
    let limit = req.query("limit").and_then(|v| v.parse().ok()).unwrap_or(500usize).min(5000);
    let mut items = Vec::new();
    let mut total = 0usize;
    for c in b.clients().into_iter().filter(|c| !c.client_id.starts_with('$')) {
        for f in &c.subscriptions {
            if q.is_empty() || f.to_lowercase().contains(&q) || c.client_id.to_lowercase().contains(&q) {
                total += 1;
                if items.len() < limit {
                    items.push(json!({ "filter": f, "client_id": c.client_id, "connected": c.connected, "shared": f.starts_with("$share/") }));
                }
            }
        }
    }
    json!({ "total": total, "items": items })
}

fn render(m: &Message, max: usize) -> Value {
    let p = &m.payload[..m.payload.len().min(max)];
    let (payload, encoding) = match std::str::from_utf8(p) {
        Ok(s) if !s.chars().any(|c| c.is_control() && c != '\n' && c != '\t' && c != '\r') => (s.to_string(), "utf8"),
        _ => (B64.encode(p), "base64"),
    };
    let age = m.timestamp.elapsed().map(|d| d.as_secs()).unwrap_or(0);
    json!({
        "topic": &*m.topic, "qos": m.qos as u8, "retain": m.retain, "from": &*m.from, "size": m.payload.len(),
        "payload": payload, "encoding": encoding, "truncated": m.payload.len() > max, "age_secs": age,
        "ts": m.timestamp.duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0),
        "content_type": m.props.as_ref().and_then(|p| p.content_type.as_deref()),
        "user_properties": m.props.as_ref().map(|p| p.user_properties.iter().map(|(k, v)| json!([&**k, &**v])).collect::<Vec<_>>()).unwrap_or_default(),
    })
}

fn publish(b: &BrokerHandle, who: &Caller, req: &Request) -> Response {
    let v: Value = serde_json::from_slice(&req.body).unwrap_or_default();
    let topic = v["topic"].as_str().unwrap_or("");
    if !indimq::codec::valid_topic(topic) {
        return err(400, "invalid topic");
    }
    let Ok(qos) = QoS::from_u8(v["qos"].as_u64().unwrap_or(0) as u8) else { return err(400, "qos must be 0, 1 or 2") };
    let retain = v["retain"].as_bool().unwrap_or(false);
    let payload = v["payload"].as_str().unwrap_or("").to_string();
    let from = ClientInfo::internal("$dashboard");
    let props = indimq::Properties { user_properties: vec![("published-by".into(), format!("dashboard:{}", who.name).into())], ..Default::default() };
    if b.publish_as(&from, Message::new(topic, payload.into_bytes(), qos, retain, from.client_id.clone()).with_props(props)) {
        ok(json!({ "published": true, "topic": topic }))
    } else {
        err(403, "publish was rejected by a plugin")
    }
}

/// Subscribe for a short window and return what arrived (the UI calls it in
/// a loop for a live view).
async fn live(inner: &Inner, b: &BrokerHandle, req: &Request) -> Response {
    let f = req.query("filter").unwrap_or_else(|| "#".into());
    if !indimq::codec::valid_filter(&f) {
        return err(400, "invalid topic filter");
    }
    let max = req.query("max").and_then(|v| v.parse().ok()).unwrap_or(50usize).min(inner.cfg.max_sample_messages);
    let ms = req.query("ms").and_then(|v| v.parse().ok()).unwrap_or(3000u64).min(inner.cfg.max_sample_ms);
    let id = format!("$dashboard-{}", inner.next_sampler.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    let mut c = b.local_client(&id);
    c.subscribe_with(&f, SubOptions { retain_handling: 2, ..Default::default() });
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
    while out.len() < max {
        match tokio::time::timeout_at(deadline, c.recv()).await {
            Ok(Some(m)) => out.push(render(&m, inner.cfg.max_payload_bytes)),
            _ => break,
        }
    }
    ok(json!({ "filter": f, "window_ms": ms, "items": out }))
}
