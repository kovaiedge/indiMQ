//! indimqd: the IndiMQ broker daemon. A thin wrapper: config file, logging,
//! signals. Everything else lives in the `indimq` library and plugins.

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::{path::PathBuf, process::ExitCode, sync::Arc, time::Duration};

use indimq::{
    AuthFailureConfig, AutoSubscribe, Broker, Config, DelayedConfig, FlappingConfig, ListenerConfig, ProtectionConfig, Redirect, RewriteAction, RewriteRule,
    SlowAction, SlowSubscriberConfig, StoreConfig, SubOptions,
};
use indimq_auth::{AuthConfig, AuthPlugin};
mod env;
mod logs;

use indimq_config::{ClusterSpec, ConnectorList, ListenerSpec, RuleList, Runtime, RuntimeFile};
#[cfg(feature = "api")]
use indimq_dashboard::DashboardPlugin;
#[cfg(feature = "mcp")]
use indimq_mcp::McpPlugin;
#[cfg(feature = "mqttsn")]
use indimq_mqttsn::MqttSnGateway;
#[cfg(feature = "rules")]
use indimq_rules::RuleEngine;
#[cfg(feature = "sparkplug")]
use indimq_sparkplug::SparkplugPlugin;
use serde::Deserialize;
use tracing::{error, info, warn};

/// A config section for a feature this build of indimqd leaves out. It still
/// parses, so the error can name the missing cargo feature.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
#[allow(dead_code)]
struct Absent(serde_json::Value);

#[cfg(feature = "sparkplug")]
type SparkplugSection = indimq_sparkplug::SparkplugConfig;
#[cfg(not(feature = "sparkplug"))]
type SparkplugSection = Absent;
#[cfg(feature = "mcp")]
type McpSection = indimq_mcp::McpConfig;
#[cfg(not(feature = "mcp"))]
type McpSection = Absent;
#[cfg(feature = "mqttsn")]
type MqttSnSection = indimq_mqttsn::MqttSnConfig;
#[cfg(not(feature = "mqttsn"))]
type MqttSnSection = Absent;
#[cfg(feature = "dashboard")]
type DashboardSection = indimq_dashboard::DashboardConfig;
#[cfg(not(feature = "dashboard"))]
type DashboardSection = Absent;
#[cfg(feature = "api")]
type ApiSection = indimq_dashboard::ApiConfig;
#[cfg(not(feature = "api"))]
type ApiSection = Absent;

/// Cargo features this binary was built with (`indimqd --version`).
const FEATURES: &[(&str, bool)] = &[
    ("tls", cfg!(feature = "tls")),
    ("ws", cfg!(feature = "ws")),
    ("quic", cfg!(feature = "quic")),
    ("pq", cfg!(feature = "pq")),
    ("persist", cfg!(feature = "persist")),
    ("api", cfg!(feature = "api")),
    ("dashboard", cfg!(feature = "dashboard")),
    ("mcp", cfg!(feature = "mcp")),
    ("rules", cfg!(feature = "rules")),
    ("sparkplug", cfg!(feature = "sparkplug")),
    ("mqttsn", cfg!(feature = "mqttsn")),
];

fn feature_list() -> String {
    FEATURES.iter().filter(|(_, on)| *on).map(|(n, _)| *n).collect::<Vec<_>>().join(", ")
}

/// Sections set in the config that need a feature this build lacks.
fn missing_features(cfg: &FileConfig) -> Result<(), String> {
    let mut missing: Vec<(&str, &str)> = Vec::new();
    let mut need = |set: bool, section: &'static str, feature: &'static str| {
        let on = FEATURES.iter().any(|(n, on)| *n == feature && *on);
        if set && !on {
            missing.push((section, feature));
        }
    };
    need(cfg.sparkplug.is_some(), "[sparkplug]", "sparkplug");
    need(cfg.mcp.is_some(), "[mcp]", "mcp");
    need(cfg.mqttsn.is_some(), "[mqttsn]", "mqttsn");
    need(cfg.dashboard.is_some(), "[dashboard]", "dashboard");
    need(cfg.api.is_some(), "[api]", "api");
    need(!cfg.rules.is_empty(), "[[rules]]", "rules");
    need(!cfg.connectors.is_empty(), "[[connectors]]", "rules");
    need(cfg.persistence.is_some(), "[persistence]", "persist");
    need(!matches!(cfg.tls.key_exchange, KeyExchangeOpt::Classic), "[tls] key_exchange", "pq");
    match missing.as_slice() {
        [] => Ok(()),
        m => Err(format!(
            "this indimqd was built without {}; rebuild with --features {} (built with: {})",
            m.iter().map(|(s, f)| format!("{s} (feature \"{f}\")")).collect::<Vec<_>>().join(", "),
            m.iter().map(|(_, f)| *f).collect::<std::collections::BTreeSet<_>>().into_iter().collect::<Vec<_>>().join(","),
            feature_list()
        )),
    }
}

/// IndiMQ configuration file (`indimqd -c indimq.toml`). Every section is optional.
#[derive(Debug, Deserialize, Default, schemars::JsonSchema)]
#[schemars(title = "IndiMQ configuration")]
#[serde(deny_unknown_fields)]
struct FileConfig {
    /// Broker-wide settings.
    #[serde(default)]
    broker: BrokerSection,
    /// Where clients connect. Without any, IndiMQ listens on 127.0.0.1:1883 only.
    #[serde(default)]
    listeners: Vec<ListenerSpec>,
    /// Link this node with other IndiMQ nodes.
    #[serde(default)]
    cluster: Option<ClusterSpec>,
    /// Users, passwords (SCRAM-SHA-256) and ACL rules.
    #[serde(default)]
    auth: Option<AuthConfig>,
    /// Sparkplug B support.
    #[serde(default)]
    sparkplug: Option<SparkplugSection>,
    /// MCP server for AI agents.
    #[serde(default)]
    mcp: Option<McpSection>,
    /// Destinations for rule output: MQTT bridges, webhooks, files, the log.
    #[serde(default)]
    connectors: ConnectorList,
    /// SQL rules over messages.
    #[serde(default)]
    rules: RuleList,
    /// Keep retained messages, persistent sessions and delayed messages on disk.
    #[serde(default)]
    persistence: Option<PersistenceSection>,
    /// Bans, flapping clients, failed logins and slow subscribers.
    #[serde(default)]
    protection: ProtectionSection,
    /// Send MQTT 5 clients to another server (maintenance, migration).
    #[serde(default)]
    redirect: Option<RedirectSection>,
    /// Delayed publish: `$delayed/<seconds>/<topic>`.
    #[serde(default)]
    delayed: DelayedSection,
    /// Topic rewrite rules, applied before ACL checks.
    #[serde(default)]
    rewrite: Vec<RewriteSection>,
    /// Subscriptions added for every client when it connects.
    #[serde(default)]
    auto_subscribe: Vec<AutoSubscribeSection>,
    /// MQTT-SN gateway (UDP).
    #[serde(default)]
    mqttsn: Option<MqttSnSection>,
    /// Web console and REST API.
    #[serde(default)]
    dashboard: Option<DashboardSection>,
    /// The REST API alone, on its own port, without the web console (for automation).
    #[serde(default)]
    api: Option<ApiSection>,
    /// Encryption settings shared by every TLS endpoint, such as post-quantum key exchange.
    #[serde(default)]
    tls: TlsSection,
}

/// The `[tls]` section.
#[derive(Debug, Default, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct TlsSection {
    /// How TLS sessions agree on their keys, for TLS and QUIC listeners, cluster links, the dashboard and the MCP
    /// server. `hybrid` adds the post-quantum ML-KEM-768 (FIPS 203) on top of X25519, so traffic recorded today
    /// stays private even against a future quantum computer, and clients without it still connect with X25519.
    /// `pq_only` refuses clients that cannot do ML-KEM and allows TLS 1.3 only. Outgoing webhooks never go
    /// beyond `hybrid`, so they keep working with services that lack ML-KEM. Certificates are unchanged.
    key_exchange: KeyExchangeOpt,
}

/// TLS key exchange.
#[derive(Debug, Default, Clone, Copy, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
enum KeyExchangeOpt {
    /// X25519, P-256 and P-384 elliptic-curve key exchange, as in most TLS today.
    #[default]
    Classic,
    /// X25519MLKEM768 first (post-quantum hybrid), the classic groups as a fallback.
    Hybrid,
    /// Post-quantum and hybrid groups only, TLS 1.3 only: clients without ML-KEM are refused.
    PqOnly,
}

#[cfg(feature = "tls")]
impl From<KeyExchangeOpt> for indimq::tls::KeyExchange {
    fn from(k: KeyExchangeOpt) -> Self {
        match k {
            KeyExchangeOpt::Classic => indimq::tls::KeyExchange::Classic,
            KeyExchangeOpt::Hybrid => indimq::tls::KeyExchange::Hybrid,
            KeyExchangeOpt::PqOnly => indimq::tls::KeyExchange::PqOnly,
        }
    }
}

/// The `[persistence]` section.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct PersistenceSection {
    /// Database file (redb), created with its directory if missing. Its
    /// directory also holds `runtime.json` and `metrics.redb` by default.
    path: PathBuf,
    /// Group commit: a change is written at most this many milliseconds after it was made.
    #[serde(default = "d_flush_ms")]
    flush_interval_ms: u64,
    /// Commit early once this many changes are pending.
    #[serde(default = "d_max_batch")]
    max_batch: usize,
    /// fsync every commit. Off is faster; commits are then made durable at
    /// least once a second, so a crash can lose up to a second of changes.
    #[serde(default = "d_true")]
    fsync: bool,
}

fn d_flush_ms() -> u64 {
    20
}
fn d_max_batch() -> usize {
    4096
}
fn d_true() -> bool {
    true
}

/// The `[protection]` section.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct ProtectionSection {
    /// Disconnect a client whose socket accepts no data for this many seconds (0 = never).
    write_timeout_secs: u64,
    /// Ban clients that reconnect too often. Off unless present.
    flapping: Option<FlappingSection>,
    /// Ban source IPs after repeated failed logins. Off unless present.
    auth_failures: Option<AuthFailuresSection>,
    /// Act on subscribers that cannot keep up. Off unless present.
    slow_subscriber: Option<SlowSection>,
}

impl Default for ProtectionSection {
    fn default() -> Self {
        ProtectionSection { write_timeout_secs: 60, flapping: None, auth_failures: None, slow_subscriber: None }
    }
}

/// `[protection.flapping]`: ban a client id that connects more than
/// `max_connects` times within `window_secs`.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct FlappingSection {
    /// Counting window in seconds.
    window_secs: u64,
    /// Connections allowed in the window.
    max_connects: u32,
    /// Ban length in seconds.
    ban_secs: u64,
}

impl Default for FlappingSection {
    fn default() -> Self {
        let d = FlappingConfig::default();
        FlappingSection { window_secs: d.window.as_secs(), max_connects: d.max_connects, ban_secs: d.ban.as_secs() }
    }
}

/// `[protection.auth_failures]`: ban a source IP after `max_failures` failed
/// logins within `window_secs`.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct AuthFailuresSection {
    /// Counting window in seconds.
    window_secs: u64,
    /// Failed logins allowed in the window.
    max_failures: u32,
    /// Ban length in seconds.
    ban_secs: u64,
}

impl Default for AuthFailuresSection {
    fn default() -> Self {
        let d = AuthFailureConfig::default();
        AuthFailuresSection { window_secs: d.window.as_secs(), max_failures: d.max_failures, ban_secs: d.ban.as_secs() }
    }
}

/// `[protection.slow_subscriber]`.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct SlowSection {
    /// Messages queued for a client above which it counts as slow.
    max_backlog: usize,
    /// In-flight messages unacknowledged for this many seconds count as slow.
    ack_timeout_secs: u64,
    /// Seconds a client must stay slow before `action` is taken.
    grace_secs: u64,
    /// `warn` (log and count), `disconnect` or `ban`.
    #[schemars(extend("enum" = ["warn", "disconnect", "ban"]))]
    action: String,
    /// Ban length in seconds for `action = "ban"`.
    ban_secs: u64,
}

impl Default for SlowSection {
    fn default() -> Self {
        let d = SlowSubscriberConfig::default();
        SlowSection {
            max_backlog: d.max_backlog,
            ack_timeout_secs: d.ack_timeout.as_secs(),
            grace_secs: d.grace.as_secs(),
            action: "disconnect".into(),
            ban_secs: 300,
        }
    }
}

/// The `[redirect]` section. MQTT 3.1.1 clients are refused with "server unavailable".
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct RedirectSection {
    /// Where MQTT 5 clients are sent, e.g. `mqtt-b.example.com:1883`.
    server_reference: String,
    /// Tell clients the move is permanent ("server moved") rather than temporary.
    #[serde(default)]
    permanent: bool,
}

/// The `[delayed]` section.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct DelayedSection {
    /// Accept `$delayed/<seconds>/<topic>` publishes.
    enabled: bool,
    /// Longest delay accepted, in seconds.
    max_delay_secs: u64,
    /// Messages waiting at once; further delayed publishes are refused.
    max_messages: usize,
}

impl Default for DelayedSection {
    fn default() -> Self {
        let d = DelayedConfig::default();
        DelayedSection { enabled: true, max_delay_secs: d.max_delay.as_secs(), max_messages: d.max_messages }
    }
}

/// A topic rewrite rule (`[[rewrite]]`). In `dest`, `{1}`, `{2}`, ... are the
/// levels matched by the wildcards of `source`, and `{client_id}` / `{username}`
/// are the client's.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct RewriteSection {
    /// Apply to `publish` topics, `subscribe` filters or `all`.
    #[serde(default = "d_all")]
    #[schemars(extend("enum" = ["publish", "subscribe", "all"]))]
    action: String,
    /// MQTT topic filter to match, e.g. `legacy/+/temp`.
    source: String,
    /// Replacement, e.g. `plant/{1}/temperature`.
    dest: String,
}

fn d_all() -> String {
    "all".into()
}

/// A subscription added for every client at connect (`[[auto_subscribe]]`).
/// `{client_id}` and `{username}` in `topic` are expanded.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct AutoSubscribeSection {
    /// Topic filter, e.g. `devices/{client_id}/cmd`.
    topic: String,
    /// QoS of the subscription.
    #[serde(default)]
    qos: u8,
    /// MQTT 5 No Local: do not receive own messages.
    #[serde(default)]
    no_local: bool,
    /// MQTT 5 Retain As Published.
    #[serde(default)]
    retain_as_published: bool,
    /// MQTT 5 Retain Handling (0 = send retained, 1 = only for new subscriptions, 2 = never).
    #[serde(default)]
    retain_handling: u8,
}

/// The `[broker]` section.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct BrokerSection {
    /// Worker threads: 0 = one per core, 1 = single-threaded (small gateways).
    workers: usize,
    /// Log level (`error`, `warn`, `info`, `debug`, `trace`) or a filter such as
    /// `indimq=debug`. `RUST_LOG` overrides it.
    log: String,
    /// Largest MQTT packet accepted, in bytes.
    max_packet_size: usize,
    /// Unacknowledged outbound QoS 1/2 messages per client (also capped by an
    /// MQTT 5 client's Receive Maximum).
    max_inflight: u16,
    /// Inbound QoS 1/2 window advertised to MQTT 5 clients.
    receive_maximum: u16,
    /// Topic aliases accepted from MQTT 5 clients (0 = none).
    topic_alias_maximum: u16,
    /// Messages queued per session before new ones are dropped.
    max_queued: usize,
    /// Connections accepted at once, over all listeners.
    max_connections: usize,
    /// Let clients connect without a username. With `[auth]`, anonymous
    /// clients are still subject to ACL rules.
    allow_anonymous: bool,
    /// Session lifetime in seconds for MQTT 3.1.1 clients with clean_session = false.
    session_expiry_secs: u64,
    /// Upper bound in seconds for the MQTT 5 Session Expiry Interval.
    max_session_expiry_secs: u64,
    /// Cap on the keepalive clients may ask for, in seconds (0 = accept any).
    max_keep_alive: u16,
    /// Seconds between `$SYS/broker/...` updates (0 = no `$SYS` topics).
    sys_interval_secs: u64,
    /// Messages buffered for the rule engine before new ones are dropped.
    rule_queue: usize,
    /// Most levels in a topic name or filter.
    max_topic_levels: usize,
    /// Retained messages stored; further new retained topics are not kept.
    max_retained: usize,
    /// Subscriptions per client.
    max_subscriptions_per_client: usize,
    /// Sessions (connected and persisted); new sessions beyond this are refused.
    max_sessions: usize,
    /// Let clients publish to `$`-prefixed topics (`$SYS`, `$sparkplug`, ...).
    allow_dollar_publish: bool,
    /// MQTT 5 Response Information for clients that ask for it, e.g.
    /// `responses/{client_id}`; `{client_id}` and `{username}` are expanded.
    response_information: Option<String>,
    /// Also write logs to this file (rotated); stderr logging stays on.
    log_file: Option<PathBuf>,
    /// `daily`, `hourly` or `never`.
    #[schemars(extend("enum" = ["daily", "hourly", "never"]))]
    log_rotation: String,
    /// Rotated log files to keep.
    log_max_files: usize,
    /// Longest client id accepted (MQTT requires at least 23).
    max_client_id_len: usize,
    /// Highest QoS accepted for publishes and granted to subscriptions (0, 1 or 2).
    max_qos: u8,
    /// Retained messages are supported (MQTT 5 Retain Available).
    retain_available: bool,
    /// Wildcard (`+`, `#`) subscriptions are allowed.
    wildcard_subscription: bool,
    /// Shared subscriptions (`$share/<group>/...`) are allowed.
    shared_subscription: bool,
    /// Seconds a new connection may take to send CONNECT (and finish TLS / WebSocket / PROXY).
    idle_timeout_secs: u64,
    /// A client is disconnected after keepalive × this without a packet (MQTT says 1.5).
    keep_alive_multiplier: f32,
    /// Queue QoS 0 messages for offline persistent sessions too.
    queue_qos0: bool,
    /// Payload bytes queued per session before new messages are dropped (0 = no limit).
    max_queued_bytes: usize,
    /// Retained messages with a larger payload are delivered but not stored (0 = no limit).
    max_retained_payload: usize,
    /// Where dashboard edits are saved: MQTT settings, listeners, cluster,
    /// rules and connectors, dashboard logins and the log filter. At start its
    /// values replace the matching parts of this file (`[[listeners]]`,
    /// `[cluster]`, `[[rules]]`, `[[connectors]]`, `[[dashboard.users]]` and the
    /// `[broker]`/`[protection]` keys the dashboard edits).
    /// Default: `runtime.json` next to the `[persistence]` path.
    runtime_file: Option<PathBuf>,
}

impl Default for BrokerSection {
    fn default() -> Self {
        let d = Config::default();
        BrokerSection {
            workers: 0,
            log: "info".into(),
            max_packet_size: d.max_packet_size,
            max_inflight: d.max_inflight,
            receive_maximum: d.receive_maximum,
            topic_alias_maximum: d.topic_alias_maximum,
            max_queued: d.max_queued,
            max_connections: d.max_connections,
            allow_anonymous: d.allow_anonymous,
            session_expiry_secs: d.session_expiry.as_secs(),
            max_session_expiry_secs: d.max_session_expiry.as_secs(),
            max_keep_alive: d.max_keep_alive,
            sys_interval_secs: 10,
            rule_queue: 65_536,
            max_topic_levels: d.max_topic_levels,
            max_retained: d.max_retained,
            max_subscriptions_per_client: d.max_subscriptions_per_client,
            max_sessions: d.max_sessions,
            allow_dollar_publish: d.allow_dollar_publish,
            response_information: None,
            runtime_file: None,
            log_file: None,
            log_rotation: "daily".into(),
            log_max_files: 7,
            max_client_id_len: d.max_client_id_len,
            max_qos: d.max_qos as u8,
            retain_available: d.retain_available,
            wildcard_subscription: d.wildcard_subscription,
            shared_subscription: d.shared_subscription,
            idle_timeout_secs: d.connect_timeout.as_secs(),
            keep_alive_multiplier: d.keep_alive_multiplier,
            queue_qos0: d.queue_qos0,
            max_queued_bytes: d.max_queued_bytes,
            max_retained_payload: d.max_retained_payload,
        }
    }
}

const USAGE: &str = "\
indimqd - IndiMQ, a lightweight MQTT 3.1.1/5 broker

USAGE:
    indimqd [-c <config.toml>] [--check]
    indimqd --hash-password <salt> <password>
    indimqd --password-hash <password>       (PBKDF2 hash for [auth] users and [dashboard] users)
    indimqd --print-schema [settings]        (JSON Schema of the config file, or of the live MQTT settings)
    indimqd --new-token                      (new API token, and its token_sha256 for [[api.tokens]])
    indimqd --token-hash <token>             (token_sha256 of an existing token)
    indimqd mcp-stdio --url http://127.0.0.1:8765/mcp   (token in INDIMQ_MCP_TOKEN)

OPTIONS:
    -c, --config <file>   Config file (default: $INDIMQ_CONFIG, else built-in defaults, port 1883)
        --check           Validate the config and exit
    -h, --help            Show this help
    -V, --version         Show version and compiled-in features

ENVIRONMENT:
    INDIMQ_CONFIG         Config file when -c is not given
    INDIMQ__<SECTION>__<KEY>=<value>
                          Override one config key, e.g. INDIMQ__BROKER__MAX_CONNECTIONS=50000,
                          INDIMQ__LISTENERS__MQTTS__BIND=0.0.0.0:8883 (element by name or index).
                          Add __FILE to read the value from a file (secrets).
    RUST_LOG              Log filter (overrides broker.log)

SIGNALS:
    SIGHUP                Reload the ACL file (auth.acl_file)
    SIGTERM / Ctrl-C      Graceful shutdown";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut config: Option<PathBuf> = None;
    let mut check = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-c" | "--config" => {
                i += 1;
                config = args.get(i).map(PathBuf::from);
            }
            "--check" => check = true,
            "--print-schema" => {
                // `--print-schema settings`: the live MQTT settings (dashboard / REST API).
                let schema = if args.get(i + 1).map(String::as_str) == Some("settings") {
                    schemars::schema_for!(indimq_config::MqttSettings)
                } else {
                    schemars::schema_for!(FileConfig)
                };
                println!("{}", serde_json::to_string_pretty(&schema).expect("schema serializes"));
                return ExitCode::SUCCESS;
            }
            #[cfg(feature = "mcp")]
            "mcp-stdio" => {
                // stdio <-> HTTP bridge for stdio-only MCP clients.
                let url = args.iter().position(|a| a == "--url").and_then(|i| args.get(i + 1)).cloned().unwrap_or_else(|| "http://127.0.0.1:8765/mcp".into());
                let Ok(token) = std::env::var("INDIMQ_MCP_TOKEN") else {
                    eprintln!("set INDIMQ_MCP_TOKEN");
                    return ExitCode::FAILURE;
                };
                let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
                return match rt.block_on(indimq_mcp::stdio_bridge(&url, &token)) {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(e) => {
                        eprintln!("mcp-stdio: {e}");
                        ExitCode::FAILURE
                    }
                };
            }
            #[cfg(not(feature = "mcp"))]
            "mcp-stdio" => {
                eprintln!("this indimqd was built without the \"mcp\" feature");
                return ExitCode::FAILURE;
            }
            #[cfg(feature = "api")]
            "--new-token" => {
                let t = indimq_dashboard::new_token();
                println!("token        = {t}\ntoken_sha256 = \"{}\"", indimq_dashboard::token_sha256(&t));
                return ExitCode::SUCCESS;
            }
            #[cfg(feature = "api")]
            "--token-hash" => {
                let Some(t) = args.get(i + 1) else {
                    eprintln!("usage: indimqd --token-hash <token>");
                    return ExitCode::FAILURE;
                };
                println!("{}", indimq_dashboard::token_sha256(t));
                return ExitCode::SUCCESS;
            }
            "--password-hash" => {
                let Some(pw) = args.get(i + 1) else {
                    eprintln!("usage: indimqd --password-hash <password>");
                    return ExitCode::FAILURE;
                };
                println!("{}", indimq_auth::scram::ScramCred::new(pw, 4096).encode());
                return ExitCode::SUCCESS;
            }
            "--hash-password" => {
                let (Some(salt), Some(pw)) = (args.get(i + 1), args.get(i + 2)) else {
                    eprintln!("usage: indimqd --hash-password <salt> <password>");
                    return ExitCode::FAILURE;
                };
                println!("{}", indimq_auth::hash_password(salt, pw));
                return ExitCode::SUCCESS;
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            "-V" | "--version" => {
                println!("indimqd {}\nfeatures: {}", env!("CARGO_PKG_VERSION"), feature_list());
                return ExitCode::SUCCESS;
            }
            other => {
                eprintln!("unknown argument '{other}'\n\n{USAGE}");
                return ExitCode::FAILURE;
            }
        }
        i += 1;
    }

    let config = config.or_else(|| std::env::var_os("INDIMQ_CONFIG").filter(|v| !v.is_empty()).map(PathBuf::from));
    let (cfg, overridden) = match load(config.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let (logs, _log_guard) = match logs::init(&cfg.broker.log, cfg.broker.log_file.as_deref(), &cfg.broker.log_rotation, cfg.broker.log_max_files) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("config error: {e}");
            return ExitCode::FAILURE;
        }
    };

    if !overridden.is_empty() {
        info!(keys = %overridden.join(", "), "config overridden from INDIMQ__* environment variables");
    }
    let rt = match cfg.broker.workers {
        1 => tokio::runtime::Builder::new_current_thread().enable_all().build(),
        0 => tokio::runtime::Builder::new_multi_thread().enable_all().build(),
        n => tokio::runtime::Builder::new_multi_thread().worker_threads(n).enable_all().build(),
    };
    let rt = match rt {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cannot start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match rt.block_on(run(cfg, check, logs)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e}");
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

type Error = Box<dyn std::error::Error>;

/// Read the config file (if any), apply `INDIMQ__*` overrides, parse.
fn load(path: Option<&std::path::Path>) -> Result<(FileConfig, Vec<String>), String> {
    let mut doc: toml::Table = match path {
        Some(p) => {
            let s = std::fs::read_to_string(p).map_err(|e| format!("{}: {e}", p.display()))?;
            toml::from_str(&s).map_err(|e| format!("{}: {e}", p.display()))?
        }
        None => toml::Table::new(),
    };
    let overridden = env::apply(&mut doc, std::env::vars())?;
    let where_ = match (path, overridden.is_empty()) {
        (Some(p), true) => p.display().to_string(),
        (Some(p), false) => format!("{} with INDIMQ__* overrides", p.display()),
        (None, _) => "INDIMQ__* overrides".to_string(),
    };
    let cfg: FileConfig = toml::Value::Table(doc).try_into().map_err(|e| format!("{where_}: {e}"))?;
    missing_features(&cfg)?;
    Ok((cfg, overridden))
}

async fn run(cfg: FileConfig, check: bool, logs: Arc<logs::Logs>) -> Result<(), Error> {
    // Before any TLS config is built: listeners, QUIC, cluster, dashboard and MCP all read it.
    #[cfg(feature = "tls")]
    {
        indimq::tls::set_key_exchange(cfg.tls.key_exchange.into()).map_err(|e| format!("[tls] {e}"))?;
        if indimq::tls::key_exchange() != indimq::tls::KeyExchange::Classic {
            info!(key_exchange = indimq::tls::key_exchange().as_str(), "post-quantum TLS key exchange on (X25519MLKEM768)");
        }
    }
    let b = &cfg.broker;
    // runtime.json (dashboard edits) overrides [[listeners]] and [cluster].
    let state_dir: Option<PathBuf> = cfg.persistence.as_ref().and_then(|p| p.path.parent()).map(|d| d.to_path_buf());
    let rt_path = b.runtime_file.clone().or_else(|| state_dir.as_ref().map(|d| d.join("runtime.json")));
    let rt_file = match &rt_path {
        Some(p) => RuntimeFile::load(p)?,
        None => None,
    };
    let (mut lspecs, cspec) = indimq_config::effective(rt_file.as_ref(), cfg.listeners, cfg.cluster);
    if lspecs.is_empty() {
        // Like Mosquitto 2: without configuration, only local clients.
        lspecs.push(ListenerSpec { name: Some("default".into()), bind: "127.0.0.1:1883".parse()?, ..ListenerSpec::default() });
        warn!("no listeners configured: listening on 127.0.0.1:1883 only");
    }
    let mut listeners: Vec<ListenerConfig> = Vec::new();
    for (i, l) in lspecs.iter().enumerate() {
        let c = l.build(i)?;
        if l.enabled {
            listeners.push(c);
        } else {
            info!(listener = %l.name_or(i), "listener disabled");
        }
    }
    if listeners.is_empty() {
        warn!("every listener is disabled: no MQTT client can connect until one is enabled");
    }
    if b.allow_anonymous && listeners.iter().any(|l| !l.bind.ip().is_loopback() && l.kind.scheme() != "unix") {
        warn!("allow_anonymous = true on a non-loopback listener: anyone who can reach it can publish and subscribe");
    }
    let mut names = std::collections::HashSet::new();
    for l in &listeners {
        if !names.insert(l.name.clone()) {
            return Err(format!("duplicate listener name '{}'", l.name).into());
        }
    }
    let cluster = match &cspec {
        Some(c) => {
            if c.cert.is_none() {
                warn!("cluster links are not encrypted: set cluster.cert, cluster.key and cluster.ca unless the network is trusted");
            }
            if c.secret.len() < 16 {
                warn!("cluster.secret is short; use at least 16 random characters");
            }
            Some(c.build()?)
        }
        None => None,
    };
    let (rules_cfg, connectors_cfg) = indimq_config::effective_rules(rt_file.as_ref(), cfg.rules, cfg.connectors);
    #[cfg(not(feature = "rules"))]
    if !rules_cfg.is_empty() || !connectors_cfg.is_empty() {
        return Err("runtime.json has rules or connectors, but this indimqd was built without the \"rules\" feature".into());
    }
    let runtime = Runtime::new(rt_path, lspecs, cspec);
    if let Some(f) = &rt_file {
        if f.rules.is_some() || f.connectors.is_some() {
            runtime.keep_rules(rules_cfg.clone(), connectors_cfg.clone());
        }
        runtime.keep_from_file(f);
    }
    let protection = protection(cfg.protection)?;
    let rewrite = cfg
        .rewrite
        .into_iter()
        .map(|r| {
            let action = match r.action.as_str() {
                "publish" => RewriteAction::Publish,
                "subscribe" => RewriteAction::Subscribe,
                "all" => RewriteAction::All,
                o => return Err(format!("rewrite: unknown action '{o}' (publish, subscribe, all)")),
            };
            if !indimq::codec::valid_filter(&r.source) {
                return Err(format!("rewrite: source '{}' is not a valid topic filter", r.source));
            }
            Ok(RewriteRule::new(action, &r.source, &r.dest))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let auto_subscribe = cfg
        .auto_subscribe
        .into_iter()
        .map(|a| {
            let qos = indimq::QoS::from_u8(a.qos).map_err(|_| format!("auto_subscribe '{}': qos must be 0, 1 or 2", a.topic))?;
            if a.retain_handling > 2 {
                return Err(format!("auto_subscribe '{}': retain_handling must be 0, 1 or 2", a.topic));
            }
            Ok(AutoSubscribe {
                topic: a.topic,
                opts: SubOptions { qos, no_local: a.no_local, retain_as_published: a.retain_as_published, retain_handling: a.retain_handling },
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let persistence = cfg.persistence.map(|p| StoreConfig {
        path: p.path,
        flush_interval: Duration::from_millis(p.flush_interval_ms.max(1)),
        max_batch: p.max_batch.max(1),
        fsync: p.fsync,
    });
    if persistence.is_none() {
        info!("persistence disabled: retained messages and persistent sessions live in memory only");
    }
    let broker_cfg = Config {
        listeners,
        max_packet_size: b.max_packet_size,
        max_inflight: b.max_inflight.max(1),
        receive_maximum: b.receive_maximum.max(1),
        topic_alias_maximum: b.topic_alias_maximum,
        max_queued: b.max_queued,
        max_connections: b.max_connections,
        allow_anonymous: b.allow_anonymous,
        session_expiry: Duration::from_secs(b.session_expiry_secs),
        max_session_expiry: Duration::from_secs(b.max_session_expiry_secs),
        max_keep_alive: b.max_keep_alive,
        sys_interval: (b.sys_interval_secs > 0).then(|| Duration::from_secs(b.sys_interval_secs)),
        cluster,
        max_topic_levels: b.max_topic_levels.max(1),
        max_retained: b.max_retained,
        max_subscriptions_per_client: b.max_subscriptions_per_client,
        max_sessions: b.max_sessions,
        allow_dollar_publish: b.allow_dollar_publish,
        persistence,
        protection,
        redirect: cfg.redirect.map(|r| Redirect { server_reference: r.server_reference, permanent: r.permanent }),
        response_information: b.response_information.clone(),
        delayed: cfg
            .delayed
            .enabled
            .then(|| DelayedConfig { max_delay: Duration::from_secs(cfg.delayed.max_delay_secs), max_messages: cfg.delayed.max_messages }),
        rewrite,
        auto_subscribe,
        max_client_id_len: b.max_client_id_len.max(23),
        max_qos: indimq::QoS::from_u8(b.max_qos).map_err(|_| "broker.max_qos must be 0, 1 or 2")?,
        retain_available: b.retain_available,
        wildcard_subscription: b.wildcard_subscription,
        shared_subscription: b.shared_subscription,
        connect_timeout: Duration::from_secs(b.idle_timeout_secs.max(1)),
        keep_alive_multiplier: b.keep_alive_multiplier.clamp(1.0, 10.0),
        queue_qos0: b.queue_qos0,
        max_queued_bytes: b.max_queued_bytes,
        max_retained_payload: b.max_retained_payload,
        ..Config::default()
    };
    // Settings edited in the dashboard win over [broker] / [protection].
    let mut broker_cfg = broker_cfg;
    if let Some(s) = rt_file.as_ref().and_then(|f| f.settings.as_ref()) {
        warn!("MQTT settings come from runtime.json (edited in the dashboard), not indimq.toml");
        s.apply(&mut broker_cfg).map_err(|e| format!("runtime.json settings: {e}"))?;
    }
    if let Some(f) = rt_file.as_ref().and_then(|f| f.log_filter.as_deref()) {
        if std::env::var("RUST_LOG").map(|v| v.is_empty()).unwrap_or(true) {
            use indimq_config::LogControl;
            if let Err(e) = logs.set_filter(f) {
                warn!("runtime.json log_filter ignored: {e}");
            }
        }
    }

    let mut builder = Broker::builder().config(broker_cfg);
    let mut auth_store = None;
    if let Some(a) = cfg.auth {
        let plugin = AuthPlugin::new(a)?;
        auth_store = Some(plugin.store());
        builder = builder.hook(plugin);
    }
    #[cfg(feature = "sparkplug")]
    let sparkplug = cfg.sparkplug.map(|sp| Arc::new(SparkplugPlugin::new(sp)));
    #[cfg(feature = "sparkplug")]
    if let Some(p) = &sparkplug {
        builder = builder.hook_arc(p.clone());
        info!("sparkplug plugin enabled");
    }
    // Always present (an idle engine costs one atomic load per publish), so
    // rules can be added from the dashboard.
    #[cfg(feature = "rules")]
    let engine = {
        let engine = RuleEngine::with_connectors(rules_cfg, connectors_cfg, b.rule_queue)?;
        if !engine.rule_configs().is_empty() {
            info!(rules = engine.rule_configs().len(), connectors = engine.connector_configs().len(), "rule engine loaded");
        }
        engine
    };
    #[cfg(feature = "api")]
    {
        let mut http: Vec<DashboardPlugin> = Vec::new();
        #[cfg(feature = "dashboard")]
        if let Some(mut d) = cfg.dashboard {
            if d.metrics_path.is_none() {
                d.metrics_path = state_dir.as_ref().map(|s| s.join("metrics.redb"));
            }
            http.push(DashboardPlugin::new(d)?);
        }
        if let Some(a) = cfg.api {
            http.push(DashboardPlugin::api(a)?);
        }
        for p in http {
            let mut p = p.with_runtime(runtime.clone()).with_logs(logs.clone());
            #[cfg(feature = "rules")]
            {
                p = p.with_rules(engine.clone());
            }
            if let Some(st) = &auth_store {
                p = p.with_auth(st.clone());
            }
            #[cfg(feature = "sparkplug")]
            if let Some(sp) = &sparkplug {
                p = p.with_sparkplug(sp.clone());
            }
            builder = builder.hook(p);
        }
    }
    #[cfg(not(feature = "api"))]
    let _ = (&runtime, &logs, &state_dir);
    #[cfg(feature = "mcp")]
    if let Some(m) = cfg.mcp {
        let mut p = McpPlugin::new(m)?;
        if let Some(st) = &auth_store {
            p = p.with_auth(st.clone());
        }
        #[cfg(feature = "sparkplug")]
        if let Some(sp) = &sparkplug {
            p = p.with_sparkplug(sp.clone());
        }
        builder = builder.hook(p);
    }
    #[cfg(feature = "mqttsn")]
    if let Some(sn) = cfg.mqttsn {
        let gw = MqttSnGateway::bind(sn)?;
        info!(addr = %gw.local_addr(), "MQTT-SN gateway enabled");
        builder = builder.hook(gw);
    }
    #[cfg(feature = "rules")]
    {
        builder = builder.hook(engine.clone());
    }
    if check {
        println!("config OK");
        return Ok(());
    }

    let running = builder.build().start().await?;
    info!(version = env!("CARGO_PKG_VERSION"), "IndiMQ started");
    while let Sig::Reload = signal().await {
        match &auth_store {
            Some(st) => match st.reload() {
                Ok(()) => info!("SIGHUP: ACL reloaded"),
                Err(e) => warn!("SIGHUP: ACL reload failed: {e}"),
            },
            None => info!("SIGHUP: nothing to reload"),
        }
    }
    info!("shutting down");
    running.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), running.join).await;
    Ok(())
}

fn protection(p: ProtectionSection) -> Result<ProtectionConfig, Error> {
    let slow = match p.slow_subscriber {
        Some(s) => {
            let action = match s.action.as_str() {
                "warn" => SlowAction::Warn,
                "disconnect" => SlowAction::Disconnect,
                "ban" => SlowAction::Ban(Duration::from_secs(s.ban_secs.max(1))),
                o => return Err(format!("protection.slow_subscriber.action: unknown '{o}' (warn, disconnect, ban)").into()),
            };
            Some(SlowSubscriberConfig {
                max_backlog: s.max_backlog,
                ack_timeout: Duration::from_secs(s.ack_timeout_secs.max(1)),
                grace: Duration::from_secs(s.grace_secs),
                action,
            })
        }
        None => None,
    };
    Ok(ProtectionConfig {
        flapping: p.flapping.map(|f| FlappingConfig {
            window: Duration::from_secs(f.window_secs.max(1)),
            max_connects: f.max_connects.max(1),
            ban: Duration::from_secs(f.ban_secs),
        }),
        auth_failures: p.auth_failures.map(|a| AuthFailureConfig {
            window: Duration::from_secs(a.window_secs.max(1)),
            max_failures: a.max_failures.max(1),
            ban: Duration::from_secs(a.ban_secs),
        }),
        slow_subscriber: slow,
        write_timeout: (p.write_timeout_secs > 0).then(|| Duration::from_secs(p.write_timeout_secs)),
    })
}

enum Sig {
    Reload,
    Stop,
}

async fn signal() -> Sig {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        let mut hup = signal(SignalKind::hangup()).expect("SIGHUP handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => Sig::Stop,
            _ = term.recv() => Sig::Stop,
            _ = hup.recv() => Sig::Reload,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        Sig::Stop
    }
}
