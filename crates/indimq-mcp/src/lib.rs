//! Model Context Protocol (MCP) server for IndiMQ.
//!
//! Lets AI assistants and agents (Claude Code, Claude Desktop, any MCP
//! client) inspect and, if allowed, act on the broker over the MCP
//! **Streamable HTTP** transport (JSON-RPC 2.0 over `POST /mcp`).
//!
//! Safety first, because an agent with publish rights can move machines:
//!
//! * Off unless configured; binds `127.0.0.1` by default.
//! * Every request needs `Authorization: Bearer <token>`.
//! * Browser `Origin` headers are rejected unless allow-listed (DNS
//!   rebinding protection, as the MCP spec requires).
//! * Read-only by default. `publish` needs `allow_publish = true` and the
//!   topic must match `publish_allow`; admin tools need `allow_admin`.
//! * Reads are limited to `read_allow` filters; sampling is capped.
//!
//! ```toml
//! [mcp]
//! bind = "127.0.0.1:8765"
//! token = "a-long-random-token"
//! allow_publish = true
//! publish_allow = ["cmd/#"]
//! ```
//!
//! Tools: `broker_stats`, `list_clients`, `get_retained`, `sample_messages`,
//! `cluster_status`, `sparkplug_state`, `publish`, `kick_client`,
//! `list_bans`, `ban`, `unban`, `acl_list`, `acl_add_rule`, `acl_remove_rule`.

/// The HTTP layer (shared with the dashboard and webhooks).
pub use indimq_http as http;

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::Duration,
};

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use indimq::{BrokerHandle, ClientInfo, Hook, Message, Properties, QoS, WeakBrokerHandle};
use indimq_auth::{AclRule, AuthStore};
#[cfg(feature = "sparkplug")]
type Sparkplug = Arc<indimq_sparkplug::SparkplugPlugin>;
#[cfg(not(feature = "sparkplug"))]
type Sparkplug = std::convert::Infallible;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tracing::{info, warn};

use crate::http::{rustls::ServerConfig, HttpServer, Response};

/// MCP protocol revisions we speak (newest first).
pub const PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];
pub const MCP_CLIENT_ID: &str = "$mcp";

/// The `[mcp]` section: a Model Context Protocol server so AI agents can inspect
/// (and, if allowed, operate) the broker.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct McpConfig {
    /// Address and port of the MCP endpoint (streamable HTTP).
    pub bind: SocketAddr,
    /// URL path of the endpoint.
    pub path: String,
    /// Bearer token clients must send (required, at least 16 characters).
    pub token: String,
    /// Browser origins allowed to call the endpoint. Requests without an
    /// `Origin` header (CLI and desktop clients) are always accepted.
    pub allowed_origins: Vec<String>,
    /// Topic filters the read tools (retained messages, live samples) may use.
    pub read_allow: Vec<String>,
    /// Offer the `publish` tool.
    pub allow_publish: bool,
    /// Topic filters `publish` may write to.
    pub publish_allow: Vec<String>,
    /// Offer admin tools: disconnecting clients, bans and ACL rules.
    pub allow_admin: bool,
    /// Most messages one live sample may collect.
    pub max_sample_messages: usize,
    /// Longest a live sample may run, in milliseconds.
    pub max_sample_ms: u64,
    /// Payload bytes returned per message; longer payloads are truncated.
    pub max_payload_bytes: usize,
    /// Serve HTTPS with this certificate chain (PEM).
    pub cert: Option<PathBuf>,
    /// Private key (PEM) for `cert`.
    pub key: Option<PathBuf>,
    /// Also require client certificates signed by this CA (mutual TLS).
    pub client_ca: Option<PathBuf>,
}

impl Default for McpConfig {
    fn default() -> Self {
        McpConfig {
            bind: SocketAddr::from(([127, 0, 0, 1], 8765)),
            path: "/mcp".into(),
            token: String::new(),
            allowed_origins: Vec::new(),
            read_allow: vec!["#".into()],
            allow_publish: false,
            publish_allow: Vec::new(),
            allow_admin: false,
            max_sample_messages: 200,
            max_sample_ms: 10_000,
            max_payload_bytes: 4096,
            cert: None,
            key: None,
            client_ca: None,
        }
    }
}

struct Inner {
    cfg: McpConfig,
    broker: OnceLock<WeakBrokerHandle>,
    auth: Option<Arc<AuthStore>>,
    sparkplug: Option<Sparkplug>,
    next_sampler: AtomicU64,
    addr: OnceLock<SocketAddr>,
    tls: Option<Arc<ServerConfig>>,
}

pub struct McpPlugin(Arc<Inner>);

impl McpPlugin {
    pub fn new(cfg: McpConfig) -> Result<McpPlugin, String> {
        if cfg.token.len() < 16 {
            return Err("mcp.token must be set (at least 16 characters)".into());
        }
        if !cfg.path.starts_with('/') {
            return Err("mcp.path must start with '/'".into());
        }
        let tls = match (&cfg.cert, &cfg.key) {
            (Some(c), Some(k)) => Some(http::server_tls(c, k, cfg.client_ca.as_deref(), cfg.client_ca.is_some()).map_err(|e| format!("mcp TLS: {e}"))?),
            (None, None) if cfg.client_ca.is_some() => return Err("mcp.client_ca needs mcp.cert and mcp.key".into()),
            (None, None) => None,
            _ => return Err("mcp TLS needs both cert and key".into()),
        };
        Ok(McpPlugin(Arc::new(Inner {
            cfg,
            broker: OnceLock::new(),
            auth: None,
            sparkplug: None,
            next_sampler: AtomicU64::new(1),
            addr: OnceLock::new(),
            tls,
        })))
    }

    /// Expose ACL tools backed by this auth store.
    pub fn with_auth(mut self, store: Arc<AuthStore>) -> Self {
        Arc::get_mut(&mut self.0).expect("configure before start").auth = Some(store);
        self
    }

    /// Expose `sparkplug_state`.
    #[cfg(feature = "sparkplug")]
    pub fn with_sparkplug(mut self, sp: Sparkplug) -> Self {
        Arc::get_mut(&mut self.0).expect("configure before start").sparkplug = Some(sp);
        self
    }

    /// Bound address once started (useful with port 0).
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.0.addr.get().copied()
    }

    pub fn handle(&self) -> McpHandle {
        McpHandle(self.0.clone())
    }
}

/// Cheap handle to query the plugin after it has been moved into the broker.
#[derive(Clone)]
pub struct McpHandle(Arc<Inner>);
impl McpHandle {
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.0.addr.get().copied()
    }
}

impl Hook for McpPlugin {
    fn name(&self) -> &str {
        "mcp"
    }

    fn on_start(&self, broker: &BrokerHandle) {
        let _ = self.0.broker.set(broker.downgrade());
        let std = match std::net::TcpListener::bind(self.0.cfg.bind) {
            Ok(l) => l,
            Err(e) => {
                warn!(bind = %self.0.cfg.bind, "MCP server not started: {e}");
                return;
            }
        };
        let server = match HttpServer::from_std(std, self.0.tls.clone()) {
            Ok(s) => s,
            Err(e) => return warn!("MCP server not started: {e}"),
        };
        if let Ok(a) = server.local_addr() {
            let _ = self.0.addr.set(a);
            let scheme = if server.is_tls() { "https" } else { "http" };
            info!(url = %format!("{scheme}://{a}{}", self.0.cfg.path), publish = self.0.cfg.allow_publish, admin = self.0.cfg.allow_admin, "MCP server listening");
            if !a.ip().is_loopback() && !server.is_tls() {
                warn!("MCP endpoint is reachable from the network over plain HTTP: set mcp.cert and mcp.key");
            }
        }
        let inner = self.0.clone();
        tokio::spawn(server.serve(move |req| {
            let inner = inner.clone();
            async move { handle_http(&inner, req).await }
        }));
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn handle_http(inner: &Inner, req: http::Request) -> Response {
    let cfg = &inner.cfg;
    if req.path.split('?').next() != Some(cfg.path.as_str()) {
        return Response::new(404, None, &[], Vec::new());
    }
    // DNS-rebinding protection: browsers always send Origin.
    if let Some(o) = req.header("origin") {
        if !cfg.allowed_origins.iter().any(|a| a == o) {
            return Response::new(403, Some("application/json"), &[], &br#"{"error":"origin not allowed"}"#[..]);
        }
    }
    let authed = req.header("authorization").and_then(|v| v.strip_prefix("Bearer ")).is_some_and(|t| ct_eq(t.trim().as_bytes(), cfg.token.as_bytes()));
    if !authed {
        return Response::new(401, Some("application/json"), &[("WWW-Authenticate", "Bearer")], br#"{"error":"missing or bad bearer token"}"#);
    }
    match req.method.as_str() {
        "POST" => {}
        // We don't offer a server-initiated SSE stream.
        _ => return Response::new(405, None, &[("Allow", "POST")], Vec::new()),
    }
    let parsed: Value = match serde_json::from_slice(&req.body) {
        Ok(v) => v,
        Err(_) => {
            let e = rpc_error(Value::Null, -32700, "parse error");
            return Response::new(400, Some("application/json"), &[], serde_json::to_vec(&e).unwrap());
        }
    };
    let responses: Vec<Value> = match parsed {
        Value::Array(batch) => {
            let mut out = Vec::new();
            for m in batch {
                if let Some(r) = dispatch(inner, m).await {
                    out.push(r);
                }
            }
            out
        }
        m => dispatch(inner, m).await.into_iter().collect(),
    };
    if responses.is_empty() {
        // Only notifications / responses: 202 with no body.
        return Response::new(202, None, &[], Vec::new());
    }
    let body = if responses.len() == 1 { serde_json::to_vec(&responses[0]) } else { serde_json::to_vec(&responses) }.unwrap();
    Response::new(200, Some("application/json"), &[], body)
}

fn rpc_error(id: Value, code: i64, msg: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": msg } })
}

fn rpc_ok(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

async fn dispatch(inner: &Inner, m: Value) -> Option<Value> {
    let id = m.get("id").cloned();
    let method = m.get("method").and_then(|v| v.as_str()).unwrap_or_default().to_string();
    let Some(id) = id else {
        // Notification (e.g. notifications/initialized) or a response.
        return None;
    };
    if m.get("jsonrpc") != Some(&json!("2.0")) {
        return Some(rpc_error(id, -32600, "invalid request"));
    }
    let params = m.get("params").cloned().unwrap_or(json!({}));
    Some(match method.as_str() {
        "initialize" => {
            let want = params.get("protocolVersion").and_then(|v| v.as_str()).unwrap_or(PROTOCOL_VERSIONS[0]);
            let version = PROTOCOL_VERSIONS.iter().find(|v| **v == want).copied().unwrap_or(PROTOCOL_VERSIONS[0]);
            rpc_ok(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": { "listChanged": false }, "resources": { "listChanged": false } },
                    "serverInfo": { "name": "IndiMQ", "title": "IndiMQ MQTT broker", "version": env!("CARGO_PKG_VERSION") },
                    "instructions": "Tools to inspect an IndiMQ MQTT broker: stats, clients, retained messages, live samples, cluster and Sparkplug state. Publishing and admin tools appear only if enabled by the operator.",
                }),
            )
        }
        "ping" => rpc_ok(id, json!({})),
        "tools/list" => rpc_ok(id, json!({ "tools": tool_list(inner) })),
        "tools/call" => {
            let name = params.get("name").and_then(|v| v.as_str()).unwrap_or_default().to_string();
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            if !tool_list(inner).iter().any(|t| t["name"] == name) {
                return Some(rpc_error(id, -32602, &format!("unknown tool '{name}'")));
            }
            let r = call_tool(inner, &name, &args).await;
            info!(tool = %name, ok = r.is_ok(), "MCP tool call");
            match r {
                Ok(v) => rpc_ok(
                    id,
                    json!({ "content": [{ "type": "text", "text": serde_json::to_string_pretty(&v).unwrap() }], "structuredContent": v, "isError": false }),
                ),
                Err(e) => rpc_ok(id, json!({ "content": [{ "type": "text", "text": e }], "isError": true })),
            }
        }
        "resources/list" => rpc_ok(
            id,
            json!({ "resources": [
                { "uri": "indimq://stats", "name": "stats", "title": "Broker statistics", "mimeType": "application/json" },
                { "uri": "indimq://clients", "name": "clients", "title": "Connected and persisted clients", "mimeType": "application/json" },
            ]}),
        ),
        "resources/read" => {
            let uri = params.get("uri").and_then(|v| v.as_str()).unwrap_or_default();
            let v = match uri {
                "indimq://stats" => call_tool(inner, "broker_stats", &json!({})).await,
                "indimq://clients" => call_tool(inner, "list_clients", &json!({})).await,
                _ => return Some(rpc_error(id, -32002, "resource not found")),
            };
            match v {
                Ok(v) => rpc_ok(id, json!({ "contents": [{ "uri": uri, "mimeType": "application/json", "text": serde_json::to_string_pretty(&v).unwrap() }] })),
                Err(e) => rpc_error(id, -32603, &e),
            }
        }
        _ => rpc_error(id, -32601, "method not found"),
    })
}

fn schema(props: Value, required: &[&str]) -> Value {
    json!({ "type": "object", "properties": props, "required": required, "additionalProperties": false })
}

fn tool(name: &str, title: &str, desc: &str, input: Value, read_only: bool) -> Value {
    json!({ "name": name, "title": title, "description": desc, "inputSchema": input, "annotations": { "readOnlyHint": read_only, "destructiveHint": !read_only, "openWorldHint": false } })
}

fn tool_list(inner: &Inner) -> Vec<Value> {
    let cfg = &inner.cfg;
    let mut t = vec![
        tool(
            "broker_stats",
            "Broker statistics",
            "Connections, sessions, subscriptions, retained count, message and byte counters, uptime.",
            schema(json!({}), &[]),
            true,
        ),
        tool(
            "list_clients",
            "List clients",
            "Connected and persisted MQTT clients with username, protocol, listener, subscriptions and queued messages.",
            schema(
                json!({ "connected_only": { "type": "boolean" }, "client_id_prefix": { "type": "string" }, "limit": { "type": "integer", "minimum": 1, "maximum": 1000 } }),
                &[],
            ),
            true,
        ),
        tool(
            "get_retained",
            "Get retained messages",
            "Retained messages matching an MQTT topic filter (e.g. 'plant/+/status' or 'uns/#').",
            schema(json!({ "filter": { "type": "string" }, "limit": { "type": "integer", "minimum": 1, "maximum": 1000 } }), &["filter"]),
            true,
        ),
        tool(
            "sample_messages",
            "Sample live messages",
            "Subscribe to a topic filter for a short time and return the messages seen.",
            schema(
                json!({ "filter": { "type": "string" }, "max_messages": { "type": "integer", "minimum": 1 }, "timeout_ms": { "type": "integer", "minimum": 1 } }),
                &["filter"],
            ),
            true,
        ),
        tool(
            "cluster_status",
            "Cluster status",
            "Cluster links: peer node, connected, known routes, forwarded and dropped counters.",
            schema(json!({}), &[]),
            true,
        ),
    ];
    if inner.sparkplug.is_some() {
        t.push(tool("sparkplug_state", "Sparkplug B state", "Edge nodes and devices: online, bdSeq, seq, last birth.", schema(json!({}), &[]), true));
    }
    if cfg.allow_publish {
        t.push(tool(
            "publish",
            "Publish a message",
            &format!("Publish an MQTT message. Allowed topics: {}.", cfg.publish_allow.join(", ")),
            schema(
                json!({
                    "topic": { "type": "string" }, "payload": { "type": "string" },
                    "qos": { "type": "integer", "enum": [0, 1, 2] }, "retain": { "type": "boolean" },
                    "user_properties": { "type": "object", "additionalProperties": { "type": "string" } },
                }),
                &["topic", "payload"],
            ),
            false,
        ));
    }
    if cfg.allow_admin {
        t.push(tool(
            "kick_client",
            "Disconnect a client",
            "Disconnect a connected client (its persistent session is kept).",
            schema(json!({ "client_id": { "type": "string" } }), &["client_id"]),
            false,
        ));
        t.push(tool("list_bans", "List bans", "Active bans (client id, username or IP) with reason and seconds left.", schema(json!({}), &[]), true));
        let target = json!({
            "kind": { "enum": ["client_id", "username", "ip"] }, "value": { "type": "string" },
        });
        let mut ban_schema = target.clone();
        ban_schema["seconds"] = json!({ "type": "integer", "minimum": 1, "description": "Omit for a ban until removed" });
        ban_schema["reason"] = json!({ "type": "string" });
        t.push(tool(
            "ban",
            "Ban a client",
            "Refuse a client id, username or IP address, and disconnect matching clients.",
            schema(ban_schema, &["kind", "value"]),
            false,
        ));
        t.push(tool("unban", "Remove a ban", "Remove a ban on a client id, username or IP address.", schema(target, &["kind", "value"]), false));
        if inner.auth.is_some() {
            t.push(tool("acl_list", "List ACL rules", "Users (names only), ACL rules in evaluation order, default permission.", schema(json!({}), &[]), true));
            t.push(tool(
                "acl_add_rule",
                "Add an ACL rule",
                "Insert an ACL rule (first match wins). Existing subscriptions are re-checked.",
                schema(
                    json!({
                        "id": { "type": "string" }, "permission": { "enum": ["allow", "deny"] }, "action": { "enum": ["publish", "subscribe", "all"] },
                        "topic": { "type": "string" }, "username": { "type": "string" }, "clientid": { "type": "string" }, "listener": { "type": "string" },
                        "position": { "type": "integer", "minimum": 0 },
                    }),
                    &["permission", "action", "topic"],
                ),
                false,
            ));
            t.push(tool("acl_remove_rule", "Remove an ACL rule", "Remove an ACL rule by id.", schema(json!({ "id": { "type": "string" } }), &["id"]), false));
        }
    }
    t
}

/// Does ACL-style filter `allow` cover filter or topic `f`?
fn covers(allow: &str, f: &str) -> bool {
    let mut a = allow.split('/');
    let mut s = f.split('/');
    loop {
        match (a.next(), s.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(l)) if l != "#" => {}
            (Some(x), Some(y)) if x == y => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn render(m: &Message, max: usize) -> Value {
    let p = &m.payload;
    let cut = &p[..p.len().min(max)];
    let (payload, encoding) = match std::str::from_utf8(cut) {
        Ok(s) => (Value::String(s.to_string()), "utf8"),
        Err(_) => (Value::String(B64.encode(cut)), "base64"),
    };
    let mut o = json!({ "topic": &*m.topic, "payload": payload, "encoding": encoding, "bytes": p.len(), "truncated": p.len() > max, "qos": m.qos as u8, "retain": m.retain, "from": &*m.from });
    if let Some(pr) = &m.props {
        if !pr.user_properties.is_empty() {
            o["user_properties"] = Value::Object(pr.user_properties.iter().map(|(k, v)| (k.to_string(), json!(&**v))).collect());
        }
        if let Some(ct) = &pr.content_type {
            o["content_type"] = json!(&**ct);
        }
    }
    o
}

async fn call_tool(inner: &Inner, name: &str, a: &Value) -> Result<Value, String> {
    let cfg = &inner.cfg;
    let b = inner.broker.get().and_then(|w| w.upgrade()).ok_or("broker is not running")?;
    let s = |k: &str| a.get(k).and_then(|v| v.as_str());
    let readable = |f: &str| -> Result<(), String> {
        if cfg.read_allow.iter().any(|r| covers(r, f)) {
            Ok(())
        } else {
            Err(format!("filter '{f}' is outside mcp.read_allow"))
        }
    };
    match name {
        "broker_stats" => {
            let st = b.stats();
            Ok(json!({
                "connected": st.connected, "connections_total": st.connections_total, "sessions": st.sessions,
                "subscriptions": st.subscriptions, "retained": st.retained, "messages_in": st.msgs_in, "messages_out": st.msgs_out,
                "bytes_in": st.bytes_in, "bytes_out": st.bytes_out, "dropped": st.dropped, "uptime_secs": st.uptime.as_secs(),
                "dropped_by_reason": indimq::DropReason::ALL.iter().map(|r| (r.name().to_string(), json!(st.drops_for(*r)))).collect::<serde_json::Map<_, _>>(),
                "delayed": st.delayed, "slow_subscribers": st.slow_subscribers, "refused_banned": st.refused_banned,
                "version": env!("CARGO_PKG_VERSION"),
            }))
        }
        "list_clients" => {
            let only = a.get("connected_only").and_then(|v| v.as_bool()).unwrap_or(false);
            let prefix = s("client_id_prefix").unwrap_or("");
            let limit = a.get("limit").and_then(|v| v.as_u64()).unwrap_or(200).min(1000) as usize;
            let mut v: Vec<Value> = b
                .clients()
                .into_iter()
                .filter(|c| (!only || c.connected) && c.client_id.starts_with(prefix) && !c.client_id.starts_with('$'))
                .map(|c| json!({ "client_id": c.client_id, "username": c.username, "connected": c.connected, "protocol": c.protocol, "listener": c.listener, "subscriptions": c.subscriptions, "queued": c.queued }))
                .collect();
            let total = v.len();
            v.truncate(limit);
            Ok(json!({ "total": total, "clients": v }))
        }
        "get_retained" => {
            let f = s("filter").ok_or("filter is required")?;
            if !indimq::codec::valid_filter(f) {
                return Err("invalid topic filter".into());
            }
            readable(f)?;
            let limit = a.get("limit").and_then(|v| v.as_u64()).unwrap_or(100).min(1000) as usize;
            let mut c = b.local_client(&format!("{MCP_CLIENT_ID}-r{}", inner.next_sampler.fetch_add(1, Ordering::Relaxed)));
            c.subscribe(f, QoS::AtMostOnce);
            let mut out = Vec::new();
            while let Some(m) = c.try_recv() {
                if m.retain && out.len() < limit {
                    out.push(render(&m, cfg.max_payload_bytes));
                }
            }
            Ok(json!({ "filter": f, "count": out.len(), "messages": out }))
        }
        "sample_messages" => {
            let f = s("filter").ok_or("filter is required")?;
            if !indimq::codec::valid_filter(f) {
                return Err("invalid topic filter".into());
            }
            readable(f)?;
            let max = a.get("max_messages").and_then(|v| v.as_u64()).unwrap_or(20).min(cfg.max_sample_messages as u64) as usize;
            let ms = a.get("timeout_ms").and_then(|v| v.as_u64()).unwrap_or(2000).min(cfg.max_sample_ms);
            let mut c = b.local_client(&format!("{MCP_CLIENT_ID}-s{}", inner.next_sampler.fetch_add(1, Ordering::Relaxed)));
            c.subscribe_with(f, indimq::SubOptions { retain_handling: 2, ..Default::default() });
            let mut out = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
            while out.len() < max {
                match tokio::time::timeout_at(deadline, c.recv()).await {
                    Ok(Some(m)) => out.push(render(&m, cfg.max_payload_bytes)),
                    _ => break,
                }
            }
            Ok(json!({ "filter": f, "count": out.len(), "window_ms": ms, "messages": out }))
        }
        "cluster_status" => Ok(json!({
            "enabled": !b.cluster_peers().is_empty(),
            "peers": b.cluster_peers().iter().map(|p| json!({ "address": p.address, "node": p.node, "connected": p.connected, "routes": p.routes, "forwarded": p.forwarded, "dropped": p.dropped, "queued": p.queued })).collect::<Vec<_>>(),
        })),
        #[cfg(feature = "sparkplug")]
        "sparkplug_state" => Ok(inner.sparkplug.as_ref().ok_or("sparkplug plugin not enabled")?.snapshot()),
        "publish" => {
            let topic = s("topic").ok_or("topic is required")?;
            if !indimq::codec::valid_topic(topic) {
                return Err("invalid topic".into());
            }
            if !cfg.publish_allow.iter().any(|p| covers(p, topic)) {
                return Err(format!("topic '{topic}' is outside mcp.publish_allow"));
            }
            let payload = s("payload").unwrap_or_default().to_string();
            let qos = QoS::from_u8(a.get("qos").and_then(|v| v.as_u64()).unwrap_or(0) as u8).map_err(|_| "qos must be 0, 1 or 2")?;
            let retain = a.get("retain").and_then(|v| v.as_bool()).unwrap_or(false);
            let mut props = Properties::default();
            if let Some(Value::Object(up)) = a.get("user_properties") {
                props.user_properties = up.iter().map(|(k, v)| (k.as_str().into(), v.as_str().unwrap_or_default().into())).collect();
            }
            props.user_properties.push(("published-by".into(), "mcp".into()));
            let from = ClientInfo::internal(MCP_CLIENT_ID);
            let ok = b.publish_as(&from, Message::new(topic, payload.into_bytes(), qos, retain, from.client_id.clone()).with_props(props));
            if ok {
                Ok(json!({ "published": true, "topic": topic, "qos": qos as u8, "retain": retain }))
            } else {
                Err("publish was rejected by a plugin".into())
            }
        }
        "kick_client" => {
            let id = s("client_id").ok_or("client_id is required")?;
            if b.kick(id) {
                Ok(json!({ "kicked": id }))
            } else {
                Err(format!("client '{id}' is not connected"))
            }
        }
        "list_bans" => Ok(json!({
            "bans": b.bans().iter().map(|x| json!({ "target": x.target.to_string(), "reason": x.reason, "seconds_left": x.remaining.map(|d| d.as_secs()) })).collect::<Vec<_>>(),
        })),
        "ban" | "unban" => {
            let value = s("value").ok_or("value is required")?;
            let target = match s("kind").ok_or("kind is required")? {
                "client_id" => indimq::BanTarget::ClientId(value.into()),
                "username" => indimq::BanTarget::Username(value.into()),
                "ip" => indimq::BanTarget::Ip(value.parse().map_err(|_| format!("'{value}' is not an IP address"))?),
                k => return Err(format!("unknown kind '{k}'")),
            };
            if name == "unban" {
                return if b.unban(&target) { Ok(json!({ "unbanned": target.to_string() })) } else { Err(format!("no ban on {target}")) };
            }
            let secs = a.get("seconds").and_then(|v| v.as_u64());
            b.ban(target.clone(), secs.map(Duration::from_secs), s("reason").unwrap_or("mcp"));
            Ok(json!({ "banned": target.to_string(), "seconds": secs }))
        }
        "acl_list" => {
            let st = inner.auth.as_ref().ok_or("auth plugin not enabled")?;
            Ok(json!({ "users": st.users(), "acl": st.rules(), "acl_default": st.default_permission() }))
        }
        "acl_add_rule" => {
            let st = inner.auth.as_ref().ok_or("auth plugin not enabled")?;
            let mut obj: Map<String, Value> = a.as_object().cloned().unwrap_or_default();
            let pos = obj.remove("position").and_then(|v| v.as_u64()).map(|v| v as usize);
            let rule: AclRule = serde_json::from_value(Value::Object(obj)).map_err(|e| format!("rule: {e}"))?;
            Ok(json!({ "id": st.add_rule(rule, pos)? }))
        }
        "acl_remove_rule" => {
            let st = inner.auth.as_ref().ok_or("auth plugin not enabled")?;
            let id = s("id").ok_or("id is required")?;
            if st.remove_rule(id) {
                Ok(json!({ "removed": id }))
            } else {
                Err(format!("no rule '{id}'"))
            }
        }
        _ => Err(format!("unknown tool '{name}'")),
    }
}

/// stdio ↔ HTTP bridge for MCP clients that only speak stdio (e.g. Claude
/// Desktop): reads JSON-RPC lines from stdin, POSTs them, prints replies.
///
/// For an `https://` endpoint with a private CA, set `INDIMQ_MCP_CA` to the
/// CA's PEM file.
pub async fn stdio_bridge(url: &str, token: &str) -> std::io::Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let ca = std::env::var_os("INDIMQ_MCP_CA").map(PathBuf::from);
    let connector = http::Connector::new(Some(http::client_tls(ca.as_deref(), None)?))?;
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut out = tokio::io::stdout();
    let auth = format!("Bearer {token}");
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let (status, body) = http::request(&connector, "POST", url, &[("Authorization", &auth)], line.as_bytes()).await?;
        if status == 200 && !body.is_empty() {
            out.write_all(&body).await?;
            out.write_all(b"\n").await?;
            out.flush().await?;
        } else if status >= 400 {
            eprintln!("indimq mcp: HTTP {status}: {}", String::from_utf8_lossy(&body));
        }
    }
    Ok(())
}
