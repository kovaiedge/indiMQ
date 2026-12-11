//! Rule engine plugin.
//!
//! The `on_publish` hook only checks whether any rule's `FROM` filter
//! matches and, if so, hands the message to a worker task over a bounded
//! channel. Parsing JSON, evaluating `WHERE` and running actions all happen
//! off the broker's hot path.
//!
//! ```toml
//! [[rules]]
//! name = "hot-chillers"
//! sql = '''
//!   SELECT clientid, payload.supply_temp AS t, timestamp
//!   FROM "plant/+/chiller/+/data"
//!   WHERE payload.supply_temp > 12
//! '''
//! actions = [
//!   { type = "republish", topic = "alerts/${clientid}", qos = 1 },
//!   { type = "connector", name = "cloud" },
//! ]
//! ```

pub mod sql;

use std::{
    cell::OnceCell,
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc, OnceLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use indimq::{BrokerHandle, ClientInfo, DisconnectReason, Flow, Hook, Message, QoS, WeakBrokerHandle};
use indimq_connectors::{Connector, ConnectorConfig, Outgoing};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sql::{Expr, Scope, Select, Statement};
use tokio::sync::mpsc;
use tracing::{debug, warn};

/// Client id prefix for messages the engine republishes; rules never see
/// these, which prevents a rule from feeding itself in a loop.
pub const RULE_CLIENT_PREFIX: &str = "$rule/";

/// A rule (`[[rules]]`): an SQL statement over messages, and what to do with its output.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RuleConfig {
    /// Rule name (logs, statistics).
    pub name: String,
    /// `SELECT ... FROM "topic/filter" WHERE ...`; see the rule engine docs.
    pub sql: String,
    /// Set to false to keep the rule but not run it.
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Actions for each output row (`[[rules.actions]]`).
    #[serde(default)]
    pub actions: Vec<ActionConfig>,
}

fn yes() -> bool {
    true
}

/// What a rule does with its output, chosen with `type`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ActionConfig {
    /// `type = "republish"`: publish the rule output back into the broker.
    Republish {
        /// Topic template, e.g. `alerts/${clientid}/${t}`.
        topic: String,
        /// QoS of the published message.
        #[serde(default)]
        qos: u8,
        /// Publish as retained.
        #[serde(default)]
        retain: bool,
    },
    /// `type = "connector"`: send the rule output to a named connector.
    Connector {
        /// The connector's `name`.
        name: String,
        /// Topic template; defaults to the source topic.
        #[serde(default)]
        topic: Option<String>,
    },
}

#[derive(Debug)]
pub struct Error(pub String);
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}

#[derive(Debug, Default)]
pub struct RuleStats {
    pub matched: AtomicU64,
    pub passed: AtomicU64,
    pub actions_ok: AtomicU64,
    pub actions_failed: AtomicU64,
}

enum Seg {
    Lit(String),
    Expr(Expr),
}

struct Template(Vec<Seg>);

impl Template {
    fn parse(src: &str) -> Result<Template, Error> {
        let mut segs = Vec::new();
        let mut rest = src;
        while let Some(i) = rest.find("${") {
            if i > 0 {
                segs.push(Seg::Lit(rest[..i].to_string()));
            }
            let end = rest[i..].find('}').ok_or_else(|| Error(format!("unclosed '${{' in template '{src}'")))? + i;
            let e = sql::parse_expr(&rest[i + 2..end]).map_err(|e| Error(format!("template '{src}': {e}")))?;
            segs.push(Seg::Expr(e));
            rest = &rest[end + 1..];
        }
        if !rest.is_empty() {
            segs.push(Seg::Lit(rest.to_string()));
        }
        Ok(Template(segs))
    }

    fn render(&self, s: &dyn Scope) -> String {
        let mut out = String::new();
        for seg in &self.0 {
            match seg {
                Seg::Lit(l) => out.push_str(l),
                Seg::Expr(e) => match sql::eval(e, s) {
                    Value::String(v) => out.push_str(&v),
                    Value::Null => {}
                    v => out.push_str(&v.to_string()),
                },
            }
        }
        out
    }
}

enum Act {
    Republish { topic: Template, qos: QoS, retain: bool, from: ClientInfo },
    Connector { conn: Arc<Connector>, topic: Option<Template> },
}

struct Rule {
    name: String,
    stmt: Statement,
    actions: Vec<Act>,
    stats: Arc<RuleStats>,
}

impl Rule {
    #[inline]
    fn matches(&self, topic: &str) -> bool {
        self.stmt.from.iter().any(|f| indimq::codec::matches(f, topic))
    }
}

enum Event {
    Publish { msg: Message, username: Option<Arc<str>>, peer: Option<String> },
    Client { topic: &'static str, client: ClientInfo, reason: Option<DisconnectReason> },
}

/// The enabled rules, compiled. Replaced as a whole when anything changes.
#[derive(Default)]
struct Compiled {
    rules: Vec<Rule>,
    /// At least one rule listens to normal (non-`$events`) topics.
    any_topic: bool,
    any_event: bool,
}

struct ConnEntry {
    /// `None` for connectors handed in already started (not editable here).
    cfg: Option<ConnectorConfig>,
    conn: Arc<Connector>,
}

struct Inner {
    compiled: RwLock<Arc<Compiled>>,
    any_topic: AtomicBool,
    any_event: AtomicBool,
    /// Every rule, enabled or not, in order.
    cfgs: Mutex<Vec<RuleConfig>>,
    conns: Mutex<Vec<ConnEntry>>,
    stats: Mutex<HashMap<String, Arc<RuleStats>>>,
    tx: mpsc::Sender<Event>,
    rx: Mutex<Option<mpsc::Receiver<Event>>>,
    broker: OnceLock<WeakBrokerHandle>,
    dropped: AtomicU64,
}

/// The rule engine: a broker hook, and (cloned) a handle to inspect and
/// change rules and connectors while the broker runs.
#[derive(Clone)]
pub struct RuleEngine(Arc<Inner>);

/// A rule as configured, with its counters.
#[derive(Debug, Clone, Serialize)]
pub struct RuleView {
    #[serde(flatten)]
    pub config: RuleConfig,
    pub matched: u64,
    pub passed: u64,
    pub actions_ok: u64,
    pub actions_failed: u64,
}

/// A connector with its counters.
#[derive(Debug, Clone, Serialize)]
pub struct ConnectorView {
    pub name: String,
    /// `mqtt`, `webhook`, `file` or `log`; `None` if started outside the engine.
    #[serde(rename = "type")]
    pub kind: Option<&'static str>,
    pub config: Option<ConnectorConfig>,
    pub editable: bool,
    pub sent: u64,
    pub failed: u64,
    pub dropped: u64,
    /// Rules that send to it.
    pub used_by: Vec<String>,
}

/// A message for [`RuleEngine::test`].
#[derive(Debug, Clone, Default)]
pub struct TestMessage {
    pub topic: String,
    pub payload: Vec<u8>,
    pub clientid: String,
    pub username: Option<String>,
    pub qos: u8,
    pub retain: bool,
}

/// Result of [`RuleEngine::test`].
#[derive(Debug, Clone, Serialize)]
pub struct TestResult {
    /// The topic matched the rule's `FROM`.
    pub matched: bool,
    /// The `WHERE` clause held (or there is none).
    pub passed: bool,
    /// What the actions would receive (the `SELECT` output; for `SELECT *`
    /// the payload, parsed as JSON when possible).
    pub output: Value,
    /// For each action: where the output would go.
    pub actions: Vec<String>,
}

fn compile(cfgs: &[RuleConfig], conns: &[ConnEntry], stats: &mut HashMap<String, Arc<RuleStats>>) -> Result<Compiled, Error> {
    let mut rules = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for c in cfgs {
        if c.name.trim().is_empty() {
            return Err(Error("rule name is required".into()));
        }
        if !seen.insert(c.name.as_str()) {
            return Err(Error(format!("duplicate rule name '{}'", c.name)));
        }
        let (stmt, actions) = compile_rule(c, conns)?;
        if !c.enabled {
            continue;
        }
        let st = stats.entry(c.name.clone()).or_default().clone();
        rules.push(Rule { name: c.name.clone(), stmt, actions, stats: st });
    }
    stats.retain(|k, _| seen.contains(k.as_str()));
    let any_topic = rules.iter().any(|r| r.stmt.from.iter().any(|f| !f.starts_with("$events/")));
    let any_event = rules.iter().any(|r| r.stmt.from.iter().any(|f| f.starts_with("$events/")));
    Ok(Compiled { rules, any_topic, any_event })
}

fn compile_rule(c: &RuleConfig, conns: &[ConnEntry]) -> Result<(Statement, Vec<Act>), Error> {
    let stmt = sql::parse(&c.sql).map_err(|e| Error(format!("rule '{}': {e}", c.name)))?;
    for f in &stmt.from {
        if !indimq::codec::valid_filter(f) {
            return Err(Error(format!("rule '{}': invalid topic filter '{f}'", c.name)));
        }
    }
    let mut actions = Vec::new();
    for a in &c.actions {
        actions.push(match a {
            ActionConfig::Republish { topic, qos, retain } => Act::Republish {
                topic: Template::parse(topic)?,
                qos: QoS::from_u8(*qos).map_err(|_| Error(format!("rule '{}': bad qos {qos}", c.name)))?,
                retain: *retain,
                from: ClientInfo::internal(&format!("{RULE_CLIENT_PREFIX}{}", c.name)),
            },
            ActionConfig::Connector { name, topic } => Act::Connector {
                conn: conns
                    .iter()
                    .find(|e| e.conn.name() == name)
                    .map(|e| e.conn.clone())
                    .ok_or_else(|| Error(format!("rule '{}': unknown connector '{name}'", c.name)))?,
                topic: topic.as_deref().map(Template::parse).transpose()?,
            },
        });
    }
    Ok((stmt, actions))
}

impl RuleEngine {
    /// Compile rules against connectors that are already running. Fails on
    /// SQL or template errors and unknown connectors.
    pub fn new(cfgs: Vec<RuleConfig>, connectors: &HashMap<String, Arc<Connector>>, queue: usize) -> Result<RuleEngine, Error> {
        let conns = connectors.values().map(|c| ConnEntry { cfg: None, conn: c.clone() }).collect();
        RuleEngine::build(cfgs, conns, queue)
    }

    /// Start `connectors` and compile `rules`; both can then be changed at
    /// runtime. Must be called inside a Tokio runtime.
    pub fn with_connectors(rules: Vec<RuleConfig>, connectors: Vec<ConnectorConfig>, queue: usize) -> Result<RuleEngine, Error> {
        let mut conns: Vec<ConnEntry> = Vec::new();
        for c in connectors {
            if conns.iter().any(|e| e.conn.name() == c.name) {
                return Err(Error(format!("duplicate connector name '{}'", c.name)));
            }
            let conn = indimq_connectors::start(c.clone()).map_err(|e| Error(format!("connector '{}': {e}", c.name)))?;
            conns.push(ConnEntry { cfg: Some(c), conn });
        }
        RuleEngine::build(rules, conns, queue)
    }

    fn build(cfgs: Vec<RuleConfig>, conns: Vec<ConnEntry>, queue: usize) -> Result<RuleEngine, Error> {
        let mut stats = HashMap::new();
        let compiled = compile(&cfgs, &conns, &mut stats)?;
        let (tx, rx) = mpsc::channel(queue.max(1));
        Ok(RuleEngine(Arc::new(Inner {
            any_topic: AtomicBool::new(compiled.any_topic),
            any_event: AtomicBool::new(compiled.any_event),
            compiled: RwLock::new(Arc::new(compiled)),
            cfgs: Mutex::new(cfgs),
            conns: Mutex::new(conns),
            stats: Mutex::new(stats),
            tx,
            rx: Mutex::new(Some(rx)),
            broker: OnceLock::new(),
            dropped: AtomicU64::new(0),
        })))
    }

    /// Per-rule counters of enabled rules, by rule name.
    pub fn stats(&self) -> Vec<(String, Arc<RuleStats>)> {
        self.0.compiled.read().rules.iter().map(|r| (r.name.clone(), r.stats.clone())).collect()
    }

    /// Events dropped because the engine's queue (`rule_queue`) was full.
    pub fn dropped(&self) -> u64 {
        self.0.dropped.load(Relaxed)
    }

    /// Every rule, enabled or not, with its counters.
    pub fn rules(&self) -> Vec<RuleView> {
        let stats = self.0.stats.lock();
        self.0
            .cfgs
            .lock()
            .iter()
            .map(|c| {
                let s = stats.get(&c.name);
                let g = |f: fn(&RuleStats) -> &AtomicU64| s.map(|s| f(s).load(Relaxed)).unwrap_or(0);
                RuleView {
                    config: c.clone(),
                    matched: g(|s| &s.matched),
                    passed: g(|s| &s.passed),
                    actions_ok: g(|s| &s.actions_ok),
                    actions_failed: g(|s| &s.actions_failed),
                }
            })
            .collect()
    }

    /// Rule configs (for saving).
    pub fn rule_configs(&self) -> Vec<RuleConfig> {
        self.0.cfgs.lock().clone()
    }

    /// Connectors started by the engine (for saving).
    pub fn connector_configs(&self) -> Vec<ConnectorConfig> {
        self.0.conns.lock().iter().filter_map(|e| e.cfg.clone()).collect()
    }

    /// Recompile with new rule configs; nothing changes if they do not compile.
    fn apply(&self, cfgs: Vec<RuleConfig>) -> Result<(), Error> {
        let conns = self.0.conns.lock();
        let mut stats = self.0.stats.lock();
        let compiled = compile(&cfgs, &conns, &mut stats)?;
        self.0.any_topic.store(compiled.any_topic, Relaxed);
        self.0.any_event.store(compiled.any_event, Relaxed);
        *self.0.compiled.write() = Arc::new(compiled);
        *self.0.cfgs.lock() = cfgs;
        Ok(())
    }

    /// Add a rule, or replace the one named `replace` (keeping its counters
    /// if the name stays the same).
    pub fn upsert_rule(&self, rule: RuleConfig, replace: Option<&str>) -> Result<(), Error> {
        let mut cfgs = self.0.cfgs.lock().clone();
        match replace {
            Some(r) => {
                let i = cfgs.iter().position(|c| c.name == r).ok_or_else(|| Error(format!("no rule named '{r}'")))?;
                cfgs[i] = rule;
            }
            None => cfgs.push(rule),
        }
        self.apply(cfgs)
    }

    pub fn remove_rule(&self, name: &str) -> Result<(), Error> {
        let mut cfgs = self.0.cfgs.lock().clone();
        let n = cfgs.len();
        cfgs.retain(|c| c.name != name);
        if cfgs.len() == n {
            return Err(Error(format!("no rule named '{name}'")));
        }
        self.apply(cfgs)
    }

    pub fn set_rule_enabled(&self, name: &str, enabled: bool) -> Result<(), Error> {
        let mut cfgs = self.0.cfgs.lock().clone();
        cfgs.iter_mut().find(|c| c.name == name).ok_or_else(|| Error(format!("no rule named '{name}'")))?.enabled = enabled;
        self.apply(cfgs)
    }

    /// Zero a rule's counters.
    pub fn reset_stats(&self, name: &str) -> bool {
        match self.0.stats.lock().get(name) {
            Some(s) => {
                for c in [&s.matched, &s.passed, &s.actions_ok, &s.actions_failed] {
                    c.store(0, Relaxed);
                }
                true
            }
            None => self.0.cfgs.lock().iter().any(|c| c.name == name),
        }
    }

    /// Every connector with its counters.
    pub fn connectors(&self) -> Vec<ConnectorView> {
        let cfgs = self.0.cfgs.lock();
        self.0
            .conns
            .lock()
            .iter()
            .map(|e| {
                let name = e.conn.name().to_string();
                let used_by = cfgs
                    .iter()
                    .filter(|r| r.actions.iter().any(|a| matches!(a, ActionConfig::Connector { name: n, .. } if *n == name)))
                    .map(|r| r.name.clone())
                    .collect();
                ConnectorView {
                    kind: e.cfg.as_ref().map(|c| c.kind.name()),
                    config: e.cfg.clone(),
                    editable: e.cfg.is_some(),
                    sent: e.conn.stats.sent.load(Relaxed),
                    failed: e.conn.stats.failed.load(Relaxed),
                    dropped: e.conn.stats.dropped.load(Relaxed),
                    used_by,
                    name,
                }
            })
            .collect()
    }

    /// Start a connector, or replace the one named `replace` (rules that use
    /// it switch over). Must be called inside a Tokio runtime.
    pub fn upsert_connector(&self, cfg: ConnectorConfig, replace: Option<&str>) -> Result<(), Error> {
        if cfg.name.trim().is_empty() {
            return Err(Error("connector name is required".into()));
        }
        {
            let conns = self.0.conns.lock();
            if let Some(r) = replace {
                let e = conns.iter().find(|e| e.conn.name() == r).ok_or_else(|| Error(format!("no connector named '{r}'")))?;
                if e.cfg.is_none() {
                    return Err(Error(format!("connector '{r}' was not configured here and cannot be edited")));
                }
                if r != cfg.name && self.0.cfgs.lock().iter().any(|c| c.actions.iter().any(|a| matches!(a, ActionConfig::Connector { name, .. } if name == r)))
                {
                    return Err(Error(format!("connector '{r}' is used by rules; it cannot be renamed")));
                }
            }
            if replace != Some(cfg.name.as_str()) && conns.iter().any(|e| e.conn.name() == cfg.name) {
                return Err(Error(format!("a connector named '{}' already exists", cfg.name)));
            }
        }
        let conn = indimq_connectors::start(cfg.clone()).map_err(|e| Error(format!("connector '{}': {e}", cfg.name)))?;
        {
            let mut conns = self.0.conns.lock();
            match replace.and_then(|r| conns.iter().position(|e| e.conn.name() == r)) {
                Some(i) => conns[i] = ConnEntry { cfg: Some(cfg), conn },
                None => conns.push(ConnEntry { cfg: Some(cfg), conn }),
            }
        }
        // Rules hold the connector itself: recompile so they use the new one.
        let cfgs = self.0.cfgs.lock().clone();
        self.apply(cfgs)
    }

    /// Replace every rule and every connector this engine started (restore
    /// from a backup). Connectors handed in already started are kept.
    /// Nothing changes if the new set does not compile.
    pub fn replace_all(&self, rules: Vec<RuleConfig>, connectors: Vec<ConnectorConfig>) -> Result<(), Error> {
        let mut conns: Vec<ConnEntry> = self.0.conns.lock().iter().filter(|e| e.cfg.is_none()).map(|e| ConnEntry { cfg: None, conn: e.conn.clone() }).collect();
        for c in connectors {
            if conns.iter().any(|e| e.conn.name() == c.name) {
                return Err(Error(format!("duplicate connector name '{}'", c.name)));
            }
            let conn = indimq_connectors::start(c.clone()).map_err(|e| Error(format!("connector '{}': {e}", c.name)))?;
            conns.push(ConnEntry { cfg: Some(c), conn });
        }
        let mut stats = self.0.stats.lock();
        let compiled = compile(&rules, &conns, &mut stats)?;
        *self.0.conns.lock() = conns;
        self.0.any_topic.store(compiled.any_topic, Relaxed);
        self.0.any_event.store(compiled.any_event, Relaxed);
        *self.0.compiled.write() = Arc::new(compiled);
        *self.0.cfgs.lock() = rules;
        Ok(())
    }

    /// Stop and remove a connector that no rule uses.
    pub fn remove_connector(&self, name: &str) -> Result<(), Error> {
        let users: Vec<String> = self
            .0
            .cfgs
            .lock()
            .iter()
            .filter(|c| c.actions.iter().any(|a| matches!(a, ActionConfig::Connector { name: n, .. } if n == name)))
            .map(|c| c.name.clone())
            .collect();
        if !users.is_empty() {
            return Err(Error(format!("connector '{name}' is used by rule(s) {}", users.join(", "))));
        }
        let mut conns = self.0.conns.lock();
        let n = conns.len();
        conns.retain(|e| e.conn.name() != name);
        if conns.len() == n {
            return Err(Error(format!("no connector named '{name}'")));
        }
        Ok(())
    }

    /// Dry-run a rule's SQL (and actions' topic templates) on one message.
    /// Nothing is published or sent.
    pub fn test(&self, rule: &RuleConfig, m: &TestMessage) -> Result<TestResult, Error> {
        let conns = self.0.conns.lock();
        let (stmt, actions) = compile_rule(rule, &conns)?;
        drop(conns);
        let payload = Bytes::copy_from_slice(&m.payload);
        let (topic, qos, retain) = (m.topic.as_str(), m.qos, m.retain);
        let ctx = Ctx {
            topic,
            payload: &payload,
            json: OnceCell::new(),
            clientid: &m.clientid,
            username: m.username.as_deref(),
            peerhost: None,
            qos,
            retain,
            timestamp: millis(SystemTime::now()),
            props: None,
        };
        let matched = stmt.from.iter().any(|f| indimq::codec::matches(f, topic));
        let passed = stmt.filter.as_ref().is_none_or(|w| sql::truthy(&sql::eval(w, &ctx)));
        let (output, out) = match &stmt.select {
            Select::Star => (ctx.payload_json().clone(), None),
            Select::Fields(f) => {
                let o = sql::project(f, &ctx);
                (Value::Object(o.clone()), Some(o))
            }
        };
        let scope = WithOut { ctx: &ctx, out: out.as_ref() };
        let actions = actions
            .iter()
            .map(|a| match a {
                Act::Republish { topic, qos, retain, .. } => {
                    format!("republish to '{}' (QoS {}{})", topic.render(&scope), *qos as u8, if *retain { ", retained" } else { "" })
                }
                Act::Connector { conn, topic } => {
                    format!("connector '{}', topic '{}'", conn.name(), topic.as_ref().map(|t| t.render(&scope)).unwrap_or_else(|| ctx.topic.to_string()))
                }
            })
            .collect();
        Ok(TestResult { matched, passed, output, actions })
    }

    fn submit(&self, e: Event) {
        if self.0.tx.try_send(e).is_err() {
            self.0.dropped.fetch_add(1, Relaxed);
        }
    }
}

impl Hook for RuleEngine {
    fn name(&self) -> &str {
        "rule-engine"
    }

    fn on_start(&self, broker: &BrokerHandle) {
        let _ = self.0.broker.set(broker.downgrade());
        let Some(rx) = self.0.rx.lock().take() else {
            return;
        };
        tokio::spawn(worker(self.0.clone(), rx));
    }

    #[inline]
    fn on_publish(&self, client: &ClientInfo, msg: &mut Message) -> Flow {
        if !self.0.any_topic.load(Relaxed) || client.client_id.starts_with(RULE_CLIENT_PREFIX) {
            return Flow::Continue;
        }
        if self.0.compiled.read().rules.iter().any(|r| r.matches(&msg.topic)) {
            self.submit(Event::Publish { msg: msg.clone(), username: client.username.clone(), peer: client.peer.map(|p| p.to_string()) });
        }
        Flow::Continue
    }

    fn on_connected(&self, client: &ClientInfo) {
        if self.0.any_event.load(Relaxed) {
            self.submit(Event::Client { topic: "$events/client_connected", client: client.clone(), reason: None });
        }
    }

    fn on_disconnected(&self, client: &ClientInfo, reason: DisconnectReason) {
        if self.0.any_event.load(Relaxed) {
            self.submit(Event::Client { topic: "$events/client_disconnected", client: client.clone(), reason: Some(reason) });
        }
    }
}

/// Variables visible to SQL: rule output fields shadow message fields.
struct Ctx<'a> {
    topic: &'a str,
    payload: &'a Bytes,
    json: OnceCell<Value>,
    clientid: &'a str,
    username: Option<&'a str>,
    peerhost: Option<&'a str>,
    qos: u8,
    retain: bool,
    timestamp: u64,
    props: Option<&'a indimq::Properties>,
}

/// Rule output fields shadow message fields (used by templates).
struct WithOut<'a> {
    ctx: &'a Ctx<'a>,
    out: Option<&'a Map<String, Value>>,
}

impl Scope for WithOut<'_> {
    fn var(&self, name: &str) -> Value {
        match self.out.and_then(|o| o.get(name)) {
            Some(v) => v.clone(),
            None => self.ctx.var(name),
        }
    }
}

impl Ctx<'_> {
    /// `payload` as JSON: Sparkplug B topics are decoded from protobuf,
    /// everything else is parsed as JSON, then UTF-8 text, else null.
    fn payload_json(&self) -> &Value {
        self.json.get_or_init(|| {
            #[cfg(feature = "sparkplug")]
            if self.topic.starts_with("spBv1.0/") && !self.topic.starts_with("spBv1.0/STATE/") {
                if let Some(v) = indimq_sparkplug::decode_to_json(self.payload) {
                    return v;
                }
            }
            match serde_json::from_slice(self.payload) {
                Ok(v) => v,
                Err(_) => match std::str::from_utf8(self.payload) {
                    Ok(s) => Value::String(s.to_string()),
                    Err(_) => Value::Null,
                },
            }
        })
    }
}

impl Scope for Ctx<'_> {
    fn var(&self, name: &str) -> Value {
        match name {
            "payload" => self.payload_json().clone(),
            "topic" => Value::String(self.topic.into()),
            "clientid" => Value::String(self.clientid.into()),
            "username" => self.username.map(|u| Value::String(u.into())).unwrap_or(Value::Null),
            "peerhost" => self.peerhost.map(|u| Value::String(u.into())).unwrap_or(Value::Null),
            "qos" => Value::from(self.qos),
            "retain" => Value::Bool(self.retain),
            "timestamp" => Value::from(self.timestamp),
            "payload_raw" => Value::String(String::from_utf8_lossy(self.payload).into_owned()),
            "user_properties" => match self.props {
                Some(p) => Value::Object(p.user_properties.iter().map(|(k, v)| (k.to_string(), Value::String(v.to_string()))).collect()),
                None => Value::Object(Map::new()),
            },
            "content_type" => self.props.and_then(|p| p.content_type.as_ref()).map(|v| Value::String(v.to_string())).unwrap_or(Value::Null),
            "response_topic" => self.props.and_then(|p| p.response_topic.as_ref()).map(|v| Value::String(v.to_string())).unwrap_or(Value::Null),
            _ => Value::Null,
        }
    }
}

fn millis(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

async fn worker(inner: Arc<Inner>, mut rx: mpsc::Receiver<Event>) {
    while let Some(ev) = rx.recv().await {
        let Some(b) = inner.broker.get().and_then(|w| w.upgrade()) else {
            return;
        };
        let rules = inner.compiled.read().clone();
        let rules = &rules.rules;
        match ev {
            Event::Publish { msg, username, peer } => {
                let ctx = Ctx {
                    topic: &msg.topic,
                    payload: &msg.payload,
                    json: OnceCell::new(),
                    clientid: &msg.from,
                    username: username.as_deref(),
                    peerhost: peer.as_deref(),
                    qos: msg.qos as u8,
                    retain: msg.retain,
                    timestamp: millis(msg.timestamp),
                    props: msg.props.as_deref(),
                };
                run_rules(rules, &b, ctx, msg.qos);
            }
            Event::Client { topic, client, reason } => {
                let peer = client.peer.map(|p| p.to_string());
                let ts = millis(SystemTime::now());
                let body = json!({
                    "event": topic.trim_start_matches("$events/"),
                    "clientid": &*client.client_id,
                    "username": client.username.as_deref(),
                    "peerhost": peer,
                    "reason": reason.map(|r| format!("{r:?}")),
                    "timestamp": ts,
                });
                let payload = Bytes::from(serde_json::to_vec(&body).unwrap_or_default());
                let ctx = Ctx {
                    topic,
                    payload: &payload,
                    json: OnceCell::from(body),
                    clientid: &client.client_id,
                    username: client.username.as_deref(),
                    peerhost: peer.as_deref(),
                    qos: 0,
                    retain: false,
                    timestamp: ts,
                    props: None,
                };
                run_rules(rules, &b, ctx, QoS::AtMostOnce);
            }
        }
    }
}

fn run_rules(rules: &[Rule], broker: &BrokerHandle, ctx: Ctx<'_>, src_qos: QoS) {
    for r in rules.iter().filter(|r| r.matches(ctx.topic)) {
        r.stats.matched.fetch_add(1, Relaxed);
        if let Some(w) = &r.stmt.filter {
            if !sql::truthy(&sql::eval(w, &ctx)) {
                continue;
            }
        }
        r.stats.passed.fetch_add(1, Relaxed);
        // SELECT * forwards the original bytes untouched (binary-safe).
        let (payload, out) = match &r.stmt.select {
            Select::Star => (ctx.payload.clone(), None),
            Select::Fields(f) => {
                let o = sql::project(f, &ctx);
                (Bytes::from(serde_json::to_vec(&o).unwrap_or_default()), Some(o))
            }
        };
        let scope = WithOut { ctx: &ctx, out: out.as_ref() };
        for a in &r.actions {
            let ok = match a {
                Act::Republish { topic, qos, retain, from } => {
                    let t = topic.render(&scope);
                    if !indimq::codec::valid_topic(&t) {
                        warn!(rule = %r.name, topic = %t, "republish: rendered topic is invalid");
                        false
                    } else {
                        broker.publish_as(from, Message::new(t, payload.clone(), *qos, *retain, from.client_id.clone()))
                    }
                }
                Act::Connector { conn, topic } => conn.send(Outgoing {
                    topic: topic.as_ref().map(|t| t.render(&scope)).unwrap_or_else(|| ctx.topic.to_string()),
                    payload: payload.clone(),
                    qos: src_qos,
                    retain: false,
                    props: None,
                }),
            };
            let c = if ok { &r.stats.actions_ok } else { &r.stats.actions_failed };
            c.fetch_add(1, Relaxed);
        }
        debug!(rule = %r.name, topic = %ctx.topic, "rule fired");
    }
}
