//! Sparkplug B plugin.
//!
//! Watches `spBv1.0/#` and, off the broker's hot path:
//!
//! * decodes payloads (protobuf → typed JSON, including arrays, DataSets,
//!   Templates and PropertySets);
//! * tracks edge node and device state from BIRTH/DEATH certificates and
//!   publishes it as retained JSON under `state_prefix`;
//! * validates sequence numbers (0–255 wrap) and `bdSeq` on NDEATH, so a
//!   stale NDEATH from an old connection does not mark a live node offline;
//! * resolves metric aliases in DATA messages using the BIRTH certificate;
//! * on a sequence gap, unknown alias or DATA before BIRTH, emits an event
//!   and (optionally, rate-limited) sends the node a Rebirth NCMD;
//! * optionally mirrors every message as JSON (`json_prefix`) and every
//!   metric as its own retained topic (`metric_prefix`), giving a Unified
//!   Namespace view such as `uns/<group>/<edge>/<device>/<metric>`.
//!
//! ```toml
//! [sparkplug]
//! json_prefix = "spJSON"
//! metric_prefix = "uns"
//! rebirth_on_error = true
//! ```

pub mod json;
pub mod proto;

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use indimq::{BrokerHandle, ClientInfo, Flow, Hook, Message, QoS, WeakBrokerHandle};
use parking_lot::Mutex;
use prost::Message as _;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::{debug, warn};

pub use json::AliasMap;
pub use proto::Payload;

pub const NAMESPACE: &str = "spBv1.0";
/// Client id used for messages this plugin publishes.
pub const PLUGIN_CLIENT: &str = "$sparkplug";

/// The `[sparkplug]` section: Sparkplug B awareness (edge node state, metrics as plain topics).
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct SparkplugConfig {
    /// Prefix for the retained JSON state of each edge node and device.
    pub state_prefix: String,
    /// Topic for diagnostic events (sequence gaps, stale deaths, decode errors).
    pub events_topic: String,
    /// Mirror every Sparkplug message as JSON under this prefix. Off when unset.
    pub json_prefix: Option<String>,
    /// Publish each metric to `<prefix>/<group>/<edge>[/<device>]/<metric>`
    /// (a Unified Namespace). Off when unset.
    pub metric_prefix: Option<String>,
    /// Retain the per-metric messages.
    pub retain_metrics: bool,
    /// Send `Node Control/Rebirth` when an edge node's state is inconsistent.
    pub rebirth_on_error: bool,
    /// Minimum seconds between rebirth requests to the same edge node.
    pub rebirth_interval_secs: u64,
    /// Drop `spBv1.0` messages (except STATE) whose payload is not valid
    /// Sparkplug protobuf. Decodes on the publish path.
    pub validate_payloads: bool,
    /// Messages buffered for the Sparkplug worker before new ones are dropped.
    pub queue: usize,
    /// Edge nodes tracked; messages for further new nodes are ignored.
    pub max_nodes: usize,
}

impl Default for SparkplugConfig {
    fn default() -> Self {
        SparkplugConfig {
            state_prefix: "$sparkplug/state".into(),
            events_topic: "$sparkplug/events".into(),
            json_prefix: None,
            metric_prefix: None,
            retain_metrics: true,
            rebirth_on_error: true,
            rebirth_interval_secs: 30,
            validate_payloads: false,
            queue: 65_536,
            max_nodes: 100_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    NBirth,
    NDeath,
    DBirth,
    DDeath,
    NData,
    DData,
    NCmd,
    DCmd,
}

impl Kind {
    fn parse(s: &str) -> Option<Kind> {
        Some(match s {
            "NBIRTH" => Kind::NBirth,
            "NDEATH" => Kind::NDeath,
            "DBIRTH" => Kind::DBirth,
            "DDEATH" => Kind::DDeath,
            "NDATA" => Kind::NData,
            "DDATA" => Kind::DData,
            "NCMD" => Kind::NCmd,
            "DCMD" => Kind::DCmd,
            _ => return None,
        })
    }
    fn as_str(self) -> &'static str {
        match self {
            Kind::NBirth => "NBIRTH",
            Kind::NDeath => "NDEATH",
            Kind::DBirth => "DBIRTH",
            Kind::DDeath => "DDEATH",
            Kind::NData => "NDATA",
            Kind::DData => "DDATA",
            Kind::NCmd => "NCMD",
            Kind::DCmd => "DCMD",
        }
    }
    /// Messages that carry (and advance) the edge node's `seq`.
    fn sequenced(self) -> bool {
        matches!(self, Kind::NBirth | Kind::DBirth | Kind::DDeath | Kind::NData | Kind::DData)
    }
}

/// A parsed Sparkplug topic.
#[derive(Debug, PartialEq, Eq)]
pub enum SpTopic<'a> {
    State { host: &'a str },
    Node { group: &'a str, kind: Kind, edge: &'a str, device: Option<&'a str> },
}

pub fn parse_topic(t: &str) -> Option<SpTopic<'_>> {
    let rest = t.strip_prefix("spBv1.0/")?;
    let parts: Vec<&str> = rest.split('/').collect();
    match parts.as_slice() {
        ["STATE", host] => Some(SpTopic::State { host }),
        [group, kind, edge] => Some(SpTopic::Node { group, kind: Kind::parse(kind)?, edge, device: None }),
        [group, kind, edge, device] => {
            let kind = Kind::parse(kind)?;
            matches!(kind, Kind::DBirth | Kind::DDeath | Kind::DData | Kind::DCmd).then_some(SpTopic::Node { group, kind, edge, device: Some(device) })
        }
        _ => None,
    }
}

pub fn decode(payload: &[u8]) -> Result<Payload, prost::DecodeError> {
    Payload::decode(payload)
}

/// Decode a Sparkplug payload to JSON without BIRTH context.
pub fn decode_to_json(payload: &[u8]) -> Option<Value> {
    decode(payload).ok().map(|p| json::payload(&p, None))
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Encode an NCMD asking an edge node to re-publish its BIRTH certificates.
pub fn rebirth_command() -> Bytes {
    let p = Payload {
        timestamp: Some(now_ms()),
        metrics: vec![proto::Metric {
            name: Some("Node Control/Rebirth".into()),
            timestamp: Some(now_ms()),
            datatype: Some(proto::datatype::BOOLEAN),
            value: Some(proto::MetricValue::BooleanValue(true)),
            ..Default::default()
        }],
        seq: None,
        uuid: None,
        body: None,
    };
    Bytes::from(p.encode_to_vec())
}

#[derive(Debug, Default)]
struct DeviceState {
    online: bool,
    last_birth: Option<u64>,
}

#[derive(Debug, Default)]
struct NodeState {
    online: bool,
    bd_seq: Option<u64>,
    last_seq: Option<u64>,
    last_birth: Option<u64>,
    aliases: AliasMap,
    devices: HashMap<String, DeviceState>,
    last_rebirth_request: Option<Instant>,
}

#[derive(Debug, Default)]
pub struct SparkplugStats {
    pub messages: AtomicU64,
    pub decode_errors: AtomicU64,
    pub seq_errors: AtomicU64,
    pub rebirths_requested: AtomicU64,
    pub dropped_invalid: AtomicU64,
}

type Queued = (Arc<str>, Message);

pub struct SparkplugPlugin {
    cfg: Arc<SparkplugConfig>,
    tx: mpsc::Sender<Queued>,
    rx: Mutex<Option<mpsc::Receiver<Queued>>>,
    state: Arc<Mutex<HashMap<(String, String), NodeState>>>,
    broker: Arc<OnceLock<WeakBrokerHandle>>,
    pub stats: Arc<SparkplugStats>,
}

impl SparkplugPlugin {
    pub fn new(cfg: SparkplugConfig) -> SparkplugPlugin {
        let (tx, rx) = mpsc::channel(cfg.queue.max(16));
        SparkplugPlugin { cfg: Arc::new(cfg), tx, rx: Mutex::new(Some(rx)), state: Arc::default(), broker: Arc::default(), stats: Arc::default() }
    }

    /// Current node/device state as JSON (for admin tooling).
    pub fn snapshot(&self) -> Value {
        let st = self.state.lock();
        let mut out = serde_json::Map::new();
        for ((g, e), n) in st.iter() {
            out.insert(format!("{g}/{e}"), node_json(n));
        }
        Value::Object(out)
    }
}

fn node_json(n: &NodeState) -> Value {
    json!({
        "online": n.online,
        "bdSeq": n.bd_seq,
        "seq": n.last_seq,
        "last_birth": n.last_birth,
        "metrics": n.aliases.len(),
        "devices": n.devices.iter().map(|(k, d)| (k.clone(), json!({"online": d.online, "last_birth": d.last_birth}))).collect::<serde_json::Map<_, _>>(),
    })
}

impl Hook for SparkplugPlugin {
    fn name(&self) -> &str {
        "sparkplug"
    }

    fn on_start(&self, broker: &BrokerHandle) {
        let _ = self.broker.set(broker.downgrade());
        let Some(rx) = self.rx.lock().take() else { return };
        let w = Worker { cfg: self.cfg.clone(), state: self.state.clone(), broker: self.broker.clone(), stats: self.stats.clone() };
        tokio::spawn(w.run(rx));
    }

    #[inline]
    fn on_publish(&self, client: &ClientInfo, msg: &mut Message) -> Flow {
        if !msg.topic.starts_with("spBv1.0/") || &*client.client_id == PLUGIN_CLIENT {
            return Flow::Continue;
        }
        if self.cfg.validate_payloads && !msg.topic.starts_with("spBv1.0/STATE/") && decode(&msg.payload).is_err() {
            self.stats.dropped_invalid.fetch_add(1, Ordering::Relaxed);
            debug!(topic = %msg.topic, client = %client.client_id, "dropping invalid Sparkplug payload");
            return Flow::Drop;
        }
        let _ = self.tx.try_send((client.client_id.clone(), msg.clone()));
        Flow::Continue
    }
}

struct Worker {
    cfg: Arc<SparkplugConfig>,
    state: Arc<Mutex<HashMap<(String, String), NodeState>>>,
    broker: Arc<OnceLock<WeakBrokerHandle>>,
    stats: Arc<SparkplugStats>,
}

fn bd_seq_of(p: &Payload) -> Option<u64> {
    p.metrics.iter().find(|m| m.name.as_deref() == Some("bdSeq")).and_then(|m| match &m.value {
        Some(proto::MetricValue::LongValue(v)) => Some(*v),
        Some(proto::MetricValue::IntValue(v)) => Some(*v as u64),
        _ => None,
    })
}

fn sanitize(name: &str) -> String {
    name.replace(['+', '#'], "_").trim_matches('/').to_string()
}

impl Worker {
    async fn run(self, mut rx: mpsc::Receiver<(Arc<str>, Message)>) {
        while let Some((client, msg)) = rx.recv().await {
            let Some(b) = self.broker.get().and_then(|w| w.upgrade()) else { return };
            self.stats.messages.fetch_add(1, Ordering::Relaxed);
            self.handle(&b, &client, &msg);
        }
    }

    fn publish(&self, b: &BrokerHandle, topic: String, payload: Vec<u8>, retain: bool) {
        let from = ClientInfo::internal(PLUGIN_CLIENT);
        b.publish_as(&from, Message::new(topic, payload, QoS::AtMostOnce, retain, from.client_id.clone()));
    }

    fn event(&self, b: &BrokerHandle, kind: &str, group: &str, edge: &str, device: Option<&str>, extra: Value) {
        warn!(event = kind, group, edge, device, "sparkplug: {extra}");
        let mut e = json!({ "event": kind, "group": group, "edge": edge, "device": device, "timestamp": now_ms() });
        if let (Value::Object(o), Value::Object(x)) = (&mut e, extra) {
            o.extend(x);
        }
        self.publish(b, self.cfg.events_topic.clone(), serde_json::to_vec(&e).unwrap_or_default(), false);
    }

    fn request_rebirth(&self, b: &BrokerHandle, group: &str, edge: &str, n: &mut NodeState) {
        if !self.cfg.rebirth_on_error {
            return;
        }
        let iv = Duration::from_secs(self.cfg.rebirth_interval_secs);
        if n.last_rebirth_request.is_some_and(|t| t.elapsed() < iv) {
            return;
        }
        n.last_rebirth_request = Some(Instant::now());
        self.stats.rebirths_requested.fetch_add(1, Ordering::Relaxed);
        let from = ClientInfo::internal(PLUGIN_CLIENT);
        b.publish_as(&from, Message::new(format!("{NAMESPACE}/{group}/NCMD/{edge}"), rebirth_command(), QoS::AtMostOnce, false, from.client_id.clone()));
    }

    fn publish_state(&self, b: &BrokerHandle, group: &str, edge: &str, n: &NodeState) {
        let p = &self.cfg.state_prefix;
        self.publish(b, format!("{p}/{group}/{edge}"), serde_json::to_vec(&node_json(n)).unwrap_or_default(), true);
    }

    fn publish_device_state(&self, b: &BrokerHandle, group: &str, edge: &str, dev: &str, d: &DeviceState) {
        let p = &self.cfg.state_prefix;
        let body = json!({"online": d.online, "last_birth": d.last_birth});
        self.publish(b, format!("{p}/{group}/{edge}/{dev}"), serde_json::to_vec(&body).unwrap_or_default(), true);
    }

    fn handle(&self, b: &BrokerHandle, client: &str, msg: &Message) {
        let Some(SpTopic::Node { group, kind, edge, device }) = parse_topic(&msg.topic) else { return };
        let payload = match decode(&msg.payload) {
            Ok(p) => p,
            Err(e) => {
                self.stats.decode_errors.fetch_add(1, Ordering::Relaxed);
                self.event(b, "decode_error", group, edge, device, json!({ "type": kind.as_str(), "client": client, "error": e.to_string() }));
                return;
            }
        };
        let mut states = self.state.lock();
        let key = (group.to_string(), edge.to_string());
        if !states.contains_key(&key) && states.len() >= self.cfg.max_nodes {
            self.event(b, "node_limit_reached", group, edge, device, json!({ "max_nodes": self.cfg.max_nodes }));
            return;
        }
        let n = states.entry(key).or_default();

        // Sequence checks.
        if kind.sequenced() {
            match payload.seq {
                None => self.event(b, "missing_seq", group, edge, device, json!({ "type": kind.as_str() })),
                Some(seq) => {
                    if kind == Kind::NBirth {
                        if seq != 0 {
                            self.event(b, "birth_seq_not_zero", group, edge, None, json!({ "seq": seq }));
                        }
                    } else if !n.online {
                        self.event(b, "message_before_birth", group, edge, device, json!({ "type": kind.as_str() }));
                        self.request_rebirth(b, group, edge, n);
                    } else if let Some(last) = n.last_seq {
                        let expected = (last + 1) % 256;
                        if seq != expected {
                            self.stats.seq_errors.fetch_add(1, Ordering::Relaxed);
                            self.event(b, "seq_gap", group, edge, device, json!({ "type": kind.as_str(), "expected": expected, "got": seq }));
                            self.request_rebirth(b, group, edge, n);
                        }
                    }
                    n.last_seq = Some(seq);
                }
            }
        }

        match kind {
            Kind::NBirth => {
                n.online = true;
                n.bd_seq = bd_seq_of(&payload);
                n.last_birth = Some(payload.timestamp.unwrap_or_else(now_ms));
                n.aliases.clear();
                // A new NBIRTH means devices must re-birth too.
                for d in n.devices.values_mut() {
                    d.online = false;
                }
                for m in &payload.metrics {
                    if let (Some(a), Some(name)) = (m.alias, &m.name) {
                        n.aliases.insert(a, (name.clone(), m.datatype.unwrap_or(0)));
                    }
                }
                self.publish_state(b, group, edge, n);
            }
            Kind::NDeath => {
                let bd = bd_seq_of(&payload);
                if n.bd_seq.is_some() && bd.is_some() && n.bd_seq != bd {
                    self.event(b, "stale_death_ignored", group, edge, None, json!({ "bdSeq": bd, "current_bdSeq": n.bd_seq }));
                    return;
                }
                n.online = false;
                for d in n.devices.values_mut() {
                    d.online = false;
                }
                self.publish_state(b, group, edge, n);
                for (name, d) in &n.devices {
                    self.publish_device_state(b, group, edge, name, d);
                }
            }
            Kind::DBirth => {
                let dev = device.unwrap_or_default();
                for m in &payload.metrics {
                    if let (Some(a), Some(name)) = (m.alias, &m.name) {
                        n.aliases.insert(a, (name.clone(), m.datatype.unwrap_or(0)));
                    }
                }
                let d = n.devices.entry(dev.to_string()).or_default();
                d.online = true;
                d.last_birth = Some(payload.timestamp.unwrap_or_else(now_ms));
                self.publish_device_state(b, group, edge, dev, d);
                self.publish_state(b, group, edge, n);
            }
            Kind::DDeath => {
                let dev = device.unwrap_or_default();
                let d = n.devices.entry(dev.to_string()).or_default();
                d.online = false;
                self.publish_device_state(b, group, edge, dev, d);
                self.publish_state(b, group, edge, n);
            }
            Kind::NData | Kind::DData => {
                if let Some(dev) = device {
                    if !n.devices.get(dev).is_some_and(|d| d.online) && n.online {
                        self.event(b, "device_data_before_birth", group, edge, Some(dev), json!({}));
                        self.request_rebirth(b, group, edge, n);
                    }
                }
                let unknown: Vec<u64> =
                    payload.metrics.iter().filter(|m| m.name.is_none()).filter_map(|m| m.alias).filter(|a| !n.aliases.contains_key(a)).collect();
                if !unknown.is_empty() {
                    self.event(b, "unknown_alias", group, edge, device, json!({ "aliases": unknown }));
                    self.request_rebirth(b, group, edge, n);
                }
            }
            Kind::NCmd | Kind::DCmd => {}
        }

        // JSON mirror and per-metric (UNS) topics, with aliases resolved.
        let aliases = &n.aliases;
        if let Some(prefix) = &self.cfg.json_prefix {
            let mut j = json::payload(&payload, Some(aliases));
            if let Value::Object(o) = &mut j {
                o.insert("client".into(), json!(client));
            }
            let t = match device {
                Some(d) => format!("{prefix}/{group}/{}/{edge}/{d}", kind.as_str()),
                None => format!("{prefix}/{group}/{}/{edge}", kind.as_str()),
            };
            self.publish(b, t, serde_json::to_vec(&j).unwrap_or_default(), false);
        }
        if let (Some(prefix), Kind::NBirth | Kind::DBirth | Kind::NData | Kind::DData) = (&self.cfg.metric_prefix, kind) {
            let base = match device {
                Some(d) => format!("{prefix}/{group}/{edge}/{d}"),
                None => format!("{prefix}/{group}/{edge}"),
            };
            for m in &payload.metrics {
                let mj = json::metric(m, Some(aliases));
                let Some(name) = mj.get("name").and_then(|v| v.as_str()).map(sanitize).filter(|s| !s.is_empty()) else { continue };
                if name == "bdSeq" || name.starts_with("Node Control/") {
                    continue;
                }
                let body = json!({ "value": mj["value"], "timestamp": mj.get("timestamp").cloned().or(payload.timestamp.map(Value::from)), "datatype": mj["datatype"] });
                self.publish(b, format!("{base}/{name}"), serde_json::to_vec(&body).unwrap_or_default(), self.cfg.retain_metrics);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{datatype as dt, Metric, MetricValue};

    #[test]
    fn topics() {
        assert_eq!(parse_topic("spBv1.0/plant/NBIRTH/gw1"), Some(SpTopic::Node { group: "plant", kind: Kind::NBirth, edge: "gw1", device: None }));
        assert_eq!(parse_topic("spBv1.0/plant/DDATA/gw1/plc"), Some(SpTopic::Node { group: "plant", kind: Kind::DData, edge: "gw1", device: Some("plc") }));
        assert_eq!(parse_topic("spBv1.0/STATE/scada"), Some(SpTopic::State { host: "scada" }));
        assert_eq!(parse_topic("spBv1.0/plant/NDATA/gw1/extra"), None);
        assert_eq!(parse_topic("spBv1.0/plant/BOGUS/gw1"), None);
        assert_eq!(parse_topic("other/x"), None);
    }

    #[test]
    fn typed_values() {
        let m = |t, v| json::metric_value(t, &Some(v));
        assert_eq!(m(dt::INT8, MetricValue::IntValue(0xFF)), json!(-1));
        assert_eq!(m(dt::INT16, MetricValue::IntValue(0xFFFE)), json!(-2));
        assert_eq!(m(dt::INT32, MetricValue::IntValue(u32::MAX)), json!(-1));
        assert_eq!(m(dt::INT64, MetricValue::LongValue(u64::MAX)), json!(-1));
        assert_eq!(m(dt::UINT32, MetricValue::IntValue(u32::MAX)), json!(u32::MAX));
        let mut i16s = Vec::new();
        for v in [-1i16, 300] {
            i16s.extend_from_slice(&v.to_le_bytes());
        }
        assert_eq!(m(dt::INT16_ARRAY, MetricValue::BytesValue(i16s)), json!([-1, 300]));
        // BooleanArray: count (LE u32) + packed bits, MSB first.
        assert_eq!(m(dt::BOOLEAN_ARRAY, MetricValue::BytesValue(vec![3, 0, 0, 0, 0b1010_0000])), json!([true, false, true]));
        assert_eq!(m(dt::STRING_ARRAY, MetricValue::BytesValue(b"ab\0cd\0".to_vec())), json!(["ab", "cd"]));
    }

    #[test]
    fn alias_resolution_and_roundtrip() {
        let birth = Payload {
            timestamp: Some(1),
            seq: Some(0),
            metrics: vec![Metric {
                name: Some("Temp".into()),
                alias: Some(7),
                datatype: Some(dt::FLOAT),
                value: Some(MetricValue::FloatValue(20.5)),
                ..Default::default()
            }],
            ..Default::default()
        };
        let bytes = birth.encode_to_vec();
        let back = decode(&bytes).unwrap();
        assert_eq!(back, birth);
        let mut aliases = AliasMap::new();
        aliases.insert(7, ("Temp".into(), dt::FLOAT));
        let data = Metric { alias: Some(7), value: Some(MetricValue::FloatValue(21.0)), ..Default::default() };
        let j = json::metric(&data, Some(&aliases));
        assert_eq!(j["name"], "Temp");
        assert_eq!(j["datatype"], "Float");
        assert_eq!(j["value"], 21.0);
        // Rebirth command decodes as a Boolean true metric.
        let r = decode(&rebirth_command()).unwrap();
        assert_eq!(r.metrics[0].name.as_deref(), Some("Node Control/Rebirth"));
        assert_eq!(r.metrics[0].value, Some(MetricValue::BooleanValue(true)));
    }
}
