//! Sparkplug B edge nodes (feature `sparkplug`).
//!
//! [`EdgeNode`] takes care of the parts of the Sparkplug B 3.0 spec that are
//! easy to get wrong:
//!
//! * NDEATH as the MQTT will, with a `bdSeq` that goes up on every connection;
//! * NBIRTH with `bdSeq` and `Node Control/Rebirth`, then DBIRTH per device;
//! * the `seq` counter (0 on NBIRTH, then 1..=255 and wrapping) across
//!   NDATA, DBIRTH, DDATA and DDEATH;
//! * rebirth on reconnect and on an NCMD `Node Control/Rebirth = true`;
//! * no stale data: publishing while offline fails instead of queueing.
//!
//! ```no_run
//! use indimq_client::sparkplug::{metric, EdgeNode};
//!
//! # async fn demo() -> indimq_client::Result<()> {
//! let (node, mut commands) = EdgeNode::builder("mqtt://localhost:1883", "plant1", "gateway-7").connect().await?;
//! node.birth(vec![metric("Temperature", 21.5_f64), metric("Running", true)])?;
//! node.device_birth("pump-1", vec![metric("Speed", 1450_i32)])?;
//! node.data(vec![metric("Temperature", 21.7_f64)])?;
//!
//! while let Some(cmd) = commands.recv().await {
//!     println!("command for {:?}: {} metrics", cmd.device, cmd.payload.metrics.len());
//! }
//! # Ok(()) }
//! ```

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{SystemTime, UNIX_EPOCH},
};

pub use indimq_codec::sparkplug::{datatype, DataSet, MetaData, Metric, MetricValue, Payload, PropertySet, Template};
use prost::Message as _;
use tokio::sync::mpsc;

use crate::{
    client::{Client, ClientBuilder, Event},
    error::{Error, Result},
    options::Will,
    QoS,
};

/// Sparkplug B topic namespace.
pub const NAMESPACE: &str = "spBv1.0";
const REBIRTH: &str = "Node Control/Rebirth";

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// A typed value for [`metric`].
#[derive(Debug, Clone, PartialEq)]
pub struct Value {
    pub datatype: u32,
    pub value: MetricValue,
}

macro_rules! int_value {
    ($($t:ty => $dt:ident, $variant:ident, $conv:expr);* $(;)?) => {$(
        impl From<$t> for Value {
            fn from(v: $t) -> Value {
                let conv: fn($t) -> _ = $conv;
                Value { datatype: datatype::$dt, value: MetricValue::$variant(conv(v)) }
            }
        }
    )*};
}

int_value! {
    i8 => INT8, IntValue, |v| v as i32 as u32;
    i16 => INT16, IntValue, |v| v as i32 as u32;
    i32 => INT32, IntValue, |v| v as u32;
    i64 => INT64, LongValue, |v| v as u64;
    u8 => UINT8, IntValue, |v| v as u32;
    u16 => UINT16, IntValue, |v| v as u32;
    u32 => UINT32, IntValue, |v| v;
    u64 => UINT64, LongValue, |v| v;
    f32 => FLOAT, FloatValue, |v| v;
    f64 => DOUBLE, DoubleValue, |v| v;
    bool => BOOLEAN, BooleanValue, |v| v;
    String => STRING, StringValue, |v| v;
    Vec<u8> => BYTES, BytesValue, |v| v;
}

impl From<&str> for Value {
    fn from(v: &str) -> Value {
        Value::from(v.to_string())
    }
}

/// A metric with a name, a typed value and the current time.
pub fn metric(name: impl Into<String>, value: impl Into<Value>) -> Metric {
    let v = value.into();
    Metric { name: Some(name.into()), timestamp: Some(now_ms()), datatype: Some(v.datatype), value: Some(v.value), ..Default::default() }
}

/// A metric by alias (after it was born with this alias), for smaller DATA messages.
pub fn metric_alias(alias: u64, value: impl Into<Value>) -> Metric {
    let v = value.into();
    Metric { alias: Some(alias), timestamp: Some(now_ms()), datatype: Some(v.datatype), value: Some(v.value), ..Default::default() }
}

/// An NCMD or DCMD for this node.
#[derive(Debug, Clone)]
pub struct Command {
    /// `None` for NCMD, the device id for DCMD.
    pub device: Option<String>,
    pub payload: Payload,
}

/// Commands addressed to this node and its devices (rebirth requests are
/// handled by the node itself and not passed on).
#[derive(Debug)]
pub struct Commands {
    rx: mpsc::UnboundedReceiver<Command>,
}

impl Commands {
    pub async fn recv(&mut self) -> Option<Command> {
        self.rx.recv().await
    }
}

#[derive(Default)]
struct State {
    seq: u8,
    born: bool,
    node_birth: Option<Vec<Metric>>,
    devices: BTreeMap<String, Vec<Metric>>,
}

struct Inner {
    group: String,
    node: String,
    /// bdSeq of the current connection.
    bd_seq: AtomicU64,
    state: Mutex<State>,
}

impl Inner {
    fn topic(&self, kind: &str, device: Option<&str>) -> String {
        match device {
            Some(d) => format!("{NAMESPACE}/{}/{kind}/{}/{d}", self.group, self.node),
            None => format!("{NAMESPACE}/{}/{kind}/{}", self.group, self.node),
        }
    }

    fn bd_seq_metric(&self) -> Metric {
        metric("bdSeq", self.bd_seq.load(Ordering::Acquire) as i64)
    }
}

/// Configures an [`EdgeNode`].
#[must_use]
pub struct EdgeNodeBuilder {
    url: String,
    group: String,
    node: String,
    client: Box<dyn FnOnce(ClientBuilder) -> ClientBuilder + Send>,
}

impl std::fmt::Debug for EdgeNodeBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeNodeBuilder").field("url", &self.url).field("group", &self.group).field("node", &self.node).finish_non_exhaustive()
    }
}

impl EdgeNodeBuilder {
    /// Adjust the MQTT client (credentials, TLS, keep-alive, reconnect ...).
    /// The node sets the client id (default `<group>-<node>`, override here),
    /// the will, clean start and an offline queue of zero.
    pub fn client(mut self, f: impl FnOnce(ClientBuilder) -> ClientBuilder + Send + 'static) -> Self {
        self.client = Box::new(f);
        self
    }

    /// Connect, subscribe to NCMD/DCMD and start handling rebirths.
    /// Call [`EdgeNode::birth`] next.
    pub async fn connect(self) -> Result<(EdgeNode, Commands)> {
        for part in [&self.group, &self.node] {
            if part.is_empty() || part.contains(['/', '+', '#']) {
                return Err(Error::InvalidTopic(part.clone()));
            }
        }
        let inner = Arc::new(Inner { group: self.group, node: self.node, bd_seq: AtomicU64::new(0), state: Mutex::new(State::default()) });
        let counter = Arc::new(AtomicU64::new(0));
        let will_inner = inner.clone();
        let builder = (self.client)(Client::builder(&self.url).client_id(format!("{}-{}", inner.group, inner.node)));
        let client = builder
            .clean_start(true)
            .offline_queue(0)
            .will_fn(move || {
                // A new bdSeq for every connection attempt (0..=255).
                let bd = counter.fetch_add(1, Ordering::AcqRel) % 256;
                will_inner.bd_seq.store(bd, Ordering::Release);
                let p = Payload { timestamp: Some(now_ms()), metrics: vec![will_inner.bd_seq_metric()], ..Default::default() };
                Some(Will::new(will_inner.topic("NDEATH", None), p.encode_to_vec()).qos(QoS::AtLeastOnce))
            })
            .connect()
            .await?;
        let mut ncmd = client.subscribe(&inner.topic("NCMD", None), QoS::AtLeastOnce).await?;
        let mut dcmd = client.subscribe(&inner.topic("DCMD", Some("+")), QoS::AtLeastOnce).await?;
        let node = EdgeNode { client: client.clone(), inner: inner.clone() };
        let (ctx, crx) = mpsc::unbounded_channel();
        let mut events = client.events();
        let n2 = node.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    e = events.recv() => match e {
                        Ok(Event::Connected { .. }) => { let _ = n2.rebirth(); }
                        Ok(Event::Disconnected { .. }) => n2.inner.state.lock().unwrap().born = false,
                        Ok(Event::Closed) => break,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                        Ok(_) => {}
                        Err(_) => break,
                    },
                    m = ncmd.recv() => match m {
                        Some(m) => n2.command(None, m.payload(), &ctx),
                        None => break,
                    },
                    m = dcmd.recv() => match m {
                        Some(m) => {
                            let dev = m.topic().rsplit('/').next().map(str::to_string);
                            n2.command(dev, m.payload(), &ctx);
                        }
                        None => break,
                    },
                }
            }
        });
        Ok((node, Commands { rx: crx }))
    }
}

/// A Sparkplug B edge node. Cheap to clone.
#[derive(Clone)]
pub struct EdgeNode {
    client: Client,
    inner: Arc<Inner>,
}

impl std::fmt::Debug for EdgeNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeNode").field("group", &self.inner.group).field("node", &self.inner.node).finish_non_exhaustive()
    }
}

impl EdgeNode {
    /// `url` of the broker, Sparkplug group id and edge node id.
    pub fn builder(url: &str, group_id: impl Into<String>, edge_node_id: impl Into<String>) -> EdgeNodeBuilder {
        EdgeNodeBuilder { url: url.to_string(), group: group_id.into(), node: edge_node_id.into(), client: Box::new(|b| b) }
    }

    /// The MQTT client underneath (for extra subscriptions or publishes).
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// The bdSeq of the current connection.
    pub fn bd_seq(&self) -> u64 {
        self.inner.bd_seq.load(Ordering::Acquire)
    }

    /// Whether NBIRTH went out on the current connection.
    pub fn is_born(&self) -> bool {
        self.inner.state.lock().unwrap().born
    }

    /// Called with the state lock held (`_st`), so seq order matches wire order.
    fn send(&self, _st: &mut State, kind: &str, device: Option<&str>, metrics: Vec<Metric>, seq: u8) -> Result<()> {
        let p = Payload { timestamp: Some(now_ms()), metrics, seq: Some(seq as u64), ..Default::default() };
        self.client.publish(self.inner.topic(kind, device), p.encode_to_vec()).queue()
    }

    fn next_seq(st: &mut State) -> u8 {
        st.seq = st.seq.wrapping_add(1);
        st.seq
    }

    /// Publish NBIRTH with these metrics (bdSeq and `Node Control/Rebirth` are
    /// added). They are kept and published again on every rebirth.
    pub fn birth(&self, metrics: Vec<Metric>) -> Result<()> {
        let mut st = self.inner.state.lock().unwrap();
        st.node_birth = Some(metrics);
        drop(st);
        self.rebirth()
    }

    /// NBIRTH (seq 0) then every known DBIRTH, as after a reconnect.
    pub fn rebirth(&self) -> Result<()> {
        let mut st = self.inner.state.lock().unwrap();
        let Some(base) = st.node_birth.clone() else { return Ok(()) };
        if !self.client.is_connected() {
            return Err(Error::NotConnected);
        }
        let mut metrics = vec![self.inner.bd_seq_metric()];
        if !base.iter().any(|m| m.name.as_deref() == Some(REBIRTH)) {
            metrics.push(metric(REBIRTH, false));
        }
        metrics.extend(base.into_iter().filter(|m| m.name.as_deref() != Some("bdSeq")));
        st.seq = 0;
        self.send(&mut st, "NBIRTH", None, metrics, 0)?;
        st.born = true;
        let devices: Vec<(String, Vec<Metric>)> = st.devices.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        for (d, m) in devices {
            let s = Self::next_seq(&mut st);
            self.send(&mut st, "DBIRTH", Some(&d), m, s)?;
        }
        Ok(())
    }

    fn publish(&self, kind: &str, device: Option<&str>, metrics: Vec<Metric>) -> Result<()> {
        let mut st = self.inner.state.lock().unwrap();
        if !st.born {
            return Err(Error::NotConnected);
        }
        if let Some(d) = device {
            if kind != "DBIRTH" && !st.devices.contains_key(d) {
                return Err(Error::Protocol(format!("device '{d}' has no DBIRTH")));
            }
        }
        let s = Self::next_seq(&mut st);
        self.send(&mut st, kind, device, metrics, s)
    }

    /// NDATA: changed node metrics.
    pub fn data(&self, metrics: Vec<Metric>) -> Result<()> {
        self.publish("NDATA", None, metrics)
    }

    /// DBIRTH for a device; kept for rebirths.
    pub fn device_birth(&self, device_id: &str, metrics: Vec<Metric>) -> Result<()> {
        if device_id.is_empty() || device_id.contains(['/', '+', '#']) {
            return Err(Error::InvalidTopic(device_id.to_string()));
        }
        self.inner.state.lock().unwrap().devices.insert(device_id.to_string(), metrics.clone());
        self.publish("DBIRTH", Some(device_id), metrics)
    }

    /// DDATA: changed device metrics.
    pub fn device_data(&self, device_id: &str, metrics: Vec<Metric>) -> Result<()> {
        self.publish("DDATA", Some(device_id), metrics)
    }

    /// DDEATH: the device went away (forgotten until its next DBIRTH).
    pub fn device_death(&self, device_id: &str) -> Result<()> {
        let r = self.publish("DDEATH", Some(device_id), Vec::new());
        self.inner.state.lock().unwrap().devices.remove(device_id);
        r
    }

    /// Publish NDEATH and disconnect (a clean MQTT disconnect suppresses the will).
    pub async fn disconnect(&self) -> Result<()> {
        let p = Payload { timestamp: Some(now_ms()), metrics: vec![self.inner.bd_seq_metric()], ..Default::default() };
        let r = self.client.publish(self.inner.topic("NDEATH", None), p.encode_to_vec()).qos(QoS::AtLeastOnce).send().await;
        self.inner.state.lock().unwrap().born = false;
        self.client.disconnect().await?;
        r
    }

    fn command(&self, device: Option<String>, payload: &[u8], tx: &mpsc::UnboundedSender<Command>) {
        let Ok(p) = Payload::decode(payload) else {
            tracing::warn!("sparkplug: undecodable command payload");
            return;
        };
        let rebirth = device.is_none() && p.metrics.iter().any(|m| m.name.as_deref() == Some(REBIRTH) && m.value == Some(MetricValue::BooleanValue(true)));
        if rebirth {
            if let Err(e) = self.rebirth() {
                tracing::warn!("sparkplug: rebirth failed: {e}");
            }
            return;
        }
        let _ = tx.send(Command { device, payload: p });
    }
}
