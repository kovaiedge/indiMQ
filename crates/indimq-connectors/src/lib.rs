//! Egress connectors. Each connector owns a Tokio task fed by a bounded
//! channel, so callers on the broker's hot path never block: `send` is a
//! `try_send` that counts a drop if the connector is backed up.
//!
//! * `mqtt`    — store-and-forward bridge to an upstream broker
//! * `webhook` — HTTP POST (plain HTTP/1.1, keep-alive)
//! * `file`    — append newline-delimited payloads to a file
//! * `log`     — log messages (debugging)

pub mod client;
mod file;
mod mqtt;
mod webhook;

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use bytes::Bytes;
use indimq::QoS;
use serde::Deserialize;
use tokio::sync::mpsc;

/// A message leaving the broker through a connector.
#[derive(Debug, Clone)]
pub struct Outgoing {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    /// MQTT 5 properties (forwarded by MQTT 5 bridges).
    pub props: Option<Arc<indimq::Properties>>,
}

#[derive(Debug, Default)]
pub struct ConnectorStats {
    pub sent: AtomicU64,
    pub dropped: AtomicU64,
    pub failed: AtomicU64,
}

pub struct Connector {
    name: String,
    tx: mpsc::Sender<Outgoing>,
    pub stats: Arc<ConnectorStats>,
}

impl Connector {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Never blocks. Returns false if the connector's queue is full.
    #[inline]
    pub fn send(&self, m: Outgoing) -> bool {
        match self.tx.try_send(m) {
            Ok(()) => true,
            Err(_) => {
                self.stats.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }
}

fn default_queue() -> usize {
    8192
}

/// A connector (`[[connectors]]`): where rule outputs go. Rules send to it by `name`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ConnectorConfig {
    /// Name that rule actions refer to (`type = "connector"`, `name = "..."`).
    pub name: String,
    /// Messages buffered between the broker and the connector.
    #[serde(default = "default_queue")]
    pub queue: usize,
    /// The connector type and its settings.
    #[serde(flatten)]
    pub kind: ConnectorKind,
}

/// Connector types, chosen with `type`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ConnectorKind {
    /// `type = "mqtt"`: store-and-forward bridge to another MQTT broker.
    Mqtt(mqtt::MqttBridgeConfig),
    /// `type = "webhook"`: HTTP(S) POST per message.
    Webhook(webhook::WebhookConfig),
    /// `type = "file"`: append one line per message to a file.
    File(file::FileConfig),
    /// `type = "log"`: write messages to the broker log.
    Log,
}

impl ConnectorKind {
    /// The `type` value.
    pub fn name(&self) -> &'static str {
        match self {
            ConnectorKind::Mqtt(_) => "mqtt",
            ConnectorKind::Webhook(_) => "webhook",
            ConnectorKind::File(_) => "file",
            ConnectorKind::Log => "log",
        }
    }
}

pub use file::FileConfig;
pub use mqtt::MqttBridgeConfig;
pub use webhook::WebhookConfig;

/// Start one connector. Must be called inside a Tokio runtime.
pub fn start(cfg: ConnectorConfig) -> std::io::Result<Arc<Connector>> {
    let (tx, rx) = mpsc::channel(cfg.queue.max(1));
    let stats = Arc::new(ConnectorStats::default());
    let name = cfg.name.clone();
    match cfg.kind {
        ConnectorKind::Mqtt(c) => {
            tokio::spawn(mqtt::run(name.clone(), c, rx, stats.clone()));
        }
        ConnectorKind::Webhook(c) => {
            let target = webhook::Target::new(&c)?;
            tokio::spawn(webhook::run(name.clone(), c, target, rx, stats.clone()));
        }
        ConnectorKind::File(c) => {
            tokio::spawn(file::run(name.clone(), c, rx, stats.clone()));
        }
        ConnectorKind::Log => {
            tokio::spawn(log_task(name.clone(), rx, stats.clone()));
        }
    }
    Ok(Arc::new(Connector { name, tx, stats }))
}

/// Start every configured connector, keyed by name.
pub fn start_all(cfgs: Vec<ConnectorConfig>) -> std::io::Result<HashMap<String, Arc<Connector>>> {
    let mut map = HashMap::new();
    for c in cfgs {
        let name = c.name.clone();
        if map.insert(name.clone(), start(c)?).is_some() {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("duplicate connector name '{name}'")));
        }
    }
    Ok(map)
}

async fn log_task(name: String, mut rx: mpsc::Receiver<Outgoing>, stats: Arc<ConnectorStats>) {
    while let Some(m) = rx.recv().await {
        tracing::info!(connector = %name, topic = %m.topic, payload = %String::from_utf8_lossy(&m.payload), "rule output");
        stats.sent.fetch_add(1, Ordering::Relaxed);
    }
}
