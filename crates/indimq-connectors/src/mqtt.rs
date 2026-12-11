//! Store-and-forward MQTT bridge.
//!
//! Messages are buffered in memory (bounded, oldest dropped first) while the
//! upstream is unreachable and replayed in order on reconnect. QoS 1/2 are
//! pipelined with a fixed in-flight window and re-sent if the link drops
//! before they are acknowledged.

use std::{
    collections::VecDeque,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use indimq_codec::{Ack, Packet, Properties, Publish, QoS};
use serde::Deserialize;
use tokio::{sync::mpsc, time::interval};
use tracing::{info, warn};

use crate::{
    client::{Client, ConnectOptions},
    ConnectorStats, Outgoing,
};

/// Settings for `type = "mqtt"`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MqttBridgeConfig {
    /// Upstream broker as `host:port`.
    pub address: String,
    /// Client id used upstream (persistent session).
    pub client_id: String,
    /// Upstream username.
    #[serde(default)]
    pub username: Option<String>,
    /// Upstream password.
    #[serde(default)]
    pub password: Option<String>,
    /// Keepalive in seconds.
    #[serde(default = "d_keep_alive")]
    pub keep_alive: u16,
    /// Send every message with this QoS (0-2) instead of its own.
    #[serde(default)]
    pub qos: Option<u8>,
    /// Prepended to every forwarded topic, e.g. `site-a/`.
    #[serde(default)]
    pub topic_prefix: String,
    /// Messages buffered while upstream is down; the oldest are dropped beyond it.
    #[serde(default = "d_buffer")]
    pub buffer: usize,
    /// Unacknowledged QoS 1/2 messages in flight upstream.
    #[serde(default = "d_window")]
    pub inflight: usize,
    /// 4 = MQTT 3.1.1, 5 = MQTT 5 (forwards user properties and other MQTT 5 properties).
    #[serde(default = "d_proto")]
    pub protocol: u8,
}

fn d_proto() -> u8 {
    4
}

fn d_keep_alive() -> u16 {
    30
}
fn d_buffer() -> usize {
    100_000
}
fn d_window() -> usize {
    256
}

struct Pending {
    topic: String,
    payload: bytes::Bytes,
    qos: QoS,
    retain: bool,
    props: Option<Arc<Properties>>,
}

pub(crate) async fn run(name: String, cfg: MqttBridgeConfig, mut rx: mpsc::Receiver<Outgoing>, stats: Arc<ConnectorStats>) {
    let mut backlog: VecDeque<Pending> = VecDeque::new();
    let qos_override = cfg.qos.and_then(|q| QoS::from_u8(q).ok());
    let push = |backlog: &mut VecDeque<Pending>, m: Outgoing| {
        if backlog.len() >= cfg.buffer {
            backlog.pop_front();
            stats.dropped.fetch_add(1, Ordering::Relaxed);
        }
        backlog.push_back(Pending {
            topic: format!("{}{}", cfg.topic_prefix, m.topic),
            payload: m.payload,
            qos: qos_override.unwrap_or(m.qos),
            retain: m.retain,
            props: m.props,
        });
    };
    let mut backoff = Duration::from_millis(500);
    loop {
        let opts = ConnectOptions {
            client_id: cfg.client_id.clone(),
            clean_session: false,
            keep_alive: cfg.keep_alive,
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            will: None,
            protocol: if cfg.protocol == 5 { 5 } else { 4 },
            props: if cfg.protocol == 5 { Properties { session_expiry_interval: Some(u32::MAX), ..Default::default() } } else { Properties::default() },
        };
        let connect = Client::connect(&cfg.address, opts);
        tokio::pin!(connect);
        // Keep buffering while connecting.
        let client = loop {
            tokio::select! {
                r = &mut connect => break r,
                m = rx.recv() => match m {
                    Some(m) => push(&mut backlog, m),
                    None => return,
                },
            }
        };
        let mut c = match client.take_ok() {
            Some(c) => {
                info!(connector = %name, upstream = %cfg.address, buffered = backlog.len(), "bridge connected");
                backoff = Duration::from_millis(500);
                c
            }
            None => {
                let sleep = tokio::time::sleep(backoff);
                tokio::pin!(sleep);
                loop {
                    tokio::select! {
                        _ = &mut sleep => break,
                        m = rx.recv() => match m {
                            Some(m) => push(&mut backlog, m),
                            None => return,
                        },
                    }
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
        };

        // In-flight, in send order: (packet id, message, waiting-for-PUBCOMP)
        let mut inflight: VecDeque<(u16, Pending, bool)> = VecDeque::new();
        let mut ping = interval(Duration::from_secs((cfg.keep_alive.max(2) / 2) as u64));
        ping.tick().await;
        let err: std::io::Error = 'conn: loop {
            // Send as much as the window allows.
            while inflight.len() < cfg.inflight {
                let Some(p) = backlog.pop_front() else { break };
                let pkid = if p.qos == QoS::AtMostOnce { 0 } else { c.next_pkid() };
                c.queue(&Packet::Publish(Publish {
                    dup: false,
                    qos: p.qos,
                    retain: p.retain,
                    topic: p.topic.as_str().into(),
                    pkid,
                    payload: p.payload.clone(),
                    props: p.props.clone(),
                }));
                if p.qos == QoS::AtMostOnce {
                    stats.sent.fetch_add(1, Ordering::Relaxed);
                } else {
                    inflight.push_back((pkid, p, false));
                }
            }
            if let Err(e) = c.flush().await {
                break 'conn e;
            }
            tokio::select! {
                m = rx.recv() => match m {
                    Some(m) => {
                        push(&mut backlog, m);
                        while let Ok(m) = rx.try_recv() {
                            push(&mut backlog, m);
                        }
                    }
                    None => return,
                },
                r = c.recv() => match r {
                    Ok(Packet::PubAck(Ack { pkid: id, .. })) | Ok(Packet::PubComp(Ack { pkid: id, .. })) => {
                        if let Some(i) = inflight.iter().position(|x| x.0 == id) {
                            inflight.remove(i);
                            stats.sent.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Ok(Packet::PubRec(Ack { pkid: id, .. })) => {
                        if let Some(x) = inflight.iter_mut().find(|x| x.0 == id) {
                            x.2 = true;
                        }
                        c.queue(&Packet::PubRel(Ack::new(id)));
                    }
                    Ok(_) => {}
                    Err(e) => break 'conn e,
                },
                _ = ping.tick() => c.queue(&Packet::PingReq),
            }
        };
        warn!(connector = %name, upstream = %cfg.address, "bridge link lost: {err}; requeueing {} in-flight", inflight.len());
        stats.failed.fetch_add(1, Ordering::Relaxed);
        // Unacked messages go back to the front, in order. (A message whose
        // PUBREC arrived may be delivered twice on a fresh upstream session.)
        for (_, p, _) in inflight.into_iter().rev() {
            backlog.push_front(p);
        }
    }
}

trait TakeOk<T> {
    fn take_ok(self) -> Option<T>;
}
impl<T> TakeOk<T> for std::io::Result<T> {
    fn take_ok(self) -> Option<T> {
        match self {
            Ok(v) => Some(v),
            Err(e) => {
                warn!("bridge connect failed: {e}");
                None
            }
        }
    }
}
