//! MQTT-SN v1.2 gateway for IndiMQ.
//!
//! Lets constrained sensors (Zigbee, 6LoWPAN, LoRa and NB-IoT gateways,
//! battery devices) talk to the broker over UDP. Each MQTT-SN client is
//! bridged to an in-process broker client, so ACLs, rules, connectors,
//! persistence of retained messages and clustering apply as for MQTT
//! clients. ACL hooks see the listener name (default `mqttsn`) and the
//! client's UDP address; MQTT-SN has no username or password.
//!
//! Supported:
//!
//! * CONNECT / CONNACK, with will (WILLTOPICREQ / WILLMSGREQ) and will updates
//! * REGISTER / REGACK in both directions (the gateway registers topic ids
//!   before publishing on wildcard subscriptions)
//! * PUBLISH QoS 0, 1, 2 and **QoS -1** (no connection, predefined or short
//!   topics), with PUBACK / PUBREC / PUBREL / PUBCOMP
//! * normal, predefined (configured) and short (2-character) topic ids
//! * SUBSCRIBE / UNSUBSCRIBE with wildcards
//! * keep-alive, PINGREQ / PINGRESP
//! * **sleeping clients**: DISCONNECT with a duration buffers messages until
//!   the client wakes with PINGREQ
//! * SEARCHGW / GWINFO and periodic ADVERTISE
//! * retransmission of unacknowledged gateway messages
//!
//! Not supported: forwarder encapsulation, and clean-session = false
//! surviving a gateway restart (subscriptions are kept across reconnects
//! from the same address while the gateway runs).
//!
//! ```toml
//! [mqttsn]
//! bind = "0.0.0.0:1884"
//! gateway_id = 1
//! [mqttsn.predefined]
//! 1 = "plant/line1/temperature"
//! ```

pub mod packet;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use bytes::Bytes;
use indimq::{BanTarget, BrokerHandle, ClientInfo, ConnectInfo, Hook, LocalClient, LocalWaiter, Message, QoS};
use packet::{rc, topic_type, Flags, Packet, TopicRef};
use serde::Deserialize;
use tokio::{
    net::UdpSocket,
    sync::{mpsc, watch},
};
use tracing::{debug, info, warn};

/// The `[mqttsn]` section: an MQTT-SN v1.2 gateway over UDP for battery and radio sensors.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct MqttSnConfig {
    /// UDP address and port.
    pub bind: SocketAddr,
    /// Gateway id sent in ADVERTISE and GWINFO.
    pub gateway_id: u8,
    /// Listener name shown in the dashboard and to ACL rules.
    pub listener_name: String,
    /// Predefined topic ids known to clients in advance: `{ "1" = "plant/line1/temp" }`.
    pub predefined: HashMap<String, String>,
    /// Most MQTT-SN clients at once.
    pub max_clients: usize,
    /// Highest QoS granted to subscriptions (0, 1 or 2).
    pub max_qos: u8,
    /// Retransmit an unacknowledged gateway message after this many milliseconds.
    pub retry_ms: u64,
    /// Retransmissions before the client is considered lost.
    pub max_retries: u32,
    /// Send ADVERTISE to this address (e.g. a broadcast address) every `advertise_secs`.
    pub advertise_addr: Option<SocketAddr>,
    /// Seconds between ADVERTISE messages (0 = never).
    pub advertise_secs: u64,
    /// Accept PUBLISH with QoS -1 (no connection) on predefined and short topics.
    pub allow_qos_minus_one: bool,
}

impl Default for MqttSnConfig {
    fn default() -> Self {
        MqttSnConfig {
            bind: SocketAddr::from(([0, 0, 0, 0], 1884)),
            gateway_id: 1,
            listener_name: "mqttsn".into(),
            predefined: HashMap::new(),
            max_clients: 10_000,
            max_qos: 1,
            retry_ms: 10_000,
            max_retries: 5,
            advertise_addr: None,
            advertise_secs: 0,
            allow_qos_minus_one: true,
        }
    }
}

struct Cfg {
    gateway_id: u8,
    listener: Arc<str>,
    predefined: HashMap<u16, String>,
    predefined_rev: HashMap<String, u16>,
    max_clients: usize,
    max_qos: QoS,
    retry: Duration,
    max_retries: u32,
    advertise: Option<(SocketAddr, u16)>,
    qos_minus_one: bool,
}

/// The gateway, registered as a broker plugin: it starts with the broker.
pub struct MqttSnGateway {
    cfg: Arc<Cfg>,
    sock: Mutex<Option<std::net::UdpSocket>>,
    local_addr: SocketAddr,
    stop: watch::Sender<bool>,
}

impl MqttSnGateway {
    /// Validate the configuration and bind the UDP socket now, so errors
    /// show up before the broker starts.
    pub fn bind(c: MqttSnConfig) -> io::Result<MqttSnGateway> {
        let mut predefined = HashMap::new();
        for (k, v) in &c.predefined {
            let id: u16 =
                k.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("mqttsn.predefined: '{k}' is not a topic id (1-65535)")))?;
            if id == 0 || !indimq::codec::valid_topic(v) {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("mqttsn.predefined: bad entry {k} = \"{v}\"")));
            }
            predefined.insert(id, v.clone());
        }
        let predefined_rev = predefined.iter().map(|(k, v)| (v.clone(), *k)).collect();
        let sock = std::net::UdpSocket::bind(c.bind).map_err(|e| io::Error::new(e.kind(), format!("mqttsn on {}: {e}", c.bind)))?;
        sock.set_nonblocking(true)?;
        if c.advertise_addr.is_some_and(|a| a.ip().is_ipv4()) {
            let _ = sock.set_broadcast(true);
        }
        let local_addr = sock.local_addr()?;
        let cfg = Cfg {
            gateway_id: c.gateway_id,
            listener: c.listener_name.as_str().into(),
            predefined,
            predefined_rev,
            max_clients: c.max_clients,
            max_qos: QoS::from_u8(c.max_qos.min(2)).unwrap_or(QoS::AtLeastOnce),
            retry: Duration::from_millis(c.retry_ms.max(100)),
            max_retries: c.max_retries,
            advertise: c.advertise_addr.filter(|_| c.advertise_secs > 0).map(|a| (a, c.advertise_secs.min(u16::MAX as u64) as u16)),
            qos_minus_one: c.allow_qos_minus_one,
        };
        let (stop, _) = watch::channel(false);
        Ok(MqttSnGateway { cfg: Arc::new(cfg), sock: Mutex::new(Some(sock)), local_addr, stop })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

impl Hook for MqttSnGateway {
    fn name(&self) -> &str {
        "mqttsn"
    }

    fn on_start(&self, broker: &BrokerHandle) {
        let Some(std_sock) = self.sock.lock().unwrap().take() else { return };
        let sock = match UdpSocket::from_std(std_sock) {
            Ok(s) => Arc::new(s),
            Err(e) => return warn!("mqttsn: {e}"),
        };
        info!(addr = %self.local_addr, "MQTT-SN gateway listening");
        tokio::spawn(run(sock, broker.clone(), self.cfg.clone(), self.stop.subscribe()));
    }

    fn on_shutdown(&self) {
        let _ = self.stop.send(true);
    }
}

type Clients = Arc<Mutex<HashMap<SocketAddr, (u64, mpsc::Sender<Packet>)>>>;

async fn run(sock: Arc<UdpSocket>, broker: BrokerHandle, cfg: Arc<Cfg>, mut stop: watch::Receiver<bool>) {
    let clients: Clients = Arc::default();
    let mut next_gen = 0u64;
    let mut buf = vec![0u8; 65_536];
    let mut advertise = tokio::time::interval(Duration::from_secs(cfg.advertise.map(|a| a.1 as u64).unwrap_or(3600).max(1)));
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = advertise.tick(), if cfg.advertise.is_some() => {
                let (addr, secs) = cfg.advertise.unwrap();
                let _ = sock.send_to(&packet::encode(&Packet::Advertise { gw_id: cfg.gateway_id, duration: secs }), addr).await;
            }
            r = sock.recv_from(&mut buf) => {
                let (n, from) = match r {
                    Ok(x) => x,
                    Err(e) => {
                        debug!("mqttsn recv: {e}");
                        continue;
                    }
                };
                let p = match packet::decode(&buf[..n]) {
                    Ok(p) => p,
                    Err(e) => {
                        debug!(%from, "mqttsn: bad packet {e:?}");
                        continue;
                    }
                };
                if broker.is_banned(&BanTarget::Ip(from.ip())) {
                    continue;
                }
                match p {
                    Packet::SearchGw { .. } => {
                        let _ = sock.send_to(&packet::encode(&Packet::GwInfo { gw_id: cfg.gateway_id }), from).await;
                        continue;
                    }
                    Packet::Publish { flags, topic_id, data, .. } if flags.qos == -1 => {
                        publish_qos_minus_one(&broker, &cfg, from, flags, topic_id, data);
                        continue;
                    }
                    _ => {}
                }
                let existing = clients.lock().unwrap().get(&from).map(|(_, tx)| tx.clone());
                let tx = match existing {
                    Some(tx) => tx,
                    None if matches!(p, Packet::Connect { .. }) => {
                        if clients.lock().unwrap().len() >= cfg.max_clients {
                            let _ = sock.send_to(&packet::encode(&Packet::ConnAck { rc: rc::CONGESTION }), from).await;
                            continue;
                        }
                        next_gen += 1;
                        let (tx, rx) = mpsc::channel(64);
                        clients.lock().unwrap().insert(from, (next_gen, tx.clone()));
                        let c = SnClient::new(sock.clone(), broker.clone(), cfg.clone(), from);
                        tokio::spawn(c.run(rx, clients.clone(), next_gen));
                        tx
                    }
                    None => {
                        // Unknown client: tell it to (re)connect.
                        let _ = sock.send_to(&packet::encode(&Packet::Disconnect { duration: None }), from).await;
                        continue;
                    }
                };
                if tx.try_send(p).is_err() {
                    debug!(%from, "mqttsn: client busy, packet dropped");
                }
            }
        }
    }
    clients.lock().unwrap().clear();
}

/// Resolve a predefined or short topic id outside a connection.
fn static_topic(cfg: &Cfg, flags: Flags, topic_id: u16) -> Option<String> {
    match flags.topic_type {
        topic_type::PREDEFINED => cfg.predefined.get(&topic_id).cloned(),
        topic_type::SHORT => {
            let b = topic_id.to_be_bytes();
            std::str::from_utf8(&b).ok().filter(|s| indimq::codec::valid_topic(s)).map(str::to_owned)
        }
        _ => None,
    }
}

fn publish_qos_minus_one(broker: &BrokerHandle, cfg: &Cfg, from: SocketAddr, flags: Flags, topic_id: u16, data: Bytes) {
    if !cfg.qos_minus_one {
        return;
    }
    let Some(topic) = static_topic(cfg, flags, topic_id) else { return };
    let info = ClientInfo { client_id: format!("mqttsn-anon-{from}").into(), username: None, peer: Some(from), protocol: 4, listener: cfg.listener.clone() };
    let msg = Message::new(topic, data, QoS::AtMostOnce, flags.retain, info.client_id.clone());
    if !broker.publish_as(&info, msg) {
        debug!(%from, "mqttsn: QoS -1 publish refused");
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum WaitKind {
    RegAck,
    PubAck,
    PubRec,
    PubComp,
}

struct Waiting {
    kind: WaitKind,
    msg_id: u16,
    bytes: Vec<u8>,
    sent: Instant,
    tries: u32,
}

#[derive(PartialEq, Eq, Debug)]
enum State {
    /// CONNECT received with the will flag: waiting for WILLTOPIC / WILLMSG.
    WillTopic,
    WillMsg,
    Active,
    /// Sleeping until the deadline; `awake` while serving a PINGREQ.
    Asleep {
        deadline: Instant,
        awake: bool,
    },
}

struct Will {
    topic: String,
    qos: QoS,
    retain: bool,
    msg: Bytes,
}

struct SnClient {
    sock: Arc<UdpSocket>,
    broker: BrokerHandle,
    cfg: Arc<Cfg>,
    addr: SocketAddr,
    client_id: String,
    lc: Option<LocalClient>,
    /// Wake-up handle and takeover generation of `lc`.
    waiter: Option<(LocalWaiter, u64)>,
    state: State,
    keep_alive: Duration,
    sleep_for: Duration,
    last_rx: Instant,
    will: Option<Will>,
    pending_will_topic: Option<(String, QoS, bool)>,
    topics: HashMap<u16, String>,
    topic_ids: HashMap<String, u16>,
    next_topic_id: u16,
    next_msg_id: u16,
    inbound_qos2: HashSet<u16>,
    outbound: VecDeque<(Arc<Message>, QoS)>,
    waiting: Option<Waiting>,
    /// Topic id being registered with the client (REGISTER sent, no REGACK yet).
    pending_registration: Option<(u16, String)>,
}

impl SnClient {
    fn new(sock: Arc<UdpSocket>, broker: BrokerHandle, cfg: Arc<Cfg>, addr: SocketAddr) -> SnClient {
        SnClient {
            sock,
            broker,
            cfg,
            addr,
            client_id: String::new(),
            lc: None,
            waiter: None,
            state: State::Active,
            keep_alive: Duration::ZERO,
            sleep_for: Duration::ZERO,
            last_rx: Instant::now(),
            will: None,
            pending_will_topic: None,
            topics: HashMap::new(),
            topic_ids: HashMap::new(),
            next_topic_id: 1,
            next_msg_id: 1,
            inbound_qos2: HashSet::new(),
            outbound: VecDeque::new(),
            waiting: None,
            pending_registration: None,
        }
    }

    async fn send(&self, p: &Packet) {
        let _ = self.sock.send_to(&packet::encode(p), self.addr).await;
    }

    fn msg_id(&mut self) -> u16 {
        let id = self.next_msg_id;
        self.next_msg_id = self.next_msg_id.wrapping_add(1).max(1);
        id
    }

    /// Can gateway→client messages go out now?
    fn can_send(&self) -> bool {
        self.lc.is_some()
            && self.waiting.is_none()
            && match self.state {
                State::Active => true,
                State::Asleep { awake, .. } => awake,
                _ => false,
            }
    }

    async fn run(mut self, mut rx: mpsc::Receiver<Packet>, clients: Clients, gen: u64) {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            let can_send = self.can_send();
            let waiter = self.waiter.as_ref().map(|(w, _)| w.clone());
            tokio::select! {
                p = rx.recv() => {
                    let Some(p) = p else { break };
                    self.last_rx = Instant::now();
                    if !self.handle(p).await {
                        break;
                    }
                }
                _ = async { waiter.as_ref().unwrap().wait().await }, if can_send && waiter.is_some() => {
                    // Broker stopping, or the client id was taken over.
                    if self.closed() {
                        break;
                    }
                    self.pump().await;
                }
                _ = tick.tick() => {
                    if !self.timers().await {
                        self.lost();
                        break;
                    }
                }
            }
        }
        let mut m = clients.lock().unwrap();
        if m.get(&self.addr).is_some_and(|(g, _)| *g == gen) {
            m.remove(&self.addr);
        }
        debug!(client = %self.client_id, addr = %self.addr, "mqttsn client gone");
    }

    fn closed(&self) -> bool {
        match (&self.lc, &self.waiter) {
            (Some(lc), Some((_, gen))) => lc.is_closed(*gen),
            _ => false,
        }
    }

    fn set_client(&mut self, lc: Option<LocalClient>) {
        self.waiter = lc.as_ref().map(|l| (l.waiter(), l.generation()));
        self.lc = lc;
    }

    /// Keep-alive, sleep deadline and retransmission. False = client lost.
    async fn timers(&mut self) -> bool {
        if self.closed() {
            return false;
        }
        let now = Instant::now();
        match self.state {
            State::Asleep { deadline, .. } if now > deadline => {
                debug!(client = %self.client_id, "mqttsn: sleeping client did not wake up");
                return false;
            }
            State::Active if !self.keep_alive.is_zero() && now.duration_since(self.last_rx) > self.keep_alive * 3 / 2 => {
                debug!(client = %self.client_id, "mqttsn: keep-alive timeout");
                return false;
            }
            State::WillTopic | State::WillMsg if now.duration_since(self.last_rx) > Duration::from_secs(30) => return false,
            _ => {}
        }
        if let Some(w) = &mut self.waiting {
            if now.duration_since(w.sent) >= self.cfg.retry {
                if w.tries >= self.cfg.max_retries {
                    debug!(client = %self.client_id, "mqttsn: no acknowledgement, giving up");
                    return false;
                }
                w.tries += 1;
                w.sent = now;
                // Retransmitted PUBLISH carries DUP.
                if w.kind == WaitKind::PubAck || w.kind == WaitKind::PubRec {
                    let at = if w.bytes[0] == 1 { 4 } else { 2 };
                    if let Some(f) = w.bytes.get_mut(at) {
                        *f |= 0x80;
                    }
                }
                let _ = self.sock.send_to(&w.bytes, self.addr).await;
            }
        }
        if self.can_send() && self.lc.as_ref().is_some_and(|l| l.pending() > 0) {
            self.pump().await;
        }
        true
    }

    /// Connection lost: publish the will, drop the broker client.
    fn lost(&mut self) {
        if let (Some(w), Some(lc)) = (self.will.take(), &self.lc) {
            let id: Arc<str> = self.client_id.as_str().into();
            lc.publish_message(Message::new(w.topic, w.msg, w.qos, w.retain, id));
        }
        self.set_client(None);
    }

    async fn handle(&mut self, p: Packet) -> bool {
        match p {
            Packet::Connect { flags, duration, client_id } => return self.connect(flags, duration, client_id).await,
            Packet::WillTopic { flags, topic } if self.state == State::WillTopic => {
                if topic.is_empty() {
                    self.pending_will_topic = None;
                    return self.finish_connect().await;
                }
                self.pending_will_topic = Some((topic, qos_of(flags.qos), flags.retain));
                self.state = State::WillMsg;
                self.send(&Packet::WillMsgReq).await;
            }
            Packet::WillMsg { msg } if self.state == State::WillMsg => {
                if let Some((topic, qos, retain)) = self.pending_will_topic.take() {
                    self.will = Some(Will { topic, qos, retain, msg });
                }
                return self.finish_connect().await;
            }
            _ if self.lc.is_none() => {
                self.send(&Packet::Disconnect { duration: None }).await;
                return false;
            }
            Packet::Register { msg_id, topic, .. } => {
                if !indimq::codec::valid_topic(&topic) {
                    self.send(&Packet::RegAck { topic_id: 0, msg_id, rc: rc::NOT_SUPPORTED }).await;
                } else {
                    let id = self.register(&topic);
                    self.send(&Packet::RegAck { topic_id: id, msg_id, rc: rc::ACCEPTED }).await;
                }
            }
            Packet::RegAck { msg_id, rc: code, .. } => {
                if self.waiting.as_ref().is_some_and(|w| w.kind == WaitKind::RegAck && w.msg_id == msg_id) {
                    self.waiting = None;
                    match self.pending_registration.take() {
                        Some((id, topic)) if code == rc::ACCEPTED => {
                            self.topics.insert(id, topic.clone());
                            self.topic_ids.insert(topic, id);
                        }
                        // Client refused the registration: drop that message.
                        _ => {
                            self.outbound.pop_front();
                        }
                    }
                    self.pump().await;
                }
            }
            Packet::Publish { flags, topic_id, msg_id, data } => self.publish_in(flags, topic_id, msg_id, data).await,
            Packet::PubRel { msg_id } => {
                self.inbound_qos2.remove(&msg_id);
                self.send(&Packet::PubComp { msg_id }).await;
            }
            Packet::PubAck { msg_id, .. } => self.acked(WaitKind::PubAck, msg_id).await,
            Packet::PubRec { msg_id } => {
                if self.waiting.as_ref().is_some_and(|w| w.kind == WaitKind::PubRec && w.msg_id == msg_id) {
                    let bytes = packet::encode(&Packet::PubRel { msg_id });
                    let _ = self.sock.send_to(&bytes, self.addr).await;
                    self.waiting = Some(Waiting { kind: WaitKind::PubComp, msg_id, bytes, sent: Instant::now(), tries: 0 });
                }
            }
            Packet::PubComp { msg_id } => self.acked(WaitKind::PubComp, msg_id).await,
            Packet::Subscribe { flags, msg_id, topic } => self.subscribe(flags, msg_id, topic).await,
            Packet::Unsubscribe { msg_id, topic, flags } => {
                if let Some(f) = self.filter_of(flags, &topic) {
                    if let Some(lc) = &mut self.lc {
                        lc.unsubscribe(&f);
                    }
                }
                self.send(&Packet::UnsubAck { msg_id }).await;
            }
            Packet::PingReq { .. } => match self.state {
                State::Asleep { .. } => {
                    // Wake up: deliver what was buffered, then PINGRESP.
                    self.state = State::Asleep { deadline: Instant::now() + self.sleep_for * 3 / 2, awake: true };
                    self.pump().await;
                }
                _ => self.send(&Packet::PingResp).await,
            },
            Packet::Disconnect { duration: Some(d) } if d > 0 => {
                self.sleep_for = Duration::from_secs(d as u64);
                self.state = State::Asleep { deadline: Instant::now() + self.sleep_for * 3 / 2, awake: false };
                self.send(&Packet::Disconnect { duration: None }).await;
            }
            Packet::Disconnect { .. } => {
                self.send(&Packet::Disconnect { duration: None }).await;
                self.will = None;
                self.set_client(None);
                return false;
            }
            Packet::WillTopicUpd { flags, topic } => {
                if topic.is_empty() {
                    self.will = None;
                } else {
                    let msg = self.will.take().map(|w| w.msg).unwrap_or_default();
                    self.will = Some(Will { topic, qos: qos_of(flags.qos), retain: flags.retain, msg });
                }
                self.send(&Packet::WillTopicResp { rc: rc::ACCEPTED }).await;
            }
            Packet::WillMsgUpd { msg } => {
                if let Some(w) = &mut self.will {
                    w.msg = msg;
                }
                self.send(&Packet::WillMsgResp { rc: rc::ACCEPTED }).await;
            }
            other => debug!(client = %self.client_id, "mqttsn: unexpected {other:?}"),
        }
        true
    }

    async fn connect(&mut self, flags: Flags, duration: u16, client_id: String) -> bool {
        let refuse = |s: &Self| {
            let sock = s.sock.clone();
            let addr = s.addr;
            async move {
                let _ = sock.send_to(&packet::encode(&Packet::ConnAck { rc: rc::NOT_SUPPORTED }), addr).await;
            }
        };
        if client_id.is_empty() || client_id.len() > 23 * 4 || indimq::codec::has_control_chars(&client_id) {
            refuse(self).await;
            return false;
        }
        if self.broker.is_banned(&BanTarget::ClientId(client_id.clone())) {
            refuse(self).await;
            return false;
        }
        let ci = ConnectInfo {
            client_id: &client_id,
            username: None,
            password: None,
            peer: Some(self.addr),
            clean_session: flags.clean,
            protocol: 4,
            listener: &self.cfg.listener,
        };
        if !self.broker.authenticate(&ci) {
            refuse(self).await;
            return false;
        }
        // A clean session, or another client id, starts from scratch.
        if flags.clean || client_id != self.client_id {
            self.set_client(None);
            self.topics.clear();
            self.topic_ids.clear();
            self.next_topic_id = 1;
            self.outbound.clear();
            self.waiting = None;
            self.inbound_qos2.clear();
        }
        self.client_id = client_id;
        self.keep_alive = Duration::from_secs(duration as u64);
        self.will = None;
        if flags.will {
            self.state = State::WillTopic;
            self.send(&Packet::WillTopicReq).await;
            return true;
        }
        self.finish_connect().await
    }

    async fn finish_connect(&mut self) -> bool {
        if self.lc.is_none() {
            let info = ClientInfo {
                client_id: self.client_id.as_str().into(),
                username: None,
                peer: Some(self.addr),
                protocol: 4,
                listener: self.cfg.listener.clone(),
            };
            let lc = self.broker.local_client_as(info);
            self.set_client(Some(lc));
        }
        self.state = State::Active;
        self.send(&Packet::ConnAck { rc: rc::ACCEPTED }).await;
        debug!(client = %self.client_id, addr = %self.addr, "mqttsn client connected");
        true
    }

    /// A fresh topic id (wrapping; a reused id forgets its old topic).
    fn alloc_topic_id(&mut self) -> u16 {
        let id = self.next_topic_id;
        self.next_topic_id = self.next_topic_id.wrapping_add(1).max(1);
        if let Some(old) = self.topics.remove(&id) {
            self.topic_ids.remove(&old);
        }
        id
    }

    fn register(&mut self, topic: &str) -> u16 {
        if let Some(id) = self.topic_ids.get(topic) {
            return *id;
        }
        let id = self.alloc_topic_id();
        self.topics.insert(id, topic.to_owned());
        self.topic_ids.insert(topic.to_owned(), id);
        id
    }

    fn topic_of(&self, flags: Flags, topic_id: u16) -> Option<String> {
        match flags.topic_type {
            topic_type::NORMAL => self.topics.get(&topic_id).cloned(),
            _ => static_topic(&self.cfg, flags, topic_id),
        }
    }

    fn filter_of(&self, flags: Flags, t: &TopicRef) -> Option<String> {
        match t {
            TopicRef::Name(n) => Some(n.clone()),
            TopicRef::Predefined(id) => self.cfg.predefined.get(id).cloned(),
            TopicRef::Short(s) => {
                let _ = flags;
                std::str::from_utf8(s).ok().map(str::to_owned)
            }
        }
    }

    async fn publish_in(&mut self, flags: Flags, topic_id: u16, msg_id: u16, data: Bytes) {
        let Some(topic) = self.topic_of(flags, topic_id) else {
            self.send(&Packet::PubAck { topic_id, msg_id, rc: rc::INVALID_TOPIC_ID }).await;
            return;
        };
        let qos = qos_of(flags.qos);
        if qos == QoS::ExactlyOnce && self.inbound_qos2.contains(&msg_id) {
            // Duplicate of a message already published.
            self.send(&Packet::PubRec { msg_id }).await;
            return;
        }
        let ok = match &self.lc {
            Some(lc) => lc.publish_message(Message::new(topic, data, qos, flags.retain, self.client_id.as_str().into())),
            None => false,
        };
        let code = if ok { rc::ACCEPTED } else { rc::NOT_SUPPORTED };
        match qos {
            QoS::AtMostOnce => {}
            QoS::AtLeastOnce => self.send(&Packet::PubAck { topic_id, msg_id, rc: code }).await,
            QoS::ExactlyOnce if ok => {
                self.inbound_qos2.insert(msg_id);
                self.send(&Packet::PubRec { msg_id }).await;
            }
            QoS::ExactlyOnce => self.send(&Packet::PubAck { topic_id, msg_id, rc: code }).await,
        }
    }

    async fn subscribe(&mut self, flags: Flags, msg_id: u16, topic: TopicRef) {
        let granted = qos_of(flags.qos.max(0)).min(self.cfg.max_qos);
        let reply = |topic_id, code| Packet::SubAck { flags: Flags::qos(granted as i8), topic_id, msg_id, rc: code };
        let Some(filter) = self.filter_of(flags, &topic) else {
            self.send(&reply(0, rc::INVALID_TOPIC_ID)).await;
            return;
        };
        // The topic id goes back before retained messages are sent.
        let topic_id = match &topic {
            TopicRef::Predefined(id) => *id,
            TopicRef::Name(n) if !n.contains(['+', '#']) && indimq::codec::valid_topic(n) => self.register(n),
            _ => 0,
        };
        let ok = self.lc.as_mut().is_some_and(|lc| lc.subscribe(&filter, granted));
        if ok {
            self.send(&reply(topic_id, rc::ACCEPTED)).await;
            self.pump().await;
        } else {
            self.send(&reply(0, rc::NOT_SUPPORTED)).await;
        }
    }

    async fn acked(&mut self, kind: WaitKind, msg_id: u16) {
        if self.waiting.as_ref().is_some_and(|w| w.kind == kind && w.msg_id == msg_id) {
            self.waiting = None;
            self.outbound.pop_front();
            self.pump().await;
        }
    }

    /// Send queued messages until one needs an acknowledgement. The message
    /// at the front of `outbound` stays there until it is acknowledged.
    async fn pump(&mut self) {
        loop {
            if !self.can_send() {
                return;
            }
            if self.outbound.is_empty() {
                match self.lc.as_mut().and_then(|l| l.try_recv_delivery()) {
                    Some((m, q, _)) => self.outbound.push_back((m, q)),
                    None => break,
                }
            }
            let (m, q) = self.outbound.front().cloned().unwrap();
            let q = q.min(self.cfg.max_qos);
            let (tt, topic_id) = if let Some(id) = self.cfg.predefined_rev.get(&*m.topic) {
                (topic_type::PREDEFINED, *id)
            } else if m.topic.len() == 2 {
                let b = m.topic.as_bytes();
                (topic_type::SHORT, u16::from_be_bytes([b[0], b[1]]))
            } else if let Some(id) = self.topic_ids.get(&*m.topic) {
                (topic_type::NORMAL, *id)
            } else {
                // Register the topic first; the PUBLISH follows the REGACK.
                let id = self.alloc_topic_id();
                let msg_id = self.msg_id();
                let bytes = packet::encode(&Packet::Register { topic_id: id, msg_id, topic: m.topic.to_string() });
                let _ = self.sock.send_to(&bytes, self.addr).await;
                self.waiting = Some(Waiting { kind: WaitKind::RegAck, msg_id, bytes, sent: Instant::now(), tries: 0 });
                self.pending_registration = Some((id, m.topic.to_string()));
                return;
            };
            let msg_id = if q == QoS::AtMostOnce { 0 } else { self.msg_id() };
            let flags = Flags { qos: q as i8, retain: m.retain, topic_type: tt, ..Default::default() };
            let bytes = packet::encode(&Packet::Publish { flags, topic_id, msg_id, data: m.payload.clone() });
            let _ = self.sock.send_to(&bytes, self.addr).await;
            match q {
                QoS::AtMostOnce => {
                    self.outbound.pop_front();
                }
                QoS::AtLeastOnce => self.waiting = Some(Waiting { kind: WaitKind::PubAck, msg_id, bytes, sent: Instant::now(), tries: 0 }),
                QoS::ExactlyOnce => self.waiting = Some(Waiting { kind: WaitKind::PubRec, msg_id, bytes, sent: Instant::now(), tries: 0 }),
            }
        }
        // Nothing left: a client that woke up goes back to sleep.
        if let State::Asleep { deadline, awake: true } = self.state {
            self.state = State::Asleep { deadline, awake: false };
            self.send(&Packet::PingResp).await;
        }
    }
}

fn qos_of(q: i8) -> QoS {
    match q {
        1 => QoS::AtLeastOnce,
        2 => QoS::ExactlyOnce,
        _ => QoS::AtMostOnce,
    }
}
