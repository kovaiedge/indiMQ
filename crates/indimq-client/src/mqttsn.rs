//! MQTT-SN v1.2 client over UDP (feature `mqttsn`), for sensors on
//! constrained networks that talk to a gateway such as IndiMQ's.
//!
//! * Topic names are registered with the gateway on first use; predefined
//!   topic ids and two-character short topics need no registration.
//! * QoS 0, 1 and 2 with retransmission; QoS -1 (no connection at all) with
//!   [`publish_qos_neg1`].
//! * Keep-alive pings, and automatic reconnect + re-subscribe if the gateway
//!   stops answering.
//! * Sleeping clients: [`SnClient::sleep`], then [`SnClient::wake`] to collect
//!   the messages the gateway buffered.
//!
//! ```no_run
//! use indimq_client::mqttsn::{SnClient, SnOptions};
//!
//! # async fn demo() -> indimq_client::Result<()> {
//! let sn = SnClient::connect("127.0.0.1:1884", SnOptions::new("sensor-9")).await?;
//! let mut sub = sn.subscribe("cmd/sensor-9", 1).await?;
//! sn.publish("plant/line1/temperature", "21.5", 1).await?;
//! if let Some(m) = sub.recv().await {
//!     println!("{} -> {:?}", m.topic, m.payload);
//! }
//! # Ok(()) }
//! ```

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        atomic::{AtomicU16, AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

use bytes::Bytes;
use indimq_codec::mqttsn::{decode, encode};
pub use indimq_codec::mqttsn::{rc, topic_type, Flags, Packet, TopicRef};
use tokio::{
    net::{lookup_host, ToSocketAddrs, UdpSocket},
    sync::{oneshot, watch},
};

use crate::{
    error::{Error, Result},
    queue::{Limit, Overflow, Queue},
};

/// MQTT-SN connection settings.
#[derive(Debug, Clone)]
pub struct SnOptions {
    pub client_id: String,
    /// Ping interval the gateway expects (default 60 s).
    pub keep_alive: Duration,
    pub clean: bool,
    /// Wait this long for an answer before sending again (default 2 s).
    pub retry: Duration,
    /// Give up after this many resends (default 3).
    pub retries: u32,
    /// Topic names with ids agreed in advance with the gateway.
    pub predefined: HashMap<String, u16>,
    /// Will topic, message, QoS and retain.
    pub will: Option<(String, Bytes, i8, bool)>,
    /// Reconnect and re-subscribe when the gateway stops answering (default `true`).
    pub reconnect: bool,
    /// Size limit per subscription (default: none). Over UDP there is no
    /// backpressure, so `Overflow::Block` acts like `Overflow::DropNewest`.
    pub subscription_limit: Limit,
}

impl SnOptions {
    pub fn new(client_id: impl Into<String>) -> SnOptions {
        SnOptions {
            client_id: client_id.into(),
            keep_alive: Duration::from_secs(60),
            clean: true,
            retry: Duration::from_secs(2),
            retries: 3,
            predefined: HashMap::new(),
            will: None,
            reconnect: true,
            subscription_limit: Limit::default(),
        }
    }
    pub fn predefined(mut self, topic: impl Into<String>, id: u16) -> SnOptions {
        self.predefined.insert(topic.into(), id);
        self
    }
    pub fn subscription_limit(mut self, limit: Limit) -> SnOptions {
        self.subscription_limit = limit;
        self
    }
    pub fn will(mut self, topic: impl Into<String>, payload: impl Into<Bytes>, qos: i8, retain: bool) -> SnOptions {
        self.will = Some((topic.into(), payload.into(), qos.clamp(0, 2), retain));
        self
    }
}

/// A message from the gateway.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnMessage {
    pub topic: String,
    pub payload: Bytes,
    pub qos: i8,
    pub retain: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnState {
    Connecting,
    Active,
    Asleep,
    Lost,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    ConnAck,
    WillTopicReq,
    WillMsgReq,
    PingResp,
    Disconnect,
    RegAck(u16),
    PubAck(u16),
    PubRec(u16),
    PubComp(u16),
    SubAck(u16),
    UnsubAck(u16),
}

type Route = (Vec<String>, Arc<Queue<SnMessage>>);

struct Inner {
    sock: Arc<UdpSocket>,
    o: SnOptions,
    calls: Mutex<HashMap<Key, oneshot::Sender<Packet>>>,
    /// Topic id -> name, for incoming PUBLISH.
    names: Mutex<HashMap<u16, String>>,
    /// Name -> id we registered.
    ids: Mutex<HashMap<String, u16>>,
    routes: Mutex<HashMap<u64, Route>>,
    subs: Mutex<Vec<(String, i8)>>,
    in_qos2: Mutex<HashSet<u16>>,
    next_msg: AtomicU16,
    next_route: AtomicU64,
    state: Mutex<SnState>,
    lost: tokio::sync::Notify,
    _stop: watch::Sender<()>,
}

/// An MQTT-SN client. Cheap to clone; the tasks stop when the last clone is dropped.
#[derive(Clone)]
pub struct SnClient {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for SnClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnClient").field("client_id", &self.inner.o.client_id).field("state", &*self.inner.state.lock().unwrap()).finish()
    }
}

/// Messages for one subscribe call.
#[derive(Debug)]
pub struct SnSubscription {
    q: Arc<Queue<SnMessage>>,
    id: u64,
    inner: Weak<Inner>,
}

impl SnSubscription {
    pub async fn recv(&mut self) -> Option<SnMessage> {
        self.q.pop().await
    }
    pub fn try_recv(&mut self) -> Option<SnMessage> {
        self.q.try_pop()
    }
    /// Messages discarded because the queue was full.
    pub fn dropped(&self) -> u64 {
        self.q.dropped()
    }
}

impl Drop for SnSubscription {
    fn drop(&mut self) {
        self.q.close();
        if let Some(i) = self.inner.upgrade() {
            i.routes.lock().unwrap().remove(&self.id);
        }
    }
}

async fn resolve(addr: impl ToSocketAddrs) -> Result<SocketAddr> {
    lookup_host(addr).await?.next().ok_or_else(|| Error::InvalidUrl("gateway address did not resolve".into()))
}

async fn bind_for(gw: SocketAddr) -> Result<UdpSocket> {
    let s = UdpSocket::bind(if gw.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" }).await?;
    s.connect(gw).await?;
    Ok(s)
}

/// Publish with QoS -1: one datagram, no connection, no acknowledgement.
/// The topic must be predefined (`TopicRef::Predefined`) or short (`TopicRef::Short`).
pub async fn publish_qos_neg1(gateway: impl ToSocketAddrs, topic: TopicRef, payload: impl Into<Bytes>, retain: bool) -> Result<()> {
    let (tt, id) = match topic {
        TopicRef::Predefined(id) => (topic_type::PREDEFINED, id),
        TopicRef::Short(b) => (topic_type::SHORT, u16::from_be_bytes(b)),
        TopicRef::Name(_) => return Err(Error::Unsupported("QoS -1 with a topic name (use a predefined or short topic)")),
    };
    let s = bind_for(resolve(gateway).await?).await?;
    let p = Packet::Publish { flags: Flags { qos: -1, retain, topic_type: tt, ..Default::default() }, topic_id: id, msg_id: 0, data: payload.into() };
    s.send(&encode(&p)).await?;
    Ok(())
}

impl SnClient {
    /// Connect to the gateway (`host:port`) and start the keep-alive.
    pub async fn connect(gateway: impl ToSocketAddrs, o: SnOptions) -> Result<SnClient> {
        let gw = resolve(gateway).await?;
        let sock = Arc::new(bind_for(gw).await?);
        let (stop, stop_rx) = watch::channel(());
        let inner = Arc::new(Inner {
            sock: sock.clone(),
            o,
            calls: Mutex::new(HashMap::new()),
            names: Mutex::new(HashMap::new()),
            ids: Mutex::new(HashMap::new()),
            routes: Mutex::new(HashMap::new()),
            subs: Mutex::new(Vec::new()),
            in_qos2: Mutex::new(HashSet::new()),
            next_msg: AtomicU16::new(0),
            next_route: AtomicU64::new(1),
            state: Mutex::new(SnState::Connecting),
            lost: tokio::sync::Notify::new(),
            _stop: stop,
        });
        tokio::spawn(receive(sock, Arc::downgrade(&inner), stop_rx.clone()));
        let c = SnClient { inner };
        c.handshake().await?;
        tokio::spawn(keep_alive(Arc::downgrade(&c.inner), stop_rx));
        Ok(c)
    }

    fn set_state(&self, s: SnState) {
        *self.inner.state.lock().unwrap() = s;
    }

    fn state(&self) -> SnState {
        *self.inner.state.lock().unwrap()
    }

    /// Connected and awake.
    pub fn is_active(&self) -> bool {
        self.state() == SnState::Active
    }

    fn msg_id(&self) -> u16 {
        loop {
            let id = self.inner.next_msg.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
            if id != 0 {
                return id;
            }
        }
    }

    async fn send(&self, p: &Packet) -> Result<()> {
        self.inner.sock.send(&encode(p)).await?;
        Ok(())
    }

    /// Send `p` and wait for the answer `key`, resending on timeout.
    async fn call(&self, p: &Packet, key: Key) -> Result<Packet> {
        let (tx, mut rx) = oneshot::channel();
        self.inner.calls.lock().unwrap().insert(key, tx);
        let bytes = encode(p);
        // Resent PUBLISHes carry the DUP flag.
        let dup = match p {
            Packet::Publish { flags, topic_id, msg_id, data } => {
                encode(&Packet::Publish { flags: Flags { dup: true, ..*flags }, topic_id: *topic_id, msg_id: *msg_id, data: data.clone() })
            }
            _ => bytes.clone(),
        };
        for attempt in 0..=self.inner.o.retries {
            self.inner.sock.send(if attempt == 0 { &bytes } else { &dup }).await?;
            match tokio::time::timeout(self.inner.o.retry, &mut rx).await {
                Ok(Ok(p)) => return Ok(p),
                Ok(Err(_)) => return Err(Error::Closed),
                Err(_) => continue,
            }
        }
        self.inner.calls.lock().unwrap().remove(&key);
        Err(Error::Timeout)
    }

    async fn handshake(&self) -> Result<()> {
        let o = &self.inner.o;
        let flags = Flags { clean: o.clean, will: o.will.is_some(), ..Default::default() };
        let connect = Packet::Connect { flags, duration: o.keep_alive.as_secs().min(u16::MAX as u64) as u16, client_id: o.client_id.clone() };
        let rsp = if let Some((topic, msg, qos, retain)) = &o.will {
            let (ttx, trx) = oneshot::channel();
            let (mtx, mrx) = oneshot::channel();
            {
                let mut c = self.inner.calls.lock().unwrap();
                c.insert(Key::WillTopicReq, ttx);
                c.insert(Key::WillMsgReq, mtx);
            }
            let r = async {
                self.send(&connect).await?;
                tokio::time::timeout(o.retry * (o.retries + 1), trx).await.map_err(|_| Error::Timeout)?.map_err(|_| Error::Closed)?;
                self.send(&Packet::WillTopic { flags: Flags { qos: *qos, retain: *retain, ..Default::default() }, topic: topic.clone() }).await?;
                tokio::time::timeout(o.retry * (o.retries + 1), mrx).await.map_err(|_| Error::Timeout)?.map_err(|_| Error::Closed)?;
                self.call(&Packet::WillMsg { msg: msg.clone() }, Key::ConnAck).await
            }
            .await;
            let mut c = self.inner.calls.lock().unwrap();
            c.remove(&Key::WillTopicReq);
            c.remove(&Key::WillMsgReq);
            r?
        } else {
            self.call(&connect, Key::ConnAck).await?
        };
        match rsp {
            Packet::ConnAck { rc: rc::ACCEPTED } => {
                if o.clean {
                    self.inner.ids.lock().unwrap().clear();
                    self.inner.names.lock().unwrap().clear();
                    self.inner.in_qos2.lock().unwrap().clear();
                }
                self.set_state(SnState::Active);
                Ok(())
            }
            Packet::ConnAck { rc } => Err(Error::ConnectRejected(rc)),
            p => Err(Error::Protocol(format!("expected CONNACK, got {p:?}"))),
        }
    }

    /// Connect again (after [`sleep`](Self::sleep), or by hand after a loss)
    /// and restore the subscriptions.
    pub async fn reconnect(&self) -> Result<()> {
        if self.state() == SnState::Closed {
            return Err(Error::Closed);
        }
        self.handshake().await?;
        let subs = self.inner.subs.lock().unwrap().clone();
        for (f, q) in subs {
            self.subscribe_raw(&f, q).await?;
        }
        Ok(())
    }

    fn topic_ref(&self, topic: &str) -> Option<(u8, u16)> {
        if let Some(id) = self.inner.o.predefined.get(topic) {
            return Some((topic_type::PREDEFINED, *id));
        }
        if topic.len() == 2 && !topic.contains(['+', '#']) {
            let b = topic.as_bytes();
            return Some((topic_type::SHORT, u16::from_be_bytes([b[0], b[1]])));
        }
        self.inner.ids.lock().unwrap().get(topic).map(|id| (topic_type::NORMAL, *id))
    }

    /// Register a topic name with the gateway and get its id.
    pub async fn register(&self, topic: &str) -> Result<u16> {
        if !indimq_codec::valid_topic(topic) {
            return Err(Error::InvalidTopic(topic.to_string()));
        }
        let msg_id = self.msg_id();
        match self.call(&Packet::Register { topic_id: 0, msg_id, topic: topic.to_string() }, Key::RegAck(msg_id)).await? {
            Packet::RegAck { topic_id, rc: rc::ACCEPTED, .. } => {
                self.inner.ids.lock().unwrap().insert(topic.to_string(), topic_id);
                self.inner.names.lock().unwrap().insert(topic_id, topic.to_string());
                Ok(topic_id)
            }
            Packet::RegAck { rc, .. } => Err(Error::Rejected(rc)),
            p => Err(Error::Protocol(format!("expected REGACK, got {p:?}"))),
        }
    }

    fn ready(&self) -> Result<()> {
        match self.state() {
            SnState::Active => Ok(()),
            SnState::Closed => Err(Error::Closed),
            _ => Err(Error::NotConnected),
        }
    }

    /// Publish with QoS 0, 1 or 2; waits for PUBACK / PUBCOMP.
    pub async fn publish(&self, topic: &str, payload: impl Into<Bytes>, qos: i8) -> Result<()> {
        self.publish_with(topic, payload.into(), qos, false).await
    }

    /// Publish a retained message.
    pub async fn publish_retained(&self, topic: &str, payload: impl Into<Bytes>, qos: i8) -> Result<()> {
        self.publish_with(topic, payload.into(), qos, true).await
    }

    async fn publish_with(&self, topic: &str, data: Bytes, qos: i8, retain: bool) -> Result<()> {
        self.ready()?;
        let qos = qos.clamp(0, 2);
        for attempt in 0..2 {
            let (tt, topic_id) = match self.topic_ref(topic) {
                Some(r) => r,
                None => (topic_type::NORMAL, self.register(topic).await?),
            };
            let msg_id = if qos == 0 { 0 } else { self.msg_id() };
            let p = Packet::Publish { flags: Flags { qos, retain, topic_type: tt, ..Default::default() }, topic_id, msg_id, data: data.clone() };
            let rsp = match qos {
                0 => return self.send(&p).await,
                1 => self.call(&p, Key::PubAck(msg_id)).await?,
                _ => self.call(&p, Key::PubRec(msg_id)).await?,
            };
            match rsp {
                Packet::PubAck { rc: rc::ACCEPTED, .. } => return Ok(()),
                Packet::PubAck { rc: rc::INVALID_TOPIC_ID, .. } if attempt == 0 && tt == topic_type::NORMAL => {
                    // The gateway forgot the registration: register again.
                    self.inner.ids.lock().unwrap().remove(topic);
                }
                Packet::PubAck { rc, .. } => return Err(Error::Rejected(rc)),
                Packet::PubRec { .. } => {
                    return match self.call(&Packet::PubRel { msg_id }, Key::PubComp(msg_id)).await? {
                        Packet::PubComp { .. } => Ok(()),
                        p => Err(Error::Protocol(format!("expected PUBCOMP, got {p:?}"))),
                    };
                }
                p => return Err(Error::Protocol(format!("unexpected answer to PUBLISH: {p:?}"))),
            }
        }
        Err(Error::Rejected(rc::INVALID_TOPIC_ID))
    }

    async fn subscribe_raw(&self, filter: &str, qos: i8) -> Result<u8> {
        let (tt, topic) = match self.topic_ref(filter) {
            Some((topic_type::PREDEFINED, id)) => (topic_type::PREDEFINED, TopicRef::Predefined(id)),
            Some((topic_type::SHORT, id)) => (topic_type::SHORT, TopicRef::Short(id.to_be_bytes())),
            _ => (topic_type::NORMAL, TopicRef::Name(filter.to_string())),
        };
        let msg_id = self.msg_id();
        let p = Packet::Subscribe { flags: Flags { qos, topic_type: tt, ..Default::default() }, msg_id, topic };
        match self.call(&p, Key::SubAck(msg_id)).await? {
            Packet::SubAck { rc: rc::ACCEPTED, topic_id, flags, .. } => {
                if tt == topic_type::NORMAL && topic_id != 0 && !filter.contains(['+', '#']) {
                    self.inner.names.lock().unwrap().insert(topic_id, filter.to_string());
                }
                Ok(flags.qos.max(0) as u8)
            }
            Packet::SubAck { rc, .. } => Err(Error::Rejected(rc)),
            p => Err(Error::Protocol(format!("expected SUBACK, got {p:?}"))),
        }
    }

    /// Subscribe to a topic name, filter (`+`/`#`), predefined or short topic.
    pub async fn subscribe(&self, filter: &str, qos: i8) -> Result<SnSubscription> {
        self.ready()?;
        if !indimq_codec::valid_filter(filter) {
            return Err(Error::InvalidTopic(filter.to_string()));
        }
        let qos = qos.clamp(0, 2);
        self.subscribe_raw(filter, qos).await?;
        let mut limit = self.inner.o.subscription_limit;
        if limit.overflow == Overflow::Block {
            limit.overflow = Overflow::DropNewest;
        }
        let q = Queue::new(limit, None);
        let id = self.inner.next_route.fetch_add(1, Ordering::Relaxed);
        self.inner.routes.lock().unwrap().insert(id, (vec![filter.to_string()], q.clone()));
        {
            let mut subs = self.inner.subs.lock().unwrap();
            if !subs.iter().any(|(f, _)| f == filter) {
                subs.push((filter.to_string(), qos));
            }
        }
        Ok(SnSubscription { q, id, inner: Arc::downgrade(&self.inner) })
    }

    pub async fn unsubscribe(&self, filter: &str) -> Result<()> {
        self.ready()?;
        self.inner.subs.lock().unwrap().retain(|(f, _)| f != filter);
        let (tt, topic) = match self.topic_ref(filter) {
            Some((topic_type::PREDEFINED, id)) => (topic_type::PREDEFINED, TopicRef::Predefined(id)),
            _ => (topic_type::NORMAL, TopicRef::Name(filter.to_string())),
        };
        let msg_id = self.msg_id();
        let p = Packet::Unsubscribe { flags: Flags { topic_type: tt, ..Default::default() }, msg_id, topic };
        self.call(&p, Key::UnsubAck(msg_id)).await?;
        Ok(())
    }

    /// Tell the gateway we sleep for `duration`; it buffers our messages.
    /// Call [`wake`](Self::wake) to fetch them, [`reconnect`](Self::reconnect) to become active again.
    pub async fn sleep(&self, duration: Duration) -> Result<()> {
        self.ready()?;
        let secs = duration.as_secs().clamp(1, u16::MAX as u64) as u16;
        self.call(&Packet::Disconnect { duration: Some(secs) }, Key::Disconnect).await?;
        self.set_state(SnState::Asleep);
        Ok(())
    }

    /// While asleep: collect the buffered messages (they arrive on the
    /// subscriptions) and stay asleep.
    pub async fn wake(&self) -> Result<()> {
        if self.state() != SnState::Asleep {
            return Err(Error::Unsupported("wake() while not asleep"));
        }
        self.call(&Packet::PingReq { client_id: Some(self.inner.o.client_id.clone()) }, Key::PingResp).await?;
        Ok(())
    }

    /// Disconnect for good.
    pub async fn disconnect(&self) -> Result<()> {
        let r = match self.state() {
            SnState::Active | SnState::Asleep => self.call(&Packet::Disconnect { duration: None }, Key::Disconnect).await.map(|_| ()),
            _ => Ok(()),
        };
        self.set_state(SnState::Closed);
        self.inner.lost.notify_waiters();
        r
    }
}

fn key_for(p: &Packet) -> Option<Key> {
    Some(match p {
        Packet::ConnAck { .. } => Key::ConnAck,
        Packet::WillTopicReq => Key::WillTopicReq,
        Packet::WillMsgReq => Key::WillMsgReq,
        Packet::PingResp => Key::PingResp,
        Packet::RegAck { msg_id, .. } => Key::RegAck(*msg_id),
        Packet::PubAck { msg_id, .. } => Key::PubAck(*msg_id),
        Packet::PubRec { msg_id } => Key::PubRec(*msg_id),
        Packet::PubComp { msg_id } => Key::PubComp(*msg_id),
        Packet::SubAck { msg_id, .. } => Key::SubAck(*msg_id),
        Packet::UnsubAck { msg_id } => Key::UnsubAck(*msg_id),
        Packet::Disconnect { .. } => Key::Disconnect,
        _ => return None,
    })
}

async fn receive(sock: Arc<UdpSocket>, weak: Weak<Inner>, mut stop: watch::Receiver<()>) {
    let mut buf = vec![0u8; 65_536];
    loop {
        let n = tokio::select! {
            r = sock.recv(&mut buf) => match r {
                Ok(n) => n,
                Err(e) => {
                    tracing::debug!("mqtt-sn: receive failed: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
            _ = stop.changed() => return,
        };
        let Some(inner) = weak.upgrade() else { return };
        let Ok(p) = decode(&buf[..n]) else {
            tracing::debug!("mqtt-sn: undecodable datagram ({n} bytes)");
            continue;
        };
        let c = SnClient { inner };
        // Answers to our requests. A PUBACK can also refuse a QoS 2 PUBLISH.
        if let Some(mut k) = key_for(&p) {
            if let (Key::PubAck(id), false) = (k, c.inner.calls.lock().unwrap().contains_key(&k)) {
                k = Key::PubRec(id);
            }
            if let Some(tx) = c.inner.calls.lock().unwrap().remove(&k) {
                let _ = tx.send(p);
                continue;
            }
            if let Packet::Disconnect { .. } = p {
                tracing::debug!("mqtt-sn: gateway disconnected us");
                c.set_state(SnState::Lost);
                c.inner.lost.notify_waiters();
            }
            continue;
        }
        match p {
            Packet::Register { topic_id, msg_id, topic } => {
                c.inner.names.lock().unwrap().insert(topic_id, topic);
                let _ = c.send(&Packet::RegAck { topic_id, msg_id, rc: rc::ACCEPTED }).await;
            }
            Packet::Publish { flags, topic_id, msg_id, data } => {
                let topic = match flags.topic_type {
                    topic_type::PREDEFINED => c.inner.o.predefined.iter().find(|(_, id)| **id == topic_id).map(|(t, _)| t.clone()),
                    topic_type::SHORT => String::from_utf8(topic_id.to_be_bytes().to_vec()).ok(),
                    _ => c.inner.names.lock().unwrap().get(&topic_id).cloned(),
                };
                let Some(topic) = topic else {
                    if flags.qos >= 1 {
                        let _ = c.send(&Packet::PubAck { topic_id, msg_id, rc: rc::INVALID_TOPIC_ID }).await;
                    }
                    continue;
                };
                let fresh = flags.qos < 2 || c.inner.in_qos2.lock().unwrap().insert(msg_id);
                if fresh {
                    let m = SnMessage { topic, payload: data, qos: flags.qos, retain: flags.retain };
                    for (filters, q) in c.inner.routes.lock().unwrap().values() {
                        if filters.iter().any(|f| indimq_codec::matches(f, &m.topic)) {
                            q.push(m.clone());
                        }
                    }
                }
                match flags.qos {
                    1 => {
                        let _ = c.send(&Packet::PubAck { topic_id, msg_id, rc: rc::ACCEPTED }).await;
                    }
                    2 => {
                        let _ = c.send(&Packet::PubRec { msg_id }).await;
                    }
                    _ => {}
                }
            }
            Packet::PubRel { msg_id } => {
                c.inner.in_qos2.lock().unwrap().remove(&msg_id);
                let _ = c.send(&Packet::PubComp { msg_id }).await;
            }
            Packet::PingReq { .. } => {
                let _ = c.send(&Packet::PingResp).await;
            }
            other => tracing::trace!("mqtt-sn: ignoring {other:?}"),
        }
    }
}

async fn keep_alive(weak: Weak<Inner>, mut stop: watch::Receiver<()>) {
    let every = {
        let Some(i) = weak.upgrade() else { return };
        i.o.keep_alive.mul_f32(0.75).max(Duration::from_millis(500))
    };
    let mut backoff = Duration::from_millis(500);
    loop {
        let Some(inner) = weak.upgrade() else { return };
        let c = SnClient { inner };
        let state = c.state();
        let wait = if state == SnState::Lost { backoff } else { every };
        let lost = c.inner.clone();
        drop(c);
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = lost.lost.notified() => {}
            _ = stop.changed() => return,
        }
        drop(lost);
        let Some(inner) = weak.upgrade() else { return };
        let c = SnClient { inner };
        match c.state() {
            SnState::Active => {
                if c.call(&Packet::PingReq { client_id: None }, Key::PingResp).await.is_err() && c.state() == SnState::Active {
                    tracing::debug!("mqtt-sn: gateway stopped answering");
                    c.set_state(SnState::Lost);
                }
            }
            SnState::Lost if c.inner.o.reconnect => match c.reconnect().await {
                Ok(()) => backoff = Duration::from_millis(500),
                Err(e) => {
                    tracing::debug!("mqtt-sn: reconnect failed: {e}");
                    if c.state() != SnState::Closed {
                        c.set_state(SnState::Lost);
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            },
            SnState::Closed => return,
            _ => {}
        }
    }
}
