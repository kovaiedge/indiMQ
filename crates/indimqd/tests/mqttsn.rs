//! MQTT-SN gateway end to end: UDP MQTT-SN clients talking to TCP MQTT
//! clients through the broker.

mod common;

use std::{collections::HashMap, net::SocketAddr, time::Duration};

use bytes::Bytes;
use common::*;
use indimq::Broker;
use indimq_codec::QoS;
use indimq_mqttsn::{
    packet::{self, rc, topic_type, Flags, Packet, TopicRef},
    MqttSnConfig, MqttSnGateway,
};
use tokio::{net::UdpSocket, time::timeout};

struct Sn {
    s: UdpSocket,
    gw: SocketAddr,
}

impl Sn {
    async fn new(gw: SocketAddr) -> Sn {
        Sn { s: UdpSocket::bind("127.0.0.1:0").await.unwrap(), gw }
    }
    async fn send(&self, p: Packet) {
        self.s.send_to(&packet::encode(&p), self.gw).await.unwrap();
    }
    async fn recv(&self) -> Packet {
        self.try_recv(T).await.expect("timed out waiting for MQTT-SN packet")
    }
    async fn try_recv(&self, d: Duration) -> Option<Packet> {
        let mut buf = [0u8; 2048];
        let (n, _) = timeout(d, self.s.recv_from(&mut buf)).await.ok()?.unwrap();
        Some(packet::decode(&buf[..n]).unwrap())
    }
    async fn connect(&self, id: &str, duration: u16) {
        self.send(Packet::Connect { flags: Flags { clean: true, ..Default::default() }, duration, client_id: id.into() }).await;
        assert_eq!(self.recv().await, Packet::ConnAck { rc: rc::ACCEPTED });
    }
    async fn register(&self, topic: &str, msg_id: u16) -> u16 {
        self.send(Packet::Register { topic_id: 0, msg_id, topic: topic.into() }).await;
        match self.recv().await {
            Packet::RegAck { topic_id, msg_id: m, rc: 0 } if m == msg_id => topic_id,
            p => panic!("expected REGACK, got {p:?}"),
        }
    }
}

async fn setup(retry_ms: u64) -> (indimq::Running, String, SocketAddr) {
    let mut predefined = HashMap::new();
    predefined.insert("100".to_string(), "plant/line1/temperature".to_string());
    let gw = MqttSnGateway::bind(MqttSnConfig { bind: "127.0.0.1:0".parse().unwrap(), predefined, retry_ms, max_qos: 2, ..Default::default() }).unwrap();
    let gw_addr = gw.local_addr();
    let (r, addr) = start(Broker::builder().config(cfg()).hook(gw)).await;
    (r, addr, gw_addr)
}

#[tokio::test]
async fn publish_qos0_1_2_and_predefined_and_short_topics() {
    let (_b, addr, gw) = setup(10_000).await;
    let mut sub = connect(&addr, "dashboard").await;
    sub.subscribe(&[("#", QoS::ExactlyOnce)]).await.unwrap();
    let sn = Sn::new(gw).await;
    sn.connect("sensor-1", 60).await;
    let tid = sn.register("sensors/s1/temp", 1).await;

    sn.send(Packet::Publish { flags: Flags::qos(0), topic_id: tid, msg_id: 0, data: Bytes::from_static(b"20.1") }).await;
    let m = next(&mut sub).await;
    assert_eq!((&*m.topic, &m.payload[..], m.qos), ("sensors/s1/temp", &b"20.1"[..], QoS::AtMostOnce));

    sn.send(Packet::Publish { flags: Flags { qos: 1, retain: true, ..Default::default() }, topic_id: tid, msg_id: 7, data: Bytes::from_static(b"20.2") }).await;
    assert_eq!(sn.recv().await, Packet::PubAck { topic_id: tid, msg_id: 7, rc: 0 });
    let m = next(&mut sub).await;
    assert_eq!((m.qos, m.retain), (QoS::AtLeastOnce, false), "live delivery of a retained publish");

    // QoS 2 with a duplicate before PUBREL: delivered once.
    let q2 = Packet::Publish { flags: Flags::qos(2), topic_id: tid, msg_id: 8, data: Bytes::from_static(b"once") };
    sn.send(q2.clone()).await;
    assert_eq!(sn.recv().await, Packet::PubRec { msg_id: 8 });
    sn.send(q2).await;
    assert_eq!(sn.recv().await, Packet::PubRec { msg_id: 8 });
    sn.send(Packet::PubRel { msg_id: 8 }).await;
    assert_eq!(sn.recv().await, Packet::PubComp { msg_id: 8 });
    assert_eq!(&next(&mut sub).await.payload[..], b"once");
    none(&mut sub).await;

    // Predefined and short topic ids need no REGISTER.
    let pre = Flags { qos: 1, topic_type: topic_type::PREDEFINED, ..Default::default() };
    sn.send(Packet::Publish { flags: pre, topic_id: 100, msg_id: 9, data: Bytes::from_static(b"71") }).await;
    assert_eq!(sn.recv().await, Packet::PubAck { topic_id: 100, msg_id: 9, rc: 0 });
    assert_eq!(&*next(&mut sub).await.topic, "plant/line1/temperature");
    let short = Flags { qos: 0, topic_type: topic_type::SHORT, ..Default::default() };
    sn.send(Packet::Publish { flags: short, topic_id: u16::from_be_bytes(*b"ab"), msg_id: 0, data: Bytes::from_static(b"s") }).await;
    assert_eq!(&*next(&mut sub).await.topic, "ab");
    // Unknown topic id.
    sn.send(Packet::Publish { flags: Flags::qos(1), topic_id: 999, msg_id: 10, data: Bytes::new() }).await;
    assert_eq!(sn.recv().await, Packet::PubAck { topic_id: 999, msg_id: 10, rc: rc::INVALID_TOPIC_ID });
}

#[tokio::test]
async fn subscribe_wildcard_registers_topics_and_retransmits() {
    let (_b, addr, gw) = setup(300).await;
    let sn = Sn::new(gw).await;
    sn.connect("actuator", 60).await;
    sn.send(Packet::Subscribe { flags: Flags::qos(1), msg_id: 1, topic: TopicRef::Name("cmd/#".into()) }).await;
    assert_eq!(sn.recv().await, Packet::SubAck { flags: Flags::qos(1), topic_id: 0, msg_id: 1, rc: 0 });

    let mut p = connect(&addr, "ops").await;
    p.publish("cmd/valve/7", "open", QoS::AtLeastOnce, false).await.unwrap();
    // The gateway registers the topic id before publishing on it.
    let (tid, reg_id) = match sn.recv().await {
        Packet::Register { topic_id, msg_id, topic } => {
            assert_eq!(topic, "cmd/valve/7");
            (topic_id, msg_id)
        }
        other => panic!("expected REGISTER, got {other:?}"),
    };
    sn.send(Packet::RegAck { topic_id: tid, msg_id: reg_id, rc: 0 }).await;
    let first = match sn.recv().await {
        Packet::Publish { flags, topic_id, msg_id, data } => {
            assert_eq!((flags.qos, flags.dup, topic_id, &data[..]), (1, false, tid, &b"open"[..]));
            msg_id
        }
        other => panic!("expected PUBLISH, got {other:?}"),
    };
    // No PUBACK: retransmitted with DUP.
    match sn.recv().await {
        Packet::Publish { flags, msg_id, .. } => assert!(flags.dup && msg_id == first),
        other => panic!("expected retransmission, got {other:?}"),
    }
    sn.send(Packet::PubAck { topic_id: tid, msg_id: first, rc: 0 }).await;
    // Same topic again: no new REGISTER.
    p.publish("cmd/valve/7", "close", QoS::AtMostOnce, false).await.unwrap();
    match sn.recv().await {
        Packet::Publish { topic_id, data, .. } => assert_eq!((topic_id, &data[..]), (tid, &b"close"[..])),
        other => panic!("expected PUBLISH, got {other:?}"),
    }
    // Subscribing by a full name returns its topic id; unsubscribe works.
    sn.send(Packet::Subscribe { flags: Flags::qos(0), msg_id: 2, topic: TopicRef::Name("status/actuator".into()) }).await;
    match sn.recv().await {
        Packet::SubAck { topic_id, rc: 0, .. } => assert!(topic_id > 0),
        other => panic!("expected SUBACK, got {other:?}"),
    }
    sn.send(Packet::Unsubscribe { flags: Flags::default(), msg_id: 3, topic: TopicRef::Name("cmd/#".into()) }).await;
    assert_eq!(sn.recv().await, Packet::UnsubAck { msg_id: 3 });
    p.publish("cmd/valve/7", "ignored", QoS::AtMostOnce, false).await.unwrap();
    assert!(sn.try_recv(Duration::from_millis(300)).await.is_none());
}

#[tokio::test]
async fn will_on_keep_alive_timeout() {
    let (_b, addr, gw) = setup(10_000).await;
    let mut sub = connect(&addr, "watch").await;
    sub.subscribe(&[("lwt/#", QoS::AtLeastOnce)]).await.unwrap();
    let sn = Sn::new(gw).await;
    sn.send(Packet::Connect { flags: Flags { will: true, clean: true, ..Default::default() }, duration: 1, client_id: "mortal".into() }).await;
    assert_eq!(sn.recv().await, Packet::WillTopicReq);
    sn.send(Packet::WillTopic { flags: Flags::qos(1), topic: "lwt/mortal".into() }).await;
    assert_eq!(sn.recv().await, Packet::WillMsgReq);
    sn.send(Packet::WillMsg { msg: Bytes::from_static(b"offline") }).await;
    assert_eq!(sn.recv().await, Packet::ConnAck { rc: 0 });
    // Silent past 1.5 x keep-alive.
    let m = next(&mut sub).await;
    assert_eq!((&*m.topic, &m.payload[..]), ("lwt/mortal", &b"offline"[..]));
}

#[tokio::test]
async fn sleeping_client_gets_buffered_messages_on_wake() {
    let (_b, addr, gw) = setup(10_000).await;
    let sn = Sn::new(gw).await;
    sn.connect("sleepy", 60).await;
    let pre = Flags { qos: 0, topic_type: topic_type::PREDEFINED, ..Default::default() };
    sn.send(Packet::Subscribe { flags: pre, msg_id: 1, topic: TopicRef::Predefined(100) }).await;
    assert!(matches!(sn.recv().await, Packet::SubAck { topic_id: 100, rc: 0, .. }));
    sn.send(Packet::Disconnect { duration: Some(30) }).await;
    assert_eq!(sn.recv().await, Packet::Disconnect { duration: None });

    let mut p = connect(&addr, "plc").await;
    p.publish("plant/line1/temperature", "70", QoS::AtLeastOnce, false).await.unwrap();
    p.publish("plant/line1/temperature", "71", QoS::AtLeastOnce, false).await.unwrap();
    assert!(sn.try_recv(Duration::from_millis(400)).await.is_none(), "nothing while asleep");

    sn.send(Packet::PingReq { client_id: Some("sleepy".into()) }).await;
    for v in ["70", "71"] {
        match sn.recv().await {
            Packet::Publish { flags, topic_id, data, .. } => {
                assert_eq!((flags.topic_type, topic_id, &data[..]), (topic_type::PREDEFINED, 100, v.as_bytes()));
            }
            other => panic!("expected buffered PUBLISH, got {other:?}"),
        }
    }
    assert_eq!(sn.recv().await, Packet::PingResp, "PINGRESP ends the awake period");
    // Back asleep.
    p.publish("plant/line1/temperature", "72", QoS::AtLeastOnce, false).await.unwrap();
    assert!(sn.try_recv(Duration::from_millis(300)).await.is_none());
}

#[tokio::test]
async fn searchgw_qos_minus_one_and_unknown_clients() {
    let (_b, addr, gw) = setup(10_000).await;
    let sn = Sn::new(gw).await;
    sn.send(Packet::SearchGw { radius: 0 }).await;
    assert_eq!(sn.recv().await, Packet::GwInfo { gw_id: 1 });
    // QoS -1: no CONNECT needed.
    let mut sub = connect(&addr, "sub").await;
    sub.subscribe(&[("plant/#", QoS::AtMostOnce)]).await.unwrap();
    let f = Flags { qos: -1, topic_type: topic_type::PREDEFINED, ..Default::default() };
    sn.send(Packet::Publish { flags: f, topic_id: 100, msg_id: 0, data: Bytes::from_static(b"fire-and-forget") }).await;
    assert_eq!(&next(&mut sub).await.payload[..], b"fire-and-forget");
    // Anything else from an unknown client is answered with DISCONNECT.
    sn.send(Packet::PingReq { client_id: None }).await;
    assert_eq!(sn.recv().await, Packet::Disconnect { duration: None });
    // Keep-alive PING for a connected client.
    sn.connect("pinger", 60).await;
    sn.send(Packet::PingReq { client_id: None }).await;
    assert_eq!(sn.recv().await, Packet::PingResp);
    sn.send(Packet::Disconnect { duration: None }).await;
    assert_eq!(sn.recv().await, Packet::Disconnect { duration: None });
}
