//! Protocol features: server redirection, response information, delayed
//! publish, topic rewrite and auto-subscribe.

mod common;

use std::time::{Duration, Instant};

use bytes::BytesMut;
use common::*;
use indimq::{AutoSubscribe, Broker, DelayedConfig, Redirect, RewriteAction, RewriteRule};
use indimq_codec::{self as codec, reason, ConnAck, Connect, Packet, Properties, QoS, Str};
use indimq_connectors::client::Client;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

/// Send a bare CONNECT and return the CONNACK (the test client hides
/// refused CONNACKs' properties).
async fn raw_connack(addr: &str, id: &str, version: u8) -> ConnAck {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut out = BytesMut::new();
    let c = Connect {
        protocol_level: version,
        clean_session: true,
        keep_alive: 30,
        client_id: Str::from(id),
        will: None,
        username: None,
        password: None,
        props: props(),
    };
    codec::encode(&Packet::Connect(Box::new(c)), &mut out, version);
    s.write_all(&out).await.unwrap();
    let mut buf = BytesMut::new();
    loop {
        if let Some(p) = codec::decode(&mut buf, 1 << 20, version).unwrap() {
            match p {
                Packet::ConnAck(a) => return *a,
                p => panic!("expected CONNACK, got {p:?}"),
            }
        }
        assert!(timeout(T, s.read_buf(&mut buf)).await.unwrap().unwrap() > 0, "connection closed");
    }
}

#[tokio::test]
async fn redirect_at_connect_and_drain_at_runtime() {
    let mut c = cfg();
    c.redirect = Some(Redirect { server_reference: "mqtt2.example.com:1883".into(), permanent: true });
    let (b, addr) = start(Broker::builder().config(c)).await;
    let a = raw_connack(&addr, "x", codec::V5).await;
    assert_eq!(a.code, reason::SERVER_MOVED);
    assert_eq!(a.props.server_reference.as_deref(), Some("mqtt2.example.com:1883"));
    // 3.1.1 has no Server Reference: "server unavailable".
    assert_eq!(raw_connack(&addr, "y", codec::V311).await.code, 3);

    // Back to normal, then drain connected clients to another node.
    b.handle.set_redirect(None, false);
    let mut v5 = connect5(&addr, "v5").await;
    let mut v3 = connect(&addr, "v3").await;
    b.handle.set_redirect(Some(Redirect { server_reference: "node-b:1883".into(), permanent: false }), true);
    match timeout(T, v5.recv()).await.unwrap().unwrap() {
        Packet::Disconnect(d) => {
            assert_eq!(d.reason, reason::USE_ANOTHER_SERVER);
            assert_eq!(d.props.unwrap().server_reference.as_deref(), Some("node-b:1883"));
        }
        p => panic!("expected DISCONNECT, got {p:?}"),
    }
    assert!(timeout(T, v3.recv()).await.unwrap().is_err(), "3.1.1 client is just disconnected");
    assert_eq!(raw_connack(&addr, "z", codec::V5).await.code, reason::USE_ANOTHER_SERVER);
}

#[tokio::test]
async fn response_information_on_request() {
    let mut c = cfg();
    c.response_information = Some("responses/{client_id}".into());
    let (_b, addr) = start(Broker::builder().config(c)).await;
    let asked = Client::connect(&addr, opts5p("dev-9", Properties { request_response_information: Some(1), ..Default::default() })).await.unwrap();
    assert_eq!(asked.connack.props.response_information.as_deref(), Some("responses/dev-9"));
    let not_asked = connect5(&addr, "dev-10").await;
    assert_eq!(not_asked.connack.props.response_information, None);
}

#[tokio::test]
async fn delayed_publish() {
    let mut c = cfg();
    c.delayed = Some(DelayedConfig { max_delay: Duration::from_secs(60), max_messages: 2 });
    let (b, addr) = start(Broker::builder().config(c)).await;
    let mut sub = connect5(&addr, "sub").await;
    sub.subscribe(&[("t/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect5(&addr, "pub").await;
    let sent = Instant::now();
    assert_eq!(p.publish("$delayed/1/t/a", "later", QoS::AtLeastOnce, false).await.unwrap(), reason::SUCCESS);
    none(&mut sub).await;
    let m = next(&mut sub).await;
    assert_eq!((&*m.topic, &m.payload[..]), ("t/a", &b"later"[..]));
    assert!(sent.elapsed() >= Duration::from_millis(900), "arrived after {:?}", sent.elapsed());
    // Zero delay publishes at once.
    p.publish("$delayed/0/t/now", "now", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&*next(&mut sub).await.topic, "t/now");
    // Malformed, too long, over quota, reserved target.
    assert_eq!(p.publish("$delayed/abc/t/x", "", QoS::AtLeastOnce, false).await.unwrap(), reason::TOPIC_NAME_INVALID);
    assert_eq!(p.publish("$delayed/5/", "", QoS::AtLeastOnce, false).await.unwrap(), reason::TOPIC_NAME_INVALID);
    assert_eq!(p.publish("$delayed/61/t/x", "", QoS::AtLeastOnce, false).await.unwrap(), reason::IMPLEMENTATION_SPECIFIC);
    assert_eq!(p.publish("$delayed/30/$SYS/x", "", QoS::AtLeastOnce, false).await.unwrap(), reason::NOT_AUTHORIZED);
    p.publish("$delayed/30/t/1", "", QoS::AtLeastOnce, false).await.unwrap();
    p.publish("$delayed/30/t/2", "", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(p.publish("$delayed/30/t/3", "", QoS::AtLeastOnce, false).await.unwrap(), reason::QUOTA_EXCEEDED);
    assert_eq!(b.handle.stats().delayed, 2);
}

#[tokio::test]
async fn delayed_publish_can_be_disabled() {
    let mut c = cfg();
    c.delayed = None;
    let (_b, addr) = start(Broker::builder().config(c)).await;
    let mut p = connect5(&addr, "pub").await;
    assert_eq!(p.publish("$delayed/1/t", "x", QoS::AtLeastOnce, false).await.unwrap(), reason::NOT_AUTHORIZED);
}

#[tokio::test]
async fn topic_rewrite_for_publish_and_subscribe() {
    let mut c = cfg();
    c.rewrite = vec![
        RewriteRule::new(RewriteAction::Publish, "legacy/+/temp", "plant/{1}/temperature"),
        RewriteRule::new(RewriteAction::Subscribe, "my/cmd", "devices/{client_id}/cmd"),
        RewriteRule::new(RewriteAction::All, "old/#", "new/{1}"),
    ];
    let (_b, addr) = start(Broker::builder().config(c)).await;
    let mut sub = connect(&addr, "dash").await;
    sub.subscribe(&[("plant/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut legacy = connect(&addr, "plc").await;
    legacy.publish("legacy/l3/temp", "21.5", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&*next(&mut sub).await.topic, "plant/l3/temperature");

    // A device subscribes to a short alias of its own command topic.
    let mut dev = connect(&addr, "dev-7").await;
    dev.subscribe(&[("my/cmd", QoS::AtLeastOnce)]).await.unwrap();
    legacy.publish("devices/dev-7/cmd", "reboot", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&*next(&mut dev).await.topic, "devices/dev-7/cmd");
    // "my/cmd" is a subscribe-only rule: publishing to it is not rewritten.
    legacy.publish("my/cmd", "x", QoS::AtLeastOnce, false).await.unwrap();
    none(&mut dev).await;

    // "All" rules rewrite both sides, including unsubscribe.
    let mut both = connect(&addr, "both").await;
    both.subscribe(&[("old/#", QoS::AtLeastOnce)]).await.unwrap();
    legacy.publish("old/a/b", "1", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&*next(&mut both).await.topic, "new/a/b");
    both.unsubscribe(&["old/#"]).await.unwrap();
    legacy.publish("new/a/b", "2", QoS::AtLeastOnce, false).await.unwrap();
    none(&mut both).await;
}

#[tokio::test]
async fn auto_subscribe_on_connect() {
    let mut c = cfg();
    c.auto_subscribe = vec![
        AutoSubscribe::new("devices/{client_id}/cmd", QoS::AtLeastOnce),
        AutoSubscribe::new("broadcast/#", QoS::AtMostOnce),
        AutoSubscribe::new("users/{username}/inbox", QoS::AtLeastOnce),
    ];
    let (b, addr) = start(Broker::builder().config(c)).await;
    let mut p = connect(&addr, "ops").await;
    p.publish("broadcast/notice", "retained hello", QoS::AtLeastOnce, true).await.unwrap();

    let mut dev = connect(&addr, "dev-1").await;
    // Retained messages for auto-subscriptions arrive like for normal ones.
    let m = next(&mut dev).await;
    assert_eq!((&*m.topic, m.retain), ("broadcast/notice", true));
    p.publish("devices/dev-1/cmd", "on", QoS::AtLeastOnce, false).await.unwrap();
    let m = next(&mut dev).await;
    assert_eq!((&*m.topic, m.qos), ("devices/dev-1/cmd", QoS::AtLeastOnce));
    let subs = b.handle.clients().into_iter().find(|c| c.client_id == "dev-1").unwrap().subscriptions;
    // No username: the {username} rule is skipped.
    assert_eq!(subs.len(), 2, "{subs:?}");
}
