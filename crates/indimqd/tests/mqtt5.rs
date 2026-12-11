//! MQTT 5 behaviour over real sockets.

mod common;

use std::time::Duration;

use common::*;
use indimq::{Broker, Config};
use indimq_auth::{AclAction, AclRule, AuthConfig, AuthPlugin, Permission, User};
use indimq_codec::{reason, Ack, Disconnect, LastWill, Packet, Properties, Publish, QoS, Str, SubOptions, SubscribeFilter};
use indimq_connectors::client::{Client, ConnectOptions};
use tokio::time::{sleep, timeout};

#[tokio::test]
async fn connack_properties_and_assigned_id() {
    let (_b, addr) = plain().await;
    let c = Client::connect(&addr, opts5("")).await.unwrap();
    let p = &c.connack.props;
    let id = p.assigned_client_identifier.as_deref().expect("assigned id");
    assert!(id.starts_with("auto-"));
    assert_eq!(p.receive_maximum, Some(1024));
    assert_eq!(p.topic_alias_maximum, Some(64));
    assert_eq!(p.maximum_packet_size, Some(1 << 20));
}

#[tokio::test]
async fn properties_pass_through_and_strip_for_v3() {
    let (_b, addr) = plain().await;
    let mut s5 = connect5(&addr, "s5").await;
    s5.subscribe(&[("req/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut s3 = connect(&addr, "s3").await;
    s3.subscribe(&[("req/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect5(&addr, "p").await;
    let props = Properties {
        user_properties: vec![("site".into(), "cbe".into()), ("line".into(), "2".into())],
        content_type: Some("application/json".into()),
        response_topic: Some("resp/p".into()),
        correlation_data: Some(b"abc".to_vec().into()),
        payload_format_indicator: Some(1),
        ..Default::default()
    };
    p.publish_with("req/1", "{}", QoS::AtLeastOnce, false, props.clone()).await.unwrap();
    let m = next(&mut s5).await;
    let got = m.props.expect("props forwarded");
    assert_eq!(got.user_properties, props.user_properties);
    assert_eq!(got.content_type, props.content_type);
    assert_eq!(got.response_topic, props.response_topic);
    assert_eq!(got.correlation_data, props.correlation_data);
    assert_eq!(got.payload_format_indicator, Some(1));
    // The 3.1.1 subscriber gets the same message without properties.
    let m3 = next(&mut s3).await;
    assert!(m3.props.is_none());
    assert_eq!(&m3.payload[..], b"{}");
    // 3.1.1 publisher -> MQTT 5 subscriber.
    let mut p3 = connect(&addr, "p3").await;
    p3.publish("req/2", "x", QoS::AtMostOnce, false).await.unwrap();
    assert_eq!(&*next(&mut s5).await.topic, "req/2");
}

#[tokio::test]
async fn message_expiry() {
    let (_b, addr) = plain().await;
    let mut p = connect5(&addr, "p").await;
    let exp = |s| Properties { message_expiry_interval: Some(s), ..Default::default() };
    p.publish_with("cfg/short", "1", QoS::AtLeastOnce, true, exp(1)).await.unwrap();
    p.publish_with("cfg/long", "2", QoS::AtLeastOnce, true, exp(100)).await.unwrap();
    sleep(Duration::from_millis(2100)).await;
    let mut s = connect5(&addr, "s").await;
    s.subscribe(&[("cfg/#", QoS::AtLeastOnce)]).await.unwrap();
    let m = next(&mut s).await;
    assert_eq!(&*m.topic, "cfg/long");
    // Remaining lifetime is sent, not the original.
    let left = m.props.unwrap().message_expiry_interval.unwrap();
    assert!((97..=98).contains(&left), "left = {left}");
    none(&mut s).await;
}

#[tokio::test]
async fn session_expiry_interval() {
    let (_b, addr) = plain().await;
    let o = || opts5p("dur", Properties { session_expiry_interval: Some(1), ..Default::default() });
    let o5 = || ConnectOptions { clean_session: false, ..o() };
    let mut c = Client::connect(&addr, o5()).await.unwrap();
    assert!(!c.session_present);
    c.subscribe(&[("q", QoS::AtLeastOnce)]).await.unwrap();
    c.disconnect().await.unwrap();
    let mut p = connect5(&addr, "p").await;
    p.publish("q", "while-away", QoS::AtLeastOnce, false).await.unwrap();
    sleep(Duration::from_millis(200)).await;
    let mut c = Client::connect(&addr, o5()).await.unwrap();
    assert!(c.session_present);
    assert_eq!(&next(&mut c).await.payload[..], b"while-away");
    c.disconnect().await.unwrap();
    sleep(Duration::from_millis(2500)).await;
    let c = Client::connect(&addr, o5()).await.unwrap();
    assert!(!c.session_present, "session should have expired");
    // Default for MQTT 5 is 0: session ends with the connection.
    let mut c = Client::connect(&addr, ConnectOptions { clean_session: false, ..opts5("zero") }).await.unwrap();
    c.subscribe(&[("z", QoS::AtLeastOnce)]).await.unwrap();
    c.disconnect().await.unwrap();
    sleep(Duration::from_millis(100)).await;
    let c = Client::connect(&addr, ConnectOptions { clean_session: false, ..opts5("zero") }).await.unwrap();
    assert!(!c.session_present);
}

#[tokio::test]
async fn disconnect_can_shorten_session_expiry() {
    let (_b, addr) = plain().await;
    let o = || ConnectOptions { clean_session: false, ..opts5p("d", Properties { session_expiry_interval: Some(3600), ..Default::default() }) };
    let c = Client::connect(&addr, o()).await.unwrap();
    c.disconnect_with(Disconnect { reason: 0, props: Some(Box::new(Properties { session_expiry_interval: Some(0), ..Default::default() })) }).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    assert!(!Client::connect(&addr, o()).await.unwrap().session_present);
}

#[tokio::test]
async fn inbound_topic_alias() {
    let (_b, addr) = plain().await;
    let mut s = connect(&addr, "s").await;
    s.subscribe(&[("very/long/topic/name", QoS::AtMostOnce)]).await.unwrap();
    let mut p = connect5(&addr, "p").await;
    let alias = |a| Some(std::sync::Arc::new(Properties { topic_alias: Some(a), ..Default::default() }));
    let mk = |t: &str, pl: &'static str| {
        Packet::Publish(Publish { dup: false, qos: QoS::AtMostOnce, retain: false, topic: Str::from(t), pkid: 0, payload: pl.into(), props: alias(3) })
    };
    p.send(&mk("very/long/topic/name", "first")).await.unwrap();
    p.send(&mk("", "second")).await.unwrap();
    let a = next(&mut s).await;
    let b = next(&mut s).await;
    assert_eq!((&*a.topic, &a.payload[..]), ("very/long/topic/name", &b"first"[..]));
    assert_eq!((&*b.topic, &b.payload[..]), ("very/long/topic/name", &b"second"[..]));
    // Alias above the advertised maximum: DISCONNECT 0x94.
    let bad =
        Packet::Publish(Publish { dup: false, qos: QoS::AtMostOnce, retain: false, topic: Str::from("x"), pkid: 0, payload: "x".into(), props: alias(65) });
    p.send(&bad).await.unwrap();
    match timeout(T, p.recv()).await.unwrap() {
        Ok(Packet::Disconnect(d)) => assert_eq!(d.reason, reason::TOPIC_ALIAS_INVALID),
        other => panic!("expected DISCONNECT, got {other:?}"),
    }
}

#[tokio::test]
async fn outbound_topic_alias() {
    let (_b, addr) = plain().await;
    let mut s = Client::connect(&addr, opts5p("s", Properties { topic_alias_maximum: Some(4), ..Default::default() })).await.unwrap();
    s.subscribe(&[("plant/line1/temp", QoS::AtMostOnce)]).await.unwrap();
    let mut p = connect(&addr, "p").await;
    p.publish("plant/line1/temp", "1", QoS::AtMostOnce, false).await.unwrap();
    p.publish("plant/line1/temp", "2", QoS::AtMostOnce, false).await.unwrap();
    let a = next(&mut s).await;
    let b = next(&mut s).await;
    let alias = a.props.as_ref().unwrap().topic_alias.unwrap();
    assert_eq!(&*a.topic, "plant/line1/temp");
    assert_eq!(&*b.topic, "", "second message should use the alias only");
    assert_eq!(b.props.as_ref().unwrap().topic_alias, Some(alias));
}

#[tokio::test]
async fn no_local_retain_as_published_retain_handling() {
    let (_b, addr) = plain().await;
    let mut c = connect5(&addr, "me").await;
    let f = |t: &str, o: SubOptions| SubscribeFilter { filter: Str::from(t), opts: o };
    c.subscribe_with(vec![f("chat/#", SubOptions { qos: QoS::AtMostOnce, no_local: true, ..Default::default() })], None).await.unwrap();
    c.publish("chat/1", "mine", QoS::AtMostOnce, false).await.unwrap();
    none(&mut c).await;
    let mut other = connect(&addr, "other").await;
    other.publish("chat/1", "theirs", QoS::AtMostOnce, false).await.unwrap();
    assert_eq!(&next(&mut c).await.payload[..], b"theirs");

    // Retain handling.
    other.publish("cfg/a", "v", QoS::AtMostOnce, true).await.unwrap();
    let mut r = connect5(&addr, "r").await;
    r.subscribe_with(vec![f("cfg/#", SubOptions { retain_handling: 2, ..Default::default() })], None).await.unwrap();
    none(&mut r).await; // 2 = never send retained
    let mut r1 = connect5(&addr, "r1").await;
    r1.subscribe_with(vec![f("cfg/#", SubOptions { retain_handling: 1, ..Default::default() })], None).await.unwrap();
    assert!(next(&mut r1).await.retain);
    r1.subscribe_with(vec![f("cfg/#", SubOptions { retain_handling: 1, ..Default::default() })], None).await.unwrap();
    none(&mut r1).await; // 1 = only for a new subscription

    // Retain As Published keeps the flag on live messages.
    let mut rap = connect5(&addr, "rap").await;
    rap.subscribe_with(vec![f("live/#", SubOptions { retain_as_published: true, ..Default::default() })], None).await.unwrap();
    let mut plain_sub = connect5(&addr, "plain").await;
    plain_sub.subscribe(&[("live/#", QoS::AtMostOnce)]).await.unwrap();
    other.publish("live/x", "1", QoS::AtMostOnce, true).await.unwrap();
    assert!(next(&mut rap).await.retain);
    assert!(!next(&mut plain_sub).await.retain);
}

#[tokio::test]
async fn subscription_identifiers() {
    let (_b, addr) = plain().await;
    let mut s = connect5(&addr, "s").await;
    let f = |t: &str| SubscribeFilter { filter: Str::from(t), opts: SubOptions::qos(QoS::AtLeastOnce) };
    s.subscribe_with(vec![f("a/#")], Some(42)).await.unwrap();
    s.subscribe_with(vec![f("a/+")], Some(7)).await.unwrap();
    let mut p = connect(&addr, "p").await;
    p.publish("a/b", "x", QoS::AtLeastOnce, false).await.unwrap();
    let m = next(&mut s).await;
    let mut ids = m.props.unwrap().subscription_identifiers.clone();
    ids.sort();
    assert_eq!(ids, vec![7, 42], "overlapping subscriptions deliver once, with both ids");
    none(&mut s).await;
}

#[tokio::test]
async fn reason_codes() {
    let (_b, addr) = plain().await;
    let mut c = connect5(&addr, "c").await;
    assert_eq!(c.publish("nobody/listens", "x", QoS::AtLeastOnce, false).await.unwrap(), reason::NO_MATCHING_SUBSCRIBERS);
    assert_eq!(c.unsubscribe(&["never/subscribed"]).await.unwrap(), vec![reason::NO_SUBSCRIPTION_EXISTED]);
    let codes = c.subscribe(&[("ok/+", QoS::AtLeastOnce), ("bad/#/x", QoS::AtLeastOnce)]).await.unwrap();
    assert_eq!(codes, vec![1, reason::TOPIC_FILTER_INVALID]);
    assert_eq!(c.publish("ok/1", "x", QoS::ExactlyOnce, false).await.unwrap(), reason::SUCCESS);
    assert_eq!(c.unsubscribe(&["ok/+"]).await.unwrap(), vec![reason::SUCCESS]);
}

#[tokio::test]
async fn acl_denial_is_reported() {
    let auth = AuthPlugin::new(AuthConfig {
        users: vec![User {
            username: "u".into(),
            password: Some("p".into()),
            password_hash: None,
            password_sha256: None,
            salt: String::new(),
            superuser: false,
        }],
        acl: vec![AclRule {
            id: None,
            permission: Permission::Allow,
            action: AclAction::All,
            topic: "mine/#".into(),
            username: None,
            clientid: None,
            listener: None,
        }],
        acl_default: Permission::Deny,
        ..Default::default()
    })
    .unwrap();
    let (_b, addr) = start(Broker::builder().config(Config { allow_anonymous: false, ..cfg() }).hook(auth)).await;
    let mut c = Client::connect(&addr, ConnectOptions { username: Some("u".into()), password: Some("p".into()), ..opts5("c") }).await.unwrap();
    assert_eq!(c.publish("theirs/x", "x", QoS::AtLeastOnce, false).await.unwrap(), reason::NOT_AUTHORIZED);
    assert_eq!(c.publish("theirs/x", "x", QoS::ExactlyOnce, false).await.unwrap(), reason::NOT_AUTHORIZED);
    assert_eq!(c.subscribe(&[("theirs/#", QoS::AtMostOnce)]).await.unwrap(), vec![reason::NOT_AUTHORIZED]);
    // Bad password -> 0x86 in CONNACK.
    let e = Client::connect(&addr, ConnectOptions { username: Some("u".into()), password: Some("x".into()), ..opts5("c2") }).await.err().unwrap();
    assert!(e.to_string().contains("0x86"), "{e}");
}

#[tokio::test]
async fn takeover_sends_disconnect_reason() {
    let (_b, addr) = plain().await;
    let mut old = connect5(&addr, "same").await;
    let _new = connect5(&addr, "same").await;
    match timeout(T, old.recv()).await.unwrap() {
        Ok(Packet::Disconnect(d)) => assert_eq!(d.reason, reason::SESSION_TAKEN_OVER),
        other => panic!("expected DISCONNECT 0x8E, got {other:?}"),
    }
}

#[tokio::test]
async fn will_delay_interval() {
    let (_b, addr) = plain().await;
    let mut w = connect(&addr, "watch").await;
    w.subscribe(&[("will/#", QoS::AtLeastOnce)]).await.unwrap();
    let o = |id: &str| ConnectOptions {
        clean_session: false,
        will: Some(LastWill {
            topic: format!("will/{id}").into(),
            payload: "gone".into(),
            qos: QoS::AtLeastOnce,
            retain: false,
            props: Properties { will_delay_interval: Some(2), ..Default::default() },
        }),
        ..opts5p(id, Properties { session_expiry_interval: Some(60), ..Default::default() })
    };
    // Reconnecting within the delay cancels the will.
    Client::connect(&addr, o("flappy")).await.unwrap().abort();
    sleep(Duration::from_millis(300)).await;
    let _back = Client::connect(&addr, o("flappy")).await.unwrap();
    // Not reconnecting: will arrives after ~2 s.
    let t0 = std::time::Instant::now();
    Client::connect(&addr, o("dead")).await.unwrap().abort();
    let m = next(&mut w).await;
    assert_eq!(&*m.topic, "will/dead");
    assert!(t0.elapsed() >= Duration::from_millis(1900), "will came too early: {:?}", t0.elapsed());
    none(&mut w).await;
    // DISCONNECT with reason 0x04 publishes the will immediately (delay 0 here).
    let wnow = ConnectOptions {
        will: Some(LastWill { topic: "will/now".into(), payload: "bye".into(), qos: QoS::AtMostOnce, retain: false, props: Properties::default() }),
        ..opts5("now")
    };
    Client::connect(&addr, wnow).await.unwrap().disconnect_with(Disconnect { reason: reason::DISCONNECT_WITH_WILL, props: None }).await.unwrap();
    assert_eq!(&*next(&mut w).await.topic, "will/now");
}

#[tokio::test]
async fn receive_maximum_limits_inflight() {
    let (_b, addr) = plain().await;
    let mut s = Client::connect(&addr, opts5p("slow", Properties { receive_maximum: Some(2), ..Default::default() })).await.unwrap();
    s.subscribe(&[("jobs", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect(&addr, "p").await;
    for i in 0..5 {
        p.publish("jobs", format!("{i}"), QoS::AtLeastOnce, false).await.unwrap();
    }
    // Read raw without acking: only 2 in flight.
    let mut got = Vec::new();
    while let Ok(Some(Packet::Publish(m))) = s.recv_timeout(Duration::from_millis(300)).await {
        got.push(m.pkid);
    }
    assert_eq!(got.len(), 2);
    s.send(&Packet::PubAck(Ack::new(got[0]))).await.unwrap();
    match s.recv_timeout(T).await.unwrap() {
        Some(Packet::Publish(m)) => assert_eq!(&m.payload[..], b"2"),
        other => panic!("expected third message, got {other:?}"),
    }
}

#[tokio::test]
async fn client_maximum_packet_size() {
    let (_b, addr) = plain().await;
    let mut s = Client::connect(&addr, opts5p("tiny", Properties { maximum_packet_size: Some(64), ..Default::default() })).await.unwrap();
    s.subscribe(&[("t", QoS::AtMostOnce)]).await.unwrap();
    let mut p = connect(&addr, "p").await;
    p.publish("t", vec![b'x'; 200], QoS::AtMostOnce, false).await.unwrap();
    p.publish("t", "small", QoS::AtMostOnce, false).await.unwrap();
    assert_eq!(&next(&mut s).await.payload[..], b"small");
}

#[tokio::test]
async fn request_response_pattern() {
    let (b, addr) = plain().await;
    // A service on the local client answers requests at their response topic.
    let mut svc = b.handle.local_client("svc");
    svc.subscribe("svc/echo", QoS::AtLeastOnce);
    let h = b.handle.clone();
    tokio::spawn(async move {
        while let Some(m) = svc.recv().await {
            let p = m.props.as_ref().unwrap();
            let reply = indimq::Message::new(&*p.response_topic.clone().unwrap(), m.payload.clone(), QoS::AtLeastOnce, false, "svc".into())
                .with_props(Properties { correlation_data: p.correlation_data.clone(), ..Default::default() });
            h.publish_raw(reply);
        }
    });
    let mut c = connect5(&addr, "caller").await;
    c.subscribe(&[("reply/caller", QoS::AtLeastOnce)]).await.unwrap();
    let props = Properties { response_topic: Some("reply/caller".into()), correlation_data: Some(b"req-1".to_vec().into()), ..Default::default() };
    c.publish_with("svc/echo", "ping", QoS::AtLeastOnce, false, props).await.unwrap();
    let r = next(&mut c).await;
    assert_eq!(&r.payload[..], b"ping");
    assert_eq!(r.props.unwrap().correlation_data.as_deref(), Some(&b"req-1"[..]));
}

#[tokio::test]
async fn spec_musts_for_props_and_shared_no_local() {
    let (_b, addr) = plain().await;
    // Payload Format Indicator = UTF-8 with invalid bytes -> 0x99.
    let mut c = connect5(&addr, "pfi").await;
    let pfi = Properties { payload_format_indicator: Some(1), ..Default::default() };
    assert_eq!(c.publish_with("t", vec![0xC3u8, 0x28], QoS::AtLeastOnce, false, pfi.clone()).await.unwrap(), reason::PAYLOAD_FORMAT_INVALID);
    assert_eq!(c.publish_with("t", "valid é", QoS::AtLeastOnce, false, pfi).await.unwrap(), reason::NO_MATCHING_SUBSCRIBERS);
    // Response Topic with a wildcard -> protocol error.
    let bad = Properties { response_topic: Some("reply/#".into()), ..Default::default() };
    let p = c.publish_packet("t", "x", QoS::AtMostOnce, false);
    let Packet::Publish(mut pp) = p else { unreachable!() };
    pp.props = Some(std::sync::Arc::new(bad));
    c.send(&Packet::Publish(pp)).await.unwrap();
    match timeout(T, c.recv()).await.unwrap() {
        Ok(Packet::Disconnect(d)) => assert_eq!(d.reason, reason::PROTOCOL_ERROR),
        other => panic!("expected DISCONNECT, got {other:?}"),
    }
    // No Local on a shared subscription -> protocol error.
    let mut s = connect5(&addr, "shared").await;
    s.send(&Packet::Subscribe(indimq_codec::Subscribe {
        pkid: 1,
        filters: vec![SubscribeFilter { filter: Str::from("$share/g/t"), opts: SubOptions { no_local: true, ..Default::default() } }],
        props: None,
    }))
    .await
    .unwrap();
    match timeout(T, s.recv()).await.unwrap() {
        Ok(Packet::Disconnect(d)) => assert_eq!(d.reason, reason::PROTOCOL_ERROR),
        other => panic!("expected DISCONNECT, got {other:?}"),
    }
}
