//! Regression tests for the security review findings.

mod common;

use std::time::Duration;

use common::*;
use indimq::{Broker, Config, ListenerConfig};
use indimq_auth::{AuthConfig, AuthPlugin, User};
use indimq_codec::{reason, Packet, Publish, QoS, Str};
use indimq_connectors::client::{Client, ConnectOptions};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};

#[tokio::test(flavor = "multi_thread")]
async fn deep_topics_cannot_crash_the_broker() {
    // Before the fix: one anonymous SUBSCRIBE to a 30k-level filter followed
    // by a disconnect overflowed the stack and aborted the whole broker.
    let (b, addr) = plain().await;
    let deep = vec!["a"; 30_000].join("/");
    let mut c = connect(&addr, "deep").await;
    assert_eq!(c.subscribe(&[(&deep, QoS::AtMostOnce)]).await.unwrap(), vec![0x80]);
    let mut c5 = connect5(&addr, "deep5").await;
    assert_eq!(c5.subscribe(&[(&deep, QoS::AtMostOnce)]).await.unwrap(), vec![reason::TOPIC_FILTER_INVALID]);
    assert_eq!(c5.publish(&deep, "x", QoS::AtLeastOnce, false).await.unwrap(), reason::TOPIC_NAME_INVALID);
    drop(c);
    drop(c5);
    sleep(Duration::from_millis(200)).await;
    // Still serving.
    let mut ok = connect(&addr, "after").await;
    ok.subscribe(&[("a/b", QoS::AtMostOnce)]).await.unwrap();
    assert_eq!(b.handle.stats().subscriptions, 1);
}

#[tokio::test]
async fn reserved_dollar_topics_cannot_be_spoofed() {
    let (_b, addr) = plain().await;
    let mut watch = connect(&addr, "w").await;
    watch.subscribe(&[("$SYS/#", QoS::AtMostOnce), ("$sparkplug/#", QoS::AtMostOnce)]).await.unwrap();
    let mut evil = connect5(&addr, "evil").await;
    assert_eq!(evil.publish("$SYS/broker/version", "0.0.0-pwned", QoS::AtLeastOnce, true).await.unwrap(), reason::NOT_AUTHORIZED);
    assert_eq!(evil.publish("$sparkplug/state/g/n", "{\"online\":true}", QoS::AtLeastOnce, true).await.unwrap(), reason::NOT_AUTHORIZED);
    none(&mut watch).await;
    // A will on a reserved topic is refused at CONNECT.
    let o = ConnectOptions {
        will: Some(indimq_codec::LastWill { topic: "$SYS/x".into(), payload: "x".into(), qos: QoS::AtMostOnce, retain: true, props: Default::default() }),
        ..opts("w2")
    };
    assert!(Client::connect(&addr, o).await.is_err());
}

#[tokio::test]
async fn control_characters_rejected() {
    let (_b, addr) = plain().await;
    let mut c = connect5(&addr, "c").await;
    assert_eq!(c.subscribe(&[("a/\r\nb", QoS::AtMostOnce)]).await.unwrap(), vec![reason::TOPIC_FILTER_INVALID]);
    // PUBLISH with CR/LF in the topic is a malformed packet: disconnect.
    c.send(&Packet::Publish(Publish {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: Str::from("a\r\nb"),
        pkid: 0,
        payload: "x".into(),
        props: None,
    }))
    .await
    .unwrap();
    match timeout(T, c.recv()).await.unwrap() {
        Ok(Packet::Disconnect(d)) => assert!(d.reason >= 0x80),
        Err(_) => {}
        p => panic!("expected disconnect, got {p:?}"),
    }
    assert!(Client::connect(&addr, opts("bad\nid")).await.is_err());
}

#[tokio::test]
async fn persistent_session_is_not_inherited_by_another_user() {
    let users = vec![
        User { username: "alice".into(), password: Some("a".into()), password_hash: None, password_sha256: None, salt: String::new(), superuser: false },
        User { username: "mallory".into(), password: Some("m".into()), password_hash: None, password_sha256: None, salt: String::new(), superuser: false },
    ];
    let auth = AuthPlugin::new(AuthConfig { users, ..Default::default() }).unwrap();
    let (_b, addr) = start(Broker::builder().config(Config { allow_anonymous: false, ..cfg() }).hook(auth)).await;
    let login = |u: &str, p: &str| ConnectOptions { username: Some(u.into()), password: Some(p.into()), clean_session: false, ..opts("shared-id") };
    let mut a = Client::connect(&addr, login("alice", "a")).await.unwrap();
    a.subscribe(&[("private/alice", QoS::AtLeastOnce)]).await.unwrap();
    a.disconnect().await.unwrap();
    let mut p = Client::connect(&addr, ConnectOptions { username: Some("alice".into()), password: Some("a".into()), ..opts("pub") }).await.unwrap();
    p.publish("private/alice", "secret", QoS::AtLeastOnce, false).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    // Same client id, different user: fresh session, nothing leaks.
    let mut m = Client::connect(&addr, login("mallory", "m")).await.unwrap();
    assert!(!m.session_present);
    none(&mut m).await;
}

#[tokio::test]
async fn resource_limits() {
    let c = Config { max_subscriptions_per_client: 3, max_retained: 2, max_sessions: 4, ..cfg() };
    let (b, addr) = start(Broker::builder().config(c)).await;
    let mut s = connect5(&addr, "s").await;
    let codes = s.subscribe(&[("a", QoS::AtMostOnce), ("b", QoS::AtMostOnce), ("c", QoS::AtMostOnce), ("d", QoS::AtMostOnce)]).await.unwrap();
    assert_eq!(codes, vec![0, 0, 0, reason::QUOTA_EXCEEDED]);
    // Re-subscribing to an existing filter is still fine.
    assert_eq!(s.subscribe(&[("a", QoS::AtLeastOnce)]).await.unwrap(), vec![1]);
    for t in ["r/1", "r/2", "r/3"] {
        s.publish(t, "v", QoS::AtLeastOnce, true).await.unwrap();
    }
    assert_eq!(b.handle.stats().retained, 2);
    // Sessions: s + 3 more = 4; the 5th is refused with Quota exceeded.
    let _k: Vec<Client> =
        futures_util::future::join_all((0..3).map(|i| Client::connect(&addr, opts(&format!("k{i}"))))).await.into_iter().map(|r| r.unwrap()).collect();
    let e = Client::connect(&addr, opts5("one-too-many")).await.err().unwrap();
    assert!(e.to_string().contains("0x97"), "{e}");
}

#[tokio::test]
async fn half_open_sockets_count_against_max_connections() {
    let (_b, addr) = start(Broker::builder().config(Config { max_connections: 2, ..cfg() })).await;
    // Two sockets that never send CONNECT (slowloris).
    let _h1 = TcpStream::connect(&addr).await.unwrap();
    let _h2 = TcpStream::connect(&addr).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    let r = timeout(Duration::from_secs(2), Client::connect(&addr, opts("late"))).await;
    assert!(!matches!(r, Ok(Ok(_))), "third socket must be refused");
}

#[tokio::test]
async fn cluster_handshake_rejects_oversized_frames() {
    let link = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let cc = indimq::ClusterConfig { node_name: "n".into(), bind: link, secret: "0123456789abcdef".into(), ..Default::default() };
    let _b = start(Broker::builder().config(Config { cluster: Some(cc), ..cfg() })).await;
    let mut s = TcpStream::connect(link).await.unwrap();
    let mut nonce = [0u8; 38];
    s.read_exact(&mut nonce).await.unwrap();
    // Claim a 60 MB HELLO before authenticating.
    s.write_all(&(60u32 << 20).to_be_bytes()).await.unwrap();
    s.write_all(&[2]).await.unwrap();
    let mut buf = [0u8; 16];
    let r = timeout(Duration::from_secs(2), s.read(&mut buf)).await.unwrap();
    assert!(matches!(r, Ok(0) | Err(_)), "link must be closed");
}

#[tokio::test]
async fn webhook_topic_cannot_inject_headers() {
    use indimq_rules::{ActionConfig, RuleConfig, RuleEngine};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/in", l.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(4);
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut buf = vec![0u8; 8192];
        let n = s.read(&mut buf).await.unwrap();
        tx.send(String::from_utf8_lossy(&buf[..n]).to_string()).await.unwrap();
        s.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n").await.unwrap();
    });
    let conn: indimq_connectors::ConnectorConfig = toml::from_str(&format!("name = \"h\"\ntype = \"webhook\"\nurl = \"{url}\"")).unwrap();
    let connectors = indimq_connectors::start_all(vec![conn]).unwrap();
    // Connector topic built from payload data (attacker-controlled).
    let rule = RuleConfig {
        name: "r".into(),
        sql: r#"SELECT * FROM "in/#""#.into(),
        enabled: true,
        actions: vec![ActionConfig::Connector { name: "h".into(), topic: Some("x/${payload.name}".into()) }],
    };
    let (_b, addr) = start(Broker::builder().config(cfg()).hook(RuleEngine::new(vec![rule], &connectors, 8).unwrap())).await;
    let mut p = connect(&addr, "p").await;
    p.publish("in/1", r#"{"name":"a\r\nX-Injected: yes"}"#, QoS::AtMostOnce, false).await.unwrap();
    let req = timeout(T, rx.recv()).await.unwrap().unwrap();
    assert!(!req.contains("\r\nX-Injected"), "header injection: {req}");
    assert!(req.contains("X-MQTT-Topic: x/a__X-Injected: yes\r\n"));
}

#[tokio::test]
async fn default_listener_is_loopback_only() {
    // Secure by default: no configuration = local clients only.
    let c = Config::default();
    let l: &ListenerConfig = &c.listeners[0];
    assert!(l.bind.ip().is_loopback());
}
