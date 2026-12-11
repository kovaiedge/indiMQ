//! End-to-end tests over real TCP sockets.

use std::{net::SocketAddr, time::Duration};

use indimq::{Broker, Config, ListenerConfig, QoS};
use indimq_auth::{AclAction, AclRule, AuthConfig, AuthPlugin, Permission, User};
use indimq_codec::{Connect, LastWill, Packet, Properties, Str};
use indimq_connectors::client::{Client, ConnectOptions};
use indimq_rules::{ActionConfig, RuleConfig, RuleEngine};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

const T: Duration = Duration::from_secs(5);

fn cfg() -> Config {
    Config { listeners: vec![ListenerConfig::tcp("tcp", "127.0.0.1:0".parse().unwrap())], sys_interval: None, ..Default::default() }
}

async fn start(b: indimq::BrokerBuilder) -> (indimq::Running, String) {
    let r = b.build().start().await.unwrap();
    let a = r.local_addrs[0].to_string();
    (r, a)
}

async fn plain() -> (indimq::Running, String) {
    start(Broker::builder().config(cfg())).await
}

fn opts(id: &str) -> ConnectOptions {
    ConnectOptions { client_id: id.into(), clean_session: true, keep_alive: 30, ..Default::default() }
}

async fn connect(addr: &str, id: &str) -> Client {
    Client::connect(addr, opts(id)).await.unwrap()
}

async fn next(c: &mut Client) -> indimq_codec::Publish {
    timeout(T, c.next_publish()).await.expect("timed out waiting for publish").unwrap()
}

async fn none(c: &mut Client) {
    assert!(timeout(Duration::from_millis(300), c.next_publish()).await.is_err(), "unexpected publish");
}

#[tokio::test]
async fn pubsub_all_qos() {
    let (_b, addr) = plain().await;
    let mut sub = connect(&addr, "sub").await;
    let codes = sub.subscribe(&[("a/+/c", QoS::ExactlyOnce)]).await.unwrap();
    assert_eq!(codes, vec![2]);
    let mut p = connect(&addr, "pub").await;
    for q in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        p.publish("a/b/c", format!("q{}", q as u8), q, false).await.unwrap();
        let m = next(&mut sub).await;
        assert_eq!(&*m.topic, "a/b/c");
        assert_eq!(m.qos, q);
        assert_eq!(&m.payload[..], format!("q{}", q as u8).as_bytes());
    }
    // QoS downgrade to granted level.
    let mut low = connect(&addr, "low").await;
    low.subscribe(&[("a/#", QoS::AtMostOnce)]).await.unwrap();
    p.publish("a/x", "hi", QoS::ExactlyOnce, false).await.unwrap();
    assert_eq!(next(&mut low).await.qos, QoS::AtMostOnce);
    // Overlapping subscriptions deliver once.
    let mut ov = connect(&addr, "ov").await;
    ov.subscribe(&[("o/#", QoS::AtMostOnce), ("o/+", QoS::AtLeastOnce)]).await.unwrap();
    p.publish("o/1", "x", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(next(&mut ov).await.qos, QoS::AtLeastOnce);
    none(&mut ov).await;
}

#[tokio::test]
async fn retained_messages() {
    let (_b, addr) = plain().await;
    let mut p = connect(&addr, "p").await;
    p.publish("cfg/a", "1", QoS::AtLeastOnce, true).await.unwrap();
    p.publish("cfg/b", "2", QoS::AtMostOnce, true).await.unwrap();
    let mut s = connect(&addr, "s").await;
    s.subscribe(&[("cfg/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut got = [next(&mut s).await, next(&mut s).await];
    got.sort_by(|a, b| a.topic.cmp(&b.topic));
    assert!(got.iter().all(|m| m.retain));
    assert_eq!(&got[0].payload[..], b"1");
    assert_eq!(got[0].qos, QoS::AtLeastOnce);
    // Exact-topic subscription gets the retained message too.
    let mut ex = connect(&addr, "exact").await;
    ex.subscribe(&[("cfg/b", QoS::AtMostOnce)]).await.unwrap();
    assert_eq!(&next(&mut ex).await.payload[..], b"2");
    // Live messages are not flagged retained.
    p.publish("cfg/a", "3", QoS::AtMostOnce, true).await.unwrap();
    assert!(!next(&mut s).await.retain);
    // Empty retained payload clears.
    p.publish("cfg/a", "", QoS::AtMostOnce, true).await.unwrap();
    let _ = next(&mut s).await;
    let mut s2 = connect(&addr, "s2").await;
    s2.subscribe(&[("cfg/a", QoS::AtMostOnce)]).await.unwrap();
    none(&mut s2).await;
}

#[tokio::test]
async fn last_will() {
    let (_b, addr) = plain().await;
    let mut s = connect(&addr, "watch").await;
    s.subscribe(&[("status/#", QoS::AtLeastOnce)]).await.unwrap();
    let will = |id: &str| ConnectOptions {
        will: Some(LastWill {
            topic: format!("status/{id}").into(),
            payload: "offline".into(),
            qos: QoS::AtLeastOnce,
            retain: false,
            props: Properties::default(),
        }),
        ..opts(id)
    };
    // Graceful disconnect: no will.
    Client::connect(&addr, will("good")).await.unwrap().disconnect().await.unwrap();
    none(&mut s).await;
    // Dropped socket: will fires.
    Client::connect(&addr, will("bad")).await.unwrap().abort();
    let m = next(&mut s).await;
    assert_eq!(&*m.topic, "status/bad");
    assert_eq!(&m.payload[..], b"offline");
}

#[tokio::test]
async fn keepalive_timeout_fires_will() {
    let (_b, addr) = plain().await;
    let mut s = connect(&addr, "watch").await;
    s.subscribe(&[("ka", QoS::AtMostOnce)]).await.unwrap();
    let o = ConnectOptions {
        keep_alive: 1,
        will: Some(LastWill { topic: "ka".into(), payload: "gone".into(), qos: QoS::AtMostOnce, retain: false, props: Properties::default() }),
        ..opts("sleepy")
    };
    let _c = Client::connect(&addr, o).await.unwrap(); // never pings
    let m = next(&mut s).await;
    assert_eq!(&m.payload[..], b"gone");
}

#[tokio::test]
async fn persistent_session_queues_offline() {
    let (_b, addr) = plain().await;
    let po = || ConnectOptions { clean_session: false, ..opts("durable") };
    let mut c = Client::connect(&addr, po()).await.unwrap();
    assert!(!c.session_present);
    c.subscribe(&[("jobs/#", QoS::AtLeastOnce)]).await.unwrap();
    c.disconnect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut p = connect(&addr, "p").await;
    p.publish("jobs/1", "q1", QoS::AtLeastOnce, false).await.unwrap();
    p.publish("jobs/2", "q0", QoS::AtMostOnce, false).await.unwrap(); // not stored offline
    p.publish("jobs/3", "q2", QoS::ExactlyOnce, false).await.unwrap();

    let mut c = Client::connect(&addr, po()).await.unwrap();
    assert!(c.session_present);
    assert_eq!(&next(&mut c).await.payload[..], b"q1");
    assert_eq!(&next(&mut c).await.payload[..], b"q2");
    none(&mut c).await;
    // Subscription survived.
    p.publish("jobs/4", "live", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&next(&mut c).await.payload[..], b"live");
}

#[tokio::test]
async fn unacked_qos1_is_redelivered_with_dup() {
    let (_b, addr) = plain().await;
    let po = || ConnectOptions { clean_session: false, ..opts("flaky") };
    let mut c = Client::connect(&addr, po()).await.unwrap();
    c.subscribe(&[("t", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect(&addr, "p").await;
    p.publish("t", "important", QoS::AtLeastOnce, false).await.unwrap();
    // Receive raw (no PUBACK), then drop the connection.
    let Packet::Publish(first) = timeout(T, c.recv()).await.unwrap().unwrap() else { panic!() };
    assert!(!first.dup);
    c.abort();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut c = Client::connect(&addr, po()).await.unwrap();
    let Packet::Publish(again) = timeout(T, c.recv()).await.unwrap().unwrap() else { panic!() };
    assert!(again.dup);
    assert_eq!(again.pkid, first.pkid);
    assert_eq!(&again.payload[..], b"important");
}

#[tokio::test]
async fn client_takeover() {
    let (_b, addr) = plain().await;
    let mut old = connect(&addr, "same").await;
    let _new = connect(&addr, "same").await;
    // Old connection gets closed by the broker.
    let r = timeout(T, old.recv()).await.unwrap();
    assert!(r.is_err());
}

#[tokio::test]
async fn shared_subscriptions_balance() {
    let (_b, addr) = plain().await;
    let mut w1 = connect(&addr, "w1").await;
    let mut w2 = connect(&addr, "w2").await;
    w1.subscribe(&[("$share/workers/jobs/#", QoS::AtLeastOnce)]).await.unwrap();
    w2.subscribe(&[("$share/workers/jobs/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect(&addr, "p").await;
    for i in 0..10 {
        p.publish(&format!("jobs/{i}"), "x", QoS::AtLeastOnce, false).await.unwrap();
    }
    let mut n1 = 0;
    let mut n2 = 0;
    while let Ok(Ok(_)) = timeout(Duration::from_millis(200), w1.next_publish()).await {
        n1 += 1;
    }
    while let Ok(Ok(_)) = timeout(Duration::from_millis(200), w2.next_publish()).await {
        n2 += 1;
    }
    assert_eq!(n1 + n2, 10);
    assert_eq!(n1, 5);
}

#[tokio::test]
async fn sys_topics_excluded_from_hash() {
    let (b, addr) = plain().await;
    let mut all = connect(&addr, "all").await;
    all.subscribe(&[("#", QoS::AtMostOnce)]).await.unwrap();
    b.handle.publish("$SYS/x", "1", QoS::AtMostOnce, false);
    none(&mut all).await;
}

fn auth_broker() -> indimq::BrokerBuilder {
    let auth = AuthPlugin::new(AuthConfig {
        users: vec![User {
            username: "dev".into(),
            password: Some("pw".into()),
            password_hash: None,
            password_sha256: None,
            salt: String::new(),
            superuser: false,
        }],
        acl: vec![AclRule {
            id: None,
            listener: None,
            permission: Permission::Allow,
            action: AclAction::All,
            topic: "devices/%c/#".into(),
            username: None,
            clientid: None,
        }],
        acl_default: Permission::Deny,
        ..Default::default()
    })
    .unwrap();
    Broker::builder().config(Config { allow_anonymous: false, ..cfg() }).hook(auth)
}

#[tokio::test]
async fn auth_and_acl() {
    let (_b, addr) = start(auth_broker()).await;
    // Anonymous refused.
    assert!(Client::connect(&addr, opts("anon")).await.is_err());
    // Wrong password refused.
    let bad = ConnectOptions { username: Some("dev".into()), password: Some("x".into()), ..opts("gw1") };
    assert!(Client::connect(&addr, bad).await.is_err());
    let good = |id: &str| ConnectOptions { username: Some("dev".into()), password: Some("pw".into()), ..opts(id) };
    let mut c = Client::connect(&addr, good("gw1")).await.unwrap();
    let codes = c.subscribe(&[("devices/gw1/#", QoS::AtLeastOnce), ("devices/#", QoS::AtMostOnce)]).await.unwrap();
    assert_eq!(codes, vec![1, 0x80]);
    let mut other = Client::connect(&addr, good("gw2")).await.unwrap();
    // gw2 may not publish into gw1's tree; ack is sent but message dropped.
    other.publish("devices/gw1/cmd", "evil", QoS::AtLeastOnce, false).await.unwrap();
    none(&mut c).await;
    c.publish("devices/gw1/self", "ok", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&next(&mut c).await.payload[..], b"ok");
}

#[tokio::test]
async fn local_client_in_process() {
    let (b, addr) = plain().await;
    let mut local = b.handle.local_client("app");
    assert!(local.subscribe("sensors/+", QoS::AtLeastOnce));
    let mut p = connect(&addr, "dev").await;
    p.publish("sensors/t1", "21.5", QoS::AtLeastOnce, false).await.unwrap();
    let m = timeout(T, local.recv()).await.unwrap().unwrap();
    assert_eq!(&*m.from, "dev");
    assert_eq!(&m.payload[..], b"21.5");
    // And the other way round.
    let mut s = connect(&addr, "s").await;
    s.subscribe(&[("cmd/#", QoS::AtMostOnce)]).await.unwrap();
    assert!(local.publish("cmd/x", "go", QoS::AtMostOnce, false));
    assert_eq!(&next(&mut s).await.payload[..], b"go");
}

fn rule(name: &str, sql: &str, actions: Vec<ActionConfig>) -> RuleConfig {
    RuleConfig { name: name.into(), sql: sql.into(), enabled: true, actions }
}

#[tokio::test]
async fn rule_engine_republish_and_events() {
    let dir = std::env::temp_dir().join(format!("indimq-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("events.jsonl");
    let _ = std::fs::remove_file(&file);
    let connectors = indimq_connectors::start_all(vec![toml_conn(&format!("name = \"audit\"\ntype = \"file\"\npath = \"{}\"", file.display()))]).unwrap();
    let rules = vec![
        rule(
            "hot",
            r#"SELECT clientid, payload.temp AS t, upper(split(topic, '/')[1]) AS site FROM "plant/+/temp" WHERE payload.temp > 30"#,
            vec![ActionConfig::Republish { topic: "alerts/${site}/${clientid}".into(), qos: 1, retain: false }],
        ),
        rule("fwd-raw", r#"SELECT * FROM "raw/#""#, vec![ActionConfig::Republish { topic: "copy/${topic}".into(), qos: 0, retain: false }]),
        rule(
            "audit",
            r#"SELECT clientid, payload.event AS ev FROM "$events/client_connected""#,
            vec![ActionConfig::Connector { name: "audit".into(), topic: None }],
        ),
    ];
    let engine = RuleEngine::new(rules, &connectors, 1024).unwrap();
    let (_b, addr) = start(Broker::builder().config(cfg()).hook(engine)).await;

    let mut s = connect(&addr, "dash").await;
    s.subscribe(&[("alerts/#", QoS::AtLeastOnce), ("copy/#", QoS::AtMostOnce)]).await.unwrap();
    let mut p = connect(&addr, "sensor-9").await;
    p.publish("plant/cbe/temp", r#"{"temp": 25}"#, QoS::AtMostOnce, false).await.unwrap();
    p.publish("plant/cbe/temp", r#"{"temp": 35.5}"#, QoS::AtMostOnce, false).await.unwrap();
    let m = next(&mut s).await;
    assert_eq!(&*m.topic, "alerts/CBE/sensor-9");
    assert_eq!(m.qos, QoS::AtLeastOnce);
    let v: serde_json::Value = serde_json::from_slice(&m.payload).unwrap();
    assert_eq!(v, serde_json::json!({"clientid": "sensor-9", "t": 35.5, "site": "CBE"}));
    none(&mut s).await;

    // SELECT * is binary-safe.
    p.publish("raw/bin", &[0u8, 159, 146, 150][..], QoS::AtMostOnce, false).await.unwrap();
    let m = next(&mut s).await;
    assert_eq!(&*m.topic, "copy/raw/bin");
    assert_eq!(&m.payload[..], &[0u8, 159, 146, 150]);

    // $events rule wrote connect events to the file connector.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let text = std::fs::read_to_string(&file).unwrap();
    let lines: Vec<serde_json::Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert!(lines.contains(&serde_json::json!({"clientid": "sensor-9", "ev": "client_connected"})));
    assert!(lines.contains(&serde_json::json!({"clientid": "dash", "ev": "client_connected"})));
}

fn toml_conn(s: &str) -> indimq_connectors::ConnectorConfig {
    toml::from_str(s).unwrap()
}

#[tokio::test]
async fn mqtt_bridge_store_and_forward() {
    // Upstream is down while the edge publishes; the bridge buffers.
    let up_addr: SocketAddr = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let conn = toml_conn(&format!("name = \"cloud\"\ntype = \"mqtt\"\naddress = \"{up_addr}\"\nclient_id = \"edge-2\"\nqos = 1"));
    let connectors = indimq_connectors::start_all(vec![conn]).unwrap();
    let engine =
        RuleEngine::new(vec![rule("up", r#"SELECT * FROM "t/#""#, vec![ActionConfig::Connector { name: "cloud".into(), topic: None }])], &connectors, 1024)
            .unwrap();
    let (_edge, edge_addr) = start(Broker::builder().config(cfg()).hook(engine)).await;
    let mut p = connect(&edge_addr, "plc").await;
    for i in 0..200 {
        p.publish(&format!("t/{i}"), format!("{i}"), QoS::AtLeastOnce, false).await.unwrap();
    }
    // Upstream with a pre-registered persistent subscriber via local client.
    let up = Broker::builder().config(Config { listeners: vec![ListenerConfig::tcp("tcp", up_addr)], ..cfg() }).build();
    let h = up.handle();
    let mut cloud = h.local_client("cloud-app");
    cloud.subscribe("t/#", QoS::AtLeastOnce);
    let _up = up.start().await.unwrap();
    let mut got = Vec::new();
    while got.len() < 200 {
        let m = timeout(Duration::from_secs(10), cloud.recv()).await.expect("backlog not replayed").unwrap();
        got.push(String::from_utf8(m.payload.to_vec()).unwrap().parse::<u32>().unwrap());
    }
    assert_eq!(got, (0..200).collect::<Vec<_>>());
}

#[tokio::test]
async fn webhook_connector_posts() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/ingest", l.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(String, String)>(16);
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut buf = Vec::new();
        loop {
            let mut chunk = [0u8; 4096];
            let n = s.read(&mut chunk).await.unwrap();
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
            while let Some(he) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buf[..he]).to_string();
                let len: usize = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap())).unwrap();
                if buf.len() < he + 4 + len {
                    break;
                }
                let body = String::from_utf8_lossy(&buf[he + 4..he + 4 + len]).to_string();
                buf.drain(..he + 4 + len);
                let first = head.lines().next().unwrap().to_string();
                tx.send((first, body)).await.unwrap();
                s.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n").await.unwrap();
            }
        }
    });
    let connectors = indimq_connectors::start_all(vec![toml_conn(&format!("name = \"hook\"\ntype = \"webhook\"\nurl = \"{url}\""))]).unwrap();
    let hook = connectors["hook"].clone();
    let engine = RuleEngine::new(
        vec![rule("w", r#"SELECT payload.v AS v FROM "w/+""#, vec![ActionConfig::Connector { name: "hook".into(), topic: None }])],
        &connectors,
        64,
    )
    .unwrap();
    let (_b, addr) = start(Broker::builder().config(cfg()).hook(engine)).await;
    let mut p = connect(&addr, "p").await;
    for i in 0..3 {
        p.publish("w/1", format!(r#"{{"v": {i}}}"#), QoS::AtMostOnce, false).await.unwrap();
    }
    for i in 0..3 {
        let (line, body) = timeout(T, rx.recv()).await.unwrap().unwrap();
        assert_eq!(line, "POST /ingest HTTP/1.1");
        assert_eq!(body, format!(r#"{{"v":{i}}}"#));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(hook.stats.sent.load(std::sync::atomic::Ordering::Relaxed), 3);
}

#[tokio::test]
async fn protocol_violation_disconnects() {
    let (_b, addr) = plain().await;
    let mut c = connect(&addr, "bad").await;
    // Second CONNECT is a protocol violation.
    c.send(&Packet::Connect(Box::new(Connect {
        protocol_level: 4,
        clean_session: true,
        keep_alive: 0,
        client_id: Str::from("bad"),
        will: None,
        username: None,
        password: None,
        props: Properties::default(),
    })))
    .await
    .unwrap();
    assert!(timeout(T, c.recv()).await.unwrap().is_err());
}
