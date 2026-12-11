//! The `indimq-client` crate against a real broker: QoS flows, request /
//! response, reconnect with offline queue, disk store, every transport,
//! Sparkplug B edge nodes and the MQTT-SN client.

mod common;

use std::{collections::HashMap, net::SocketAddr, path::PathBuf, time::Duration};

use common::*;
use indimq::{Broker, Config, ListenerConfig};
use indimq_client::{
    codec::sparkplug::MetricValue,
    mqttsn::{publish_qos_neg1, SnClient, SnOptions, TopicRef},
    sparkplug::{metric, EdgeNode, Payload},
    Client, Error, Event, QoS, Reconnect, SubOptions, TlsOptions,
};
use indimq_mqttsn::{MqttSnConfig, MqttSnGateway};
use prost::Message as _;
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use tokio::time::timeout;

fn url(addr: &str) -> String {
    format!("mqtt://{addr}")
}

async fn recv(s: &mut indimq_client::Subscription) -> indimq_client::Message {
    timeout(T, s.recv()).await.expect("timed out waiting for a message").expect("subscription closed")
}

async fn wait_event(ev: &mut tokio::sync::broadcast::Receiver<Event>, want: fn(&Event) -> bool) -> Event {
    timeout(Duration::from_secs(10), async {
        loop {
            let e = ev.recv().await.unwrap();
            if want(&e) {
                return e;
            }
        }
    })
    .await
    .expect("timed out waiting for event")
}

fn fast() -> Reconnect {
    Reconnect { jitter: false, ..Reconnect::backoff(Duration::from_millis(50), Duration::from_millis(200)) }
}

#[tokio::test]
async fn publish_subscribe_all_qos_both_versions() {
    let (_r, addr) = plain().await;
    for v5 in [true, false] {
        let b = |id: &str| {
            let b = Client::builder(&url(&addr)).client_id(format!("{id}-{v5}"));
            if v5 {
                b
            } else {
                b.mqtt311()
            }
        };
        let sub = b("sub").connect().await.unwrap();
        let publ = b("pub").connect().await.unwrap();
        assert!(sub.is_connected());
        let mut s = sub.subscribe(&format!("t{v5}/+"), QoS::ExactlyOnce).await.unwrap();
        assert_eq!(s.granted(), &[2]);
        for (i, q) in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce].into_iter().enumerate() {
            publ.publish(format!("t{v5}/{i}"), format!("m{i}")).qos(q).user_property("k", "v").content_type("text/plain").send().await.unwrap();
            let m = recv(&mut s).await;
            assert_eq!((m.topic(), m.payload_str(), m.qos()), (format!("t{v5}/{i}").as_str(), Some(format!("m{i}").as_str()), q));
            if v5 {
                assert_eq!((m.user_property("k"), m.content_type()), (Some("v"), Some("text/plain")));
            } else {
                assert!(m.properties().is_none());
            }
        }
        // Retained message for a later subscriber; dropping a subscription unsubscribes.
        publ.publish(format!("r{v5}"), "kept").retain(true).qos(QoS::AtLeastOnce).send().await.unwrap();
        let mut r = sub.subscribe(&format!("r{v5}"), QoS::AtLeastOnce).await.unwrap();
        let m = recv(&mut r).await;
        assert!(m.retain());
        drop(s);
        tokio::time::sleep(Duration::from_millis(100)).await;
        publ.publish(format!("t{v5}/x"), "late").send().await.unwrap();
        assert!(timeout(Duration::from_millis(300), r.recv()).await.is_err(), "no message for a dropped subscription");
        sub.disconnect().await.unwrap();
        assert!(matches!(sub.publish("a", "b").send().await, Err(Error::Closed)));
    }
}

#[tokio::test]
async fn invalid_topics_and_options() {
    let (_r, addr) = plain().await;
    let c = Client::connect(&url(&addr), "bad").await.unwrap();
    assert!(matches!(c.publish("a/+", "x").send().await, Err(Error::InvalidTopic(_))));
    assert!(matches!(c.subscribe("a/#/b", QoS::AtMostOnce).await, Err(Error::InvalidTopic(_))));
    assert!(matches!(Client::builder("gopher://x").connect().await, Err(Error::InvalidUrl(_))));
    // No-local: our own publishes are not echoed back.
    let mut s = c.subscribe_with(&[("echo", SubOptions { no_local: true, ..SubOptions::qos(QoS::AtLeastOnce) })]).await.unwrap();
    c.publish("echo", "me").qos(QoS::AtLeastOnce).send().await.unwrap();
    assert!(timeout(Duration::from_millis(300), s.recv()).await.is_err());
    // Server-assigned client id.
    let anon = Client::builder(&url(&addr)).connect().await.unwrap();
    assert!(!anon.client_id().is_empty());
    assert_eq!(anon.server_info().assigned_client_id.as_deref(), Some(anon.client_id().as_str()));
    // Refused connection.
    let (_r2, addr2) = start(Broker::builder().config(Config { allow_anonymous: false, ..cfg() })).await;
    let r = Client::connect(&url(&addr2), "x").await;
    assert!(matches!(r, Err(Error::ConnectRejected(0x87))), "{r:?}");
}

#[tokio::test]
async fn request_response() {
    let (_r, addr) = plain().await;
    let server = Client::connect(&url(&addr), "svc").await.unwrap();
    let mut calls = server.subscribe("svc/echo", QoS::AtLeastOnce).await.unwrap();
    let s2 = server.clone();
    tokio::spawn(async move {
        while let Some(req) = calls.recv().await {
            let body = format!("echo:{}", req.payload_str().unwrap_or(""));
            s2.respond(&req, body).qos(QoS::AtLeastOnce).send().await.unwrap();
        }
    });
    let c = Client::connect(&url(&addr), "caller").await.unwrap();
    let (a, b) = tokio::join!(c.request("svc/echo", "one").send(), c.request("svc/echo", "two").send());
    assert_eq!(a.unwrap().payload_str(), Some("echo:one"));
    assert_eq!(b.unwrap().payload_str(), Some("echo:two"));
    // Nobody answers here.
    let r = c.request("svc/none", "?").timeout(Duration::from_millis(200)).send().await;
    assert!(matches!(r, Err(Error::Timeout)));
    // MQTT 3.1.1 has no response topics.
    let old = Client::builder(&url(&addr)).client_id("old").mqtt311().connect().await.unwrap();
    assert!(matches!(old.request("svc/echo", "x").send().await, Err(Error::Unsupported(_))));
}

#[tokio::test]
async fn reconnects_resubscribes_and_flushes_offline_queue() {
    let (r, addr) = plain().await;
    let port: SocketAddr = addr.parse().unwrap();
    let c = Client::builder(&url(&addr)).client_id("roamer").reconnect(fast()).connect().await.unwrap();
    let mut ev = c.events();
    let mut s = c.subscribe("cmd/roamer", QoS::AtLeastOnce).await.unwrap();

    // Broker goes away; messages published meanwhile wait in the queue.
    r.handle.shutdown();
    timeout(T, r.join).await.unwrap().unwrap();
    wait_event(&mut ev, |e| matches!(e, Event::Disconnected { .. })).await;
    assert!(!c.is_connected());
    let c2 = c.clone();
    let pending = tokio::spawn(async move { c2.publish("telemetry/roamer", "while offline").qos(QoS::AtLeastOnce).send().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    c.publish("telemetry/roamer", "qos0 offline").queue().unwrap();

    // A new broker on the same port: the client comes back on its own.
    let cfg2 = Config { listeners: vec![ListenerConfig::tcp("tcp", port)], sys_interval: None, ..Default::default() };
    let r2 = Broker::builder().config(cfg2).build().start().await.unwrap();
    let mut watcher = connect(&addr, "watcher").await;
    watcher.subscribe(&[("telemetry/#", QoS::AtLeastOnce)]).await.unwrap();
    let e = wait_event(&mut ev, |e| matches!(e, Event::Connected { .. })).await;
    assert_eq!(e, Event::Connected { session_present: false });
    timeout(T, pending).await.unwrap().unwrap().unwrap();
    let got: Vec<String> =
        vec![next(&mut watcher).await, next(&mut watcher).await].into_iter().map(|p| String::from_utf8_lossy(&p.payload).into_owned()).collect();
    assert_eq!(got, ["while offline", "qos0 offline"]);

    // Subscriptions were restored on the new broker.
    watcher.publish("cmd/roamer", "hello again", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(recv(&mut s).await.payload_str(), Some("hello again"));
    drop(r2);
}

#[tokio::test]
async fn offline_queue_limits() {
    // Nothing listens on this port.
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    assert!(Client::connect(&format!("mqtt://{free}"), "x").await.is_err(), "first connect must fail");
    let c = Client::builder(&format!("mqtt://{free}")).client_id("q").offline_queue(2).reconnect(fast()).start().unwrap();
    c.publish("a", "1").qos(QoS::AtLeastOnce).queue().unwrap();
    c.publish("a", "2").qos(QoS::AtLeastOnce).queue().unwrap();
    assert!(matches!(c.publish("a", "3").qos(QoS::AtLeastOnce).send().await, Err(Error::QueueFull)));
    let none = Client::builder(&format!("mqtt://{free}")).offline_queue(0).start().unwrap();
    assert!(matches!(none.publish("a", "1").send().await, Err(Error::NotConnected)));
}

#[tokio::test]
async fn store_survives_client_restart() {
    let dir = std::env::temp_dir().join(format!("indimq-client-store-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = dir.join("outbox.redb");
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();

    // First run: broker down, two messages queued, process "exits".
    let c = Client::builder(&format!("mqtt://{free}")).client_id("logger").store(&store).reconnect(fast()).start().unwrap();
    c.publish("log/a", "first").qos(QoS::AtLeastOnce).queue().unwrap();
    c.publish("log/a", "second").qos(QoS::ExactlyOnce).queue().unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    c.disconnect().await.unwrap();
    drop(c);

    // Second run: broker is up; the stored messages go out, then are removed.
    let cfg2 = Config { listeners: vec![ListenerConfig::tcp("tcp", free)], sys_interval: None, ..Default::default() };
    let _r = Broker::builder().config(cfg2).build().start().await.unwrap();
    let mut w = connect(&free.to_string(), "w").await;
    w.subscribe(&[("log/#", QoS::ExactlyOnce)]).await.unwrap();
    let c = Client::builder(&format!("mqtt://{free}")).client_id("logger").store(&store).connect().await.unwrap();
    let a = next(&mut w).await;
    let b = next(&mut w).await;
    assert_eq!((&a.payload[..], a.qos), (&b"first"[..], QoS::AtLeastOnce));
    assert_eq!((&b.payload[..], b.qos), (&b"second"[..], QoS::ExactlyOnce));
    tokio::time::sleep(Duration::from_millis(200)).await;
    c.disconnect().await.unwrap();
    drop(c);
    let c = Client::builder(&format!("mqtt://{free}")).client_id("logger").store(&store).connect().await.unwrap();
    none(&mut w).await;
    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------- transports

struct Pki {
    dir: PathBuf,
    ca_pem: String,
}

fn pki() -> Pki {
    let dir = std::env::temp_dir().join(format!("indimq-client-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_p = CertificateParams::new(vec![]).unwrap();
    ca_p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_p.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::from_params(&ca_p, &ca_key);
    let srv_key = KeyPair::generate().unwrap();
    let srv = CertificateParams::new(vec!["localhost".into()]).unwrap().signed_by(&srv_key, &issuer).unwrap();
    std::fs::write(dir.join("server.pem"), srv.pem()).unwrap();
    std::fs::write(dir.join("server.key"), srv_key.serialize_pem()).unwrap();
    Pki { dir, ca_pem: ca.pem() }
}

#[tokio::test]
async fn every_transport() {
    let p = pki();
    let tls = || indimq::tls::server_config(&p.dir.join("server.pem"), &p.dir.join("server.key"), None, false).unwrap();
    let any = "127.0.0.1:0".parse().unwrap();
    let sock = p.dir.join("mqtt.sock");
    let _ = std::fs::remove_file(&sock);
    let cfg = Config {
        listeners: vec![
            ListenerConfig::tcp("tcp", any),
            ListenerConfig::tls("tls", any, tls()),
            ListenerConfig::ws("ws", any, "/mqtt"),
            ListenerConfig::wss("wss", any, "/mqtt", tls()),
            ListenerConfig::quic("quic", any, tls()),
            ListenerConfig::unix("unix", &sock),
        ],
        sys_interval: None,
        ..Default::default()
    };
    let r = Broker::builder().config(cfg).build().start().await.unwrap();
    let a = &r.local_addrs;
    let hub = Client::connect(&format!("mqtt://{}", a[0]), "hub").await.unwrap();
    let mut all = hub.subscribe("via/#", QoS::AtLeastOnce).await.unwrap();
    let urls = [
        format!("mqtts://localhost:{}", a[1].port()),
        format!("ws://{}/mqtt", a[2]),
        format!("wss://localhost:{}/mqtt", a[3].port()),
        format!("quic://localhost:{}", a[4].port()),
        format!("unix://{}", sock.display()),
    ];
    let trust = TlsOptions::new().ca_pem(p.ca_pem.clone());
    let mut keep = Vec::new();
    for (i, u) in urls.iter().enumerate() {
        let c = Client::builder(u).client_id(format!("t{i}")).tls(trust.clone()).connect().await.unwrap_or_else(|e| panic!("{u}: {e}"));
        c.publish(format!("via/{i}"), u.clone()).qos(QoS::AtLeastOnce).send().await.unwrap();
        assert_eq!(recv(&mut all).await.payload_str(), Some(u.as_str()));
        keep.push(c);
    }
    let listeners: HashMap<String, String> = r.handle.clients().into_iter().map(|c| (c.client_id.to_string(), c.listener.to_string())).collect();
    for (i, l) in ["tls", "ws", "wss", "quic", "unix"].iter().enumerate() {
        assert_eq!(listeners.get(&format!("t{i}")).map(String::as_str), Some(*l));
    }
    // Without our CA the certificate is not trusted.
    let r = Client::builder(&urls[0]).client_id("untrusted").connect().await;
    assert!(matches!(r, Err(Error::Tls(_))), "{r:?}");
    let _ = std::fs::remove_dir_all(&p.dir);
}

#[cfg(feature = "pq")]
#[tokio::test]
async fn post_quantum_client() {
    use indimq::tls::{set_key_exchange, KeyExchange as Kx};
    use indimq_client::KeyExchange;
    let p = pki();
    // The broker's key exchange is fixed when its TLS config is built.
    let broker = |k| {
        set_key_exchange(k).unwrap();
        let tls = indimq::tls::server_config(&p.dir.join("server.pem"), &p.dir.join("server.key"), None, false).unwrap();
        let cfg = Config { listeners: vec![ListenerConfig::tls("tls", "127.0.0.1:0".parse().unwrap(), tls)], sys_interval: None, ..Default::default() };
        Broker::builder().config(cfg).build()
    };
    let opts = |k| TlsOptions::new().ca_pem(p.ca_pem.clone()).key_exchange(k);
    // Classic broker: hybrid clients fall back, PQ-only clients cannot connect.
    let r = broker(Kx::Classic).start().await.unwrap();
    let u = format!("mqtts://localhost:{}", r.local_addrs[0].port());
    Client::builder(&u).client_id("h").tls(opts(KeyExchange::Hybrid)).connect().await.unwrap();
    assert!(Client::builder(&u).client_id("p").tls(opts(KeyExchange::PqOnly)).connect().await.is_err());
    // Hybrid broker: PQ-only works.
    let r = broker(Kx::Hybrid).start().await.unwrap();
    let u = format!("mqtts://localhost:{}", r.local_addrs[0].port());
    Client::builder(&u).client_id("p2").tls(opts(KeyExchange::PqOnly)).connect().await.unwrap();
    set_key_exchange(Kx::Classic).unwrap();
    const { assert!(indimq_client::PQ_AVAILABLE) };
}

// ---------------------------------------------------------------- Sparkplug B

/// Next message from the edge node (the host also sees its own NCMD/DCMD).
async fn from_node(c: &mut indimq_connectors::client::Client) -> indimq_codec::Publish {
    loop {
        let p = next(c).await;
        if !p.topic.contains("CMD/") {
            return p;
        }
    }
}

fn sp(p: &indimq_codec::Publish) -> Payload {
    Payload::decode(&p.payload[..]).unwrap()
}

fn sp_metric<'a>(p: &'a Payload, name: &str) -> Option<&'a MetricValue> {
    p.metrics.iter().find(|m| m.name.as_deref() == Some(name)).and_then(|m| m.value.as_ref())
}

#[tokio::test]
async fn sparkplug_edge_node() {
    let (r, addr) = plain().await;
    let mut host = connect5(&addr, "host").await;
    host.subscribe(&[("spBv1.0/plant1/#", QoS::AtLeastOnce)]).await.unwrap();

    let (node, mut cmds) = EdgeNode::builder(&url(&addr), "plant1", "gw7").client(|b| b.reconnect(fast())).connect().await.unwrap();
    assert!(matches!(node.data(vec![metric("x", 1)]), Err(Error::NotConnected)), "no data before NBIRTH");
    node.birth(vec![metric("Temperature", 21.5_f64)]).unwrap();
    node.device_birth("pump", vec![metric("Speed", 1450_i32)]).unwrap();
    node.data(vec![metric("Temperature", 22.0_f64)]).unwrap();
    node.device_data("pump", vec![metric("Speed", -3_i32)]).unwrap();
    assert!(node.device_data("ghost", vec![]).is_err());

    let nbirth = from_node(&mut host).await;
    assert_eq!(&*nbirth.topic, "spBv1.0/plant1/NBIRTH/gw7");
    let b = sp(&nbirth);
    assert_eq!(b.seq, Some(0));
    assert_eq!(sp_metric(&b, "bdSeq"), Some(&MetricValue::LongValue(0)));
    assert_eq!(sp_metric(&b, "Node Control/Rebirth"), Some(&MetricValue::BooleanValue(false)));
    assert_eq!(sp_metric(&b, "Temperature"), Some(&MetricValue::DoubleValue(21.5)));
    let topics_seqs: Vec<(String, Option<u64>)> = {
        let mut v = Vec::new();
        for _ in 0..3 {
            let p = from_node(&mut host).await;
            v.push((p.topic.to_string(), sp(&p).seq));
        }
        v
    };
    assert_eq!(
        topics_seqs,
        [
            ("spBv1.0/plant1/DBIRTH/gw7/pump".to_string(), Some(1)),
            ("spBv1.0/plant1/NDATA/gw7".to_string(), Some(2)),
            ("spBv1.0/plant1/DDATA/gw7/pump".to_string(), Some(3)),
        ]
    );

    // A host asks for a rebirth; another command is passed on.
    let rebirth = Payload { metrics: vec![metric("Node Control/Rebirth", true)], ..Default::default() };
    host.publish("spBv1.0/plant1/NCMD/gw7", rebirth.encode_to_vec(), QoS::AtLeastOnce, false).await.unwrap();
    let again = from_node(&mut host).await;
    assert_eq!((&*again.topic, sp(&again).seq), ("spBv1.0/plant1/NBIRTH/gw7", Some(0)));
    assert_eq!(&*from_node(&mut host).await.topic, "spBv1.0/plant1/DBIRTH/gw7/pump");
    let set = Payload { metrics: vec![metric("Speed", 900_i32)], ..Default::default() };
    host.publish("spBv1.0/plant1/DCMD/gw7/pump", set.encode_to_vec(), QoS::AtLeastOnce, false).await.unwrap();
    let cmd = timeout(T, cmds.recv()).await.unwrap().unwrap();
    assert_eq!(cmd.device.as_deref(), Some("pump"));
    assert_eq!(cmd.payload.metrics[0].value, Some(MetricValue::IntValue(900)));

    // Connection lost: the broker publishes NDEATH (bdSeq 0); the node comes
    // back with bdSeq 1 and births again.
    assert!(r.handle.kick("plant1-gw7"));
    let death = from_node(&mut host).await;
    assert_eq!(&*death.topic, "spBv1.0/plant1/NDEATH/gw7");
    assert_eq!(sp_metric(&sp(&death), "bdSeq"), Some(&MetricValue::LongValue(0)));
    let reborn = from_node(&mut host).await;
    assert_eq!(&*reborn.topic, "spBv1.0/plant1/NBIRTH/gw7");
    assert_eq!(sp_metric(&sp(&reborn), "bdSeq"), Some(&MetricValue::LongValue(1)));
    assert_eq!(node.bd_seq(), 1);
    assert_eq!(&*from_node(&mut host).await.topic, "spBv1.0/plant1/DBIRTH/gw7/pump");

    // Clean shutdown sends NDEATH itself.
    node.device_death("pump").unwrap();
    assert_eq!(&*from_node(&mut host).await.topic, "spBv1.0/plant1/DDEATH/gw7/pump");
    node.disconnect().await.unwrap();
    let bye = from_node(&mut host).await;
    assert_eq!((&*bye.topic, sp_metric(&sp(&bye), "bdSeq")), ("spBv1.0/plant1/NDEATH/gw7", Some(&MetricValue::LongValue(1))));
    none(&mut host).await;
}

// ---------------------------------------------------------------- MQTT-SN

#[tokio::test]
async fn mqttsn_client() {
    let mut predefined = HashMap::new();
    predefined.insert("100".to_string(), "plant/line1/temperature".to_string());
    let gw = MqttSnGateway::bind(MqttSnConfig { bind: "127.0.0.1:0".parse().unwrap(), predefined, retry_ms: 500, max_qos: 2, ..Default::default() }).unwrap();
    let gw_addr = gw.local_addr();
    let (_r, addr) = start(Broker::builder().config(cfg()).hook(gw)).await;
    let mut tcp = connect(&addr, "tcp").await;
    tcp.subscribe(&[("plant/#", QoS::ExactlyOnce), ("ab", QoS::AtLeastOnce)]).await.unwrap();

    let o = SnOptions::new("sensor-9").predefined("plant/line1/temperature", 100).will("plant/status/sensor-9", "offline", 1, false);
    let sn = SnClient::connect(gw_addr, o).await.unwrap();
    assert!(sn.is_active());

    // Publish: registered topic name, predefined id, short topic; QoS 0/1/2.
    sn.publish("plant/line1/pressure", "1.2", 1).await.unwrap();
    sn.publish("plant/line1/temperature", "21.5", 2).await.unwrap();
    sn.publish("ab", "short", 0).await.unwrap();
    let got: Vec<(String, String)> = vec![next(&mut tcp).await, next(&mut tcp).await, next(&mut tcp).await]
        .into_iter()
        .map(|p| (p.topic.to_string(), String::from_utf8_lossy(&p.payload).into()))
        .collect();
    assert_eq!(
        got,
        [("plant/line1/pressure".into(), "1.2".into()), ("plant/line1/temperature".into(), "21.5".into()), ("ab".to_string(), "short".to_string())]
    );

    // Subscribe with a wildcard; the gateway registers topic names on the fly.
    let mut sub = sn.subscribe("cmd/#", 1).await.unwrap();
    tcp.publish("cmd/sensor-9/rate", "5s", QoS::AtLeastOnce, false).await.unwrap();
    let m = timeout(T, sub.recv()).await.unwrap().unwrap();
    assert_eq!((m.topic.as_str(), &m.payload[..], m.qos), ("cmd/sensor-9/rate", &b"5s"[..], 1));

    // Sleep: the gateway buffers, wake collects.
    sn.sleep(Duration::from_secs(30)).await.unwrap();
    assert!(!sn.is_active());
    assert!(matches!(sn.publish("x/y", "z", 0).await, Err(Error::NotConnected)));
    tcp.publish("cmd/sensor-9/rate", "10s", QoS::AtLeastOnce, false).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(sub.try_recv().is_none(), "buffered while asleep");
    sn.wake().await.unwrap();
    let m = timeout(T, sub.recv()).await.unwrap().unwrap();
    assert_eq!(&m.payload[..], b"10s");
    sn.reconnect().await.unwrap();
    assert!(sn.is_active());

    // QoS -1 needs no connection at all.
    publish_qos_neg1(gw_addr, TopicRef::Predefined(100), "-1", false).await.unwrap();
    let p = next(&mut tcp).await;
    assert_eq!((&*p.topic, &p.payload[..]), ("plant/line1/temperature", &b"-1"[..]));

    sn.disconnect().await.unwrap();
    assert!(matches!(sn.publish("ab", "x", 0).await, Err(Error::Closed)));
    none(&mut tcp).await; // clean disconnect: no will
}

#[tokio::test]
async fn persistent_session_and_bulk_qos1() {
    let (r, addr) = plain().await;
    let c = Client::builder(&url(&addr))
        .client_id("durable")
        .clean_start(false)
        .session_expiry(Duration::from_secs(300))
        .reconnect(Reconnect { initial: Duration::from_millis(300), jitter: false, ..Reconnect::default() })
        .connect()
        .await
        .unwrap();
    let mut ev = c.events();
    let mut s = c.subscribe("jobs/#", QoS::AtLeastOnce).await.unwrap();
    assert!(r.handle.kick("durable"));
    wait_event(&mut ev, |e| matches!(e, Event::Disconnected { .. })).await;
    // Published while the client is away: the broker queues it in the session.
    let mut p = connect(&addr, "producer").await;
    p.publish("jobs/1", "queued", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(wait_event(&mut ev, |e| matches!(e, Event::Connected { .. })).await, Event::Connected { session_present: true });
    assert_eq!(recv(&mut s).await.payload_str(), Some("queued"));

    // Many QoS 1 messages at once: the inflight window refills as acks come back.
    let n = 5_000;
    for i in 0..n - 1 {
        c.publish("jobs/bulk", i.to_string()).qos(QoS::AtLeastOnce).queue().unwrap();
    }
    c.publish("jobs/bulk", (n - 1).to_string()).qos(QoS::AtLeastOnce).send().await.unwrap();
    for i in 0..n {
        assert_eq!(recv(&mut s).await.payload_str(), Some(i.to_string().as_str()));
    }
}

#[tokio::test]
async fn subscription_limits() {
    use indimq_client::Limit;
    let (_r, addr) = plain().await;
    let c = Client::builder(&url(&addr)).client_id("limited").keep_alive(Duration::from_secs(2)).connect().await.unwrap();
    let opts = [("lim/#", SubOptions::qos(QoS::AtLeastOnce))];
    let mut oldest = c.subscribe_limited(&opts, Limit::drop_oldest(10)).await.unwrap();
    let mut newest = c.subscribe_limited(&opts, Limit::drop_newest(10)).await.unwrap();
    let mut all = c.subscribe("lim/#", QoS::AtLeastOnce).await.unwrap();
    let p = Client::connect(&url(&addr), "lim-pub").await.unwrap();
    for i in 0..50 {
        p.publish("lim/x", i.to_string()).qos(QoS::AtLeastOnce).queue().unwrap();
    }
    p.publish("lim/x", "49+").qos(QoS::AtLeastOnce).send().await.unwrap();
    while recv(&mut all).await.payload_str() != Some("49+") {}
    assert_eq!((oldest.len(), oldest.dropped()), (10, 41));
    assert_eq!(recv(&mut oldest).await.payload_str(), Some("41"));
    assert_eq!((newest.len(), newest.dropped()), (10, 41));
    assert_eq!(recv(&mut newest).await.payload_str(), Some("0"));
    drop((oldest, newest, all));

    // Block: nothing is lost; the client stops reading while the queue is full
    // and stays connected past its keep-alive.
    let mut slow = c.subscribe_limited(&[("slow/#", SubOptions::qos(QoS::AtLeastOnce))], Limit::block(5)).await.unwrap();
    for i in 0..200 {
        p.publish("slow/x", i.to_string()).qos(QoS::AtLeastOnce).queue().unwrap();
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(c.is_connected(), "a paused client keeps its connection");
    // At most one read's worth over the limit: the broker never has more than
    // our receive maximum (64) QoS 1 messages in flight to us.
    assert!(slow.len() <= 64, "reading stopped, len {}", slow.len());
    c.publish("other", "outgoing still works").send().await.unwrap();
    for i in 0..200 {
        assert_eq!(recv(&mut slow).await.payload_str(), Some(i.to_string().as_str()));
    }
    assert_eq!(slow.dropped(), 0);
}
