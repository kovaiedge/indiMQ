//! Cluster linking across three in-process nodes.

mod common;

use std::{net::SocketAddr, time::Duration};

use common::*;
use indimq::{Broker, BrokerHandle, ClusterConfig, Config, Running};
use indimq_codec::{Properties, QoS};
use tokio::time::sleep;

/// A free port for a cluster link. A port taken from an ephemeral bind is
/// released before the node binds it, and meanwhile another test's `:0`
/// listener or outgoing connection could be given it. Ports below the
/// ephemeral range (Linux: 32768 and up) are never handed out that way.
fn free_port() -> SocketAddr {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let base = 20_000 + (std::process::id() % 10_000) as u16;
    loop {
        let port = base + NEXT.fetch_add(1, Ordering::Relaxed);
        assert!(port < 32_768, "no free cluster port below the ephemeral range");
        if let Ok(l) = std::net::TcpListener::bind(("127.0.0.1", port)) {
            return l.local_addr().unwrap();
        }
    }
}

async fn node(name: &str, link: SocketAddr, peers: &[SocketAddr], secret: &str) -> (Running, String) {
    let cluster = ClusterConfig {
        node_name: name.into(),
        bind: link,
        peers: peers.iter().map(|p| p.to_string()).collect(),
        secret: secret.into(),
        reconnect_interval: Duration::from_millis(200),
        ..Default::default()
    };
    start(Broker::builder().config(Config { cluster: Some(cluster), ..cfg() })).await
}

async fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..100 {
        if f() {
            return;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for: {what}");
}

fn linked(h: &BrokerHandle) -> usize {
    h.cluster_peers().iter().filter(|p| p.connected).count()
}

/// Routes `h` knows for the peer named `node`.
fn routes_to(h: &BrokerHandle, node: &str) -> usize {
    h.cluster_peers().iter().find(|p| p.node.as_deref() == Some(node)).map(|p| p.routes).unwrap_or(0)
}

fn forwarded_to(h: &BrokerHandle, node: &str) -> u64 {
    h.cluster_peers().iter().find(|p| p.node.as_deref() == Some(node)).map(|p| p.forwarded).unwrap_or(0)
}

async fn mesh() -> [(Running, String); 3] {
    let l = [free_port(), free_port(), free_port()];
    let a = node("a", l[0], &[l[1], l[2]], "s3cret").await;
    let b = node("b", l[1], &[l[0], l[2]], "s3cret").await;
    let c = node("c", l[2], &[l[0], l[1]], "s3cret").await;
    for n in [&a, &b, &c] {
        let h = n.0.handle.clone();
        wait_until("full mesh", move || linked(&h) == 2).await;
    }
    [a, b, c]
}

#[tokio::test]
async fn selective_forwarding_no_duplicates() {
    let [a, b, c] = mesh().await;
    let (ha, hb, hc) = (a.0.handle.clone(), b.0.handle.clone(), c.0.handle.clone());

    let mut sub_b = connect(&b.1, "sub-b").await;
    sub_b.subscribe(&[("plant/#", QoS::AtLeastOnce)]).await.unwrap();
    {
        let ha = ha.clone();
        wait_until("A learns B's route", move || routes_to(&ha, "b") == 1).await;
    }
    assert_eq!(routes_to(&ha, "c"), 0);

    let mut pub_a = connect(&a.1, "pub-a").await;
    pub_a.publish("plant/line1/temp", "21.5", QoS::AtLeastOnce, false).await.unwrap();
    let m = next(&mut sub_b).await;
    assert_eq!(&*m.topic, "plant/line1/temp");
    assert_eq!(&m.payload[..], b"21.5");
    // C had no subscribers, so nothing went there.
    assert_eq!(forwarded_to(&ha, "c"), 0);

    // Subscribers everywhere: each gets exactly one copy (no loops).
    let mut sub_a = connect(&a.1, "sub-a").await;
    sub_a.subscribe(&[("plant/#", QoS::AtMostOnce)]).await.unwrap();
    let mut sub_c = connect(&c.1, "sub-c").await;
    sub_c.subscribe(&[("plant/+/temp", QoS::AtMostOnce)]).await.unwrap();
    {
        let ha = ha.clone();
        wait_until("A learns C's route", move || routes_to(&ha, "c") == 1).await;
    }
    let mut pub_b = connect(&b.1, "pub-b").await;
    pub_b.publish("plant/line2/temp", "19", QoS::AtLeastOnce, false).await.unwrap();
    for s in [&mut sub_a, &mut sub_b, &mut sub_c] {
        assert_eq!(&*next(s).await.topic, "plant/line2/temp");
        none(s).await;
    }

    // Unsubscribing withdraws the route.
    sub_c.unsubscribe(&["plant/+/temp"]).await.unwrap();
    {
        let hb = hb.clone();
        wait_until("B drops C's route", move || routes_to(&hb, "c") == 0).await;
    }
    let before = forwarded_to(&hb, "c");
    pub_b.publish("plant/line3/temp", "18", QoS::AtLeastOnce, false).await.unwrap();
    sleep(Duration::from_millis(200)).await;
    assert_eq!(forwarded_to(&hb, "c"), before);
    let _ = hc;
}

#[tokio::test]
async fn retained_and_properties_replicate() {
    let [a, _b, c] = mesh().await;
    let mut p = connect5(&a.1, "p").await;
    let props = Properties { user_properties: vec![("unit".into(), "C".into())], content_type: Some("text/plain".into()), ..Default::default() };
    p.publish_with("cfg/setpoint", "22", QoS::AtLeastOnce, true, props.clone()).await.unwrap();
    sleep(Duration::from_millis(300)).await;
    // A client that connects to C later still gets the retained message,
    // with its MQTT 5 properties.
    let mut s = connect5(&c.1, "late").await;
    s.subscribe(&[("cfg/#", QoS::AtLeastOnce)]).await.unwrap();
    let m = next(&mut s).await;
    assert!(m.retain);
    assert_eq!(&m.payload[..], b"22");
    let got = m.props.unwrap();
    assert_eq!(got.user_properties, props.user_properties);
    assert_eq!(got.content_type, props.content_type);
}

#[tokio::test]
async fn shared_subscription_and_local_client_across_nodes() {
    let [a, b, _c] = mesh().await;
    let mut svc = b.0.handle.local_client("svc");
    svc.subscribe("$share/workers/jobs/#", QoS::AtLeastOnce);
    {
        let ha = a.0.handle.clone();
        wait_until("A learns B's shared route", move || routes_to(&ha, "b") == 1).await;
    }
    a.0.handle.publish("jobs/1", "do-it", QoS::AtLeastOnce, false);
    let m = tokio::time::timeout(T, svc.recv()).await.unwrap().unwrap();
    assert_eq!(&m.payload[..], b"do-it");
    assert_eq!(m.origin_node.as_deref(), Some("a"));
}

#[tokio::test]
async fn wrong_secret_is_rejected() {
    let la = free_port();
    let lb = free_port();
    let (a, _) = node("a", la, &[lb], "right").await;
    let (b, _) = node("b", lb, &[la], "wrong").await;
    sleep(Duration::from_millis(800)).await;
    assert_eq!(linked(&a.handle), 0);
    assert_eq!(linked(&b.handle), 0);
}

#[tokio::test]
async fn link_recovers_after_peer_restart() {
    let la = free_port();
    let lb = free_port();
    let (a, a_addr) = node("a", la, &[lb], "k").await;
    let (b1, _) = node("b", lb, &[la], "k").await;
    {
        let h = a.handle.clone();
        wait_until("linked", move || linked(&h) == 1).await;
    }
    b1.handle.shutdown();
    let _ = b1.join.await;
    sleep(Duration::from_millis(300)).await;
    // B comes back on the same link port with a new subscriber.
    let (b2, b_addr) = node("b", lb, &[la], "k").await;
    let mut s = connect(&b_addr, "s").await;
    s.subscribe(&[("x/#", QoS::AtMostOnce)]).await.unwrap();
    {
        let h = a.handle.clone();
        wait_until("A relinks and learns the new route", move || linked(&h) == 1 && routes_to(&h, "b") == 1).await;
    }
    let mut p = connect(&a_addr, "p").await;
    p.publish("x/1", "after-restart", QoS::AtMostOnce, false).await.unwrap();
    assert_eq!(&next(&mut s).await.payload[..], b"after-restart");
    let _ = b2;
}

/// CA + node certificate (SAN "indimq-cluster") written to a temp dir.
fn cluster_pki(tag: &str) -> std::path::PathBuf {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    let dir = std::env::temp_dir().join(format!("indimq-cl-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_p = CertificateParams::new(vec![]).unwrap();
    ca_p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_p.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::from_params(&ca_p, &ca_key);
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["indimq-cluster".into()]).unwrap().signed_by(&key, &issuer).unwrap();
    std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
    std::fs::write(dir.join("node.pem"), cert.pem()).unwrap();
    std::fs::write(dir.join("node.key"), key.serialize_pem()).unwrap();
    dir
}

fn tls_of(dir: &std::path::Path) -> indimq::ClusterTls {
    let (ca, cert, key) = (dir.join("ca.pem"), dir.join("node.pem"), dir.join("node.key"));
    indimq::ClusterTls {
        server: indimq::tls::server_config(&cert, &key, Some(&ca), true).unwrap(),
        client: indimq::tls::client_config(&ca, &cert, &key).unwrap(),
        server_name: "indimq-cluster".into(),
    }
}

async fn tls_node(name: &str, link: SocketAddr, peers: &[SocketAddr], tls: indimq::ClusterTls) -> (Running, String) {
    let cluster = ClusterConfig {
        node_name: name.into(),
        bind: link,
        peers: peers.iter().map(|p| p.to_string()).collect(),
        secret: "0123456789abcdef".into(),
        reconnect_interval: Duration::from_millis(200),
        tls: Some(tls),
        ..Default::default()
    };
    start(Broker::builder().config(Config { cluster: Some(cluster), ..cfg() })).await
}

#[tokio::test]
async fn mutual_tls_cluster_links() {
    let good = cluster_pki("good");
    let rogue = cluster_pki("rogue");
    let (la, lb, lc) = (free_port(), free_port(), free_port());
    let (a, a_addr) = tls_node("a", la, &[lb, lc], tls_of(&good)).await;
    let (b, b_addr) = tls_node("b", lb, &[la], tls_of(&good)).await;
    // Right secret, but a certificate from another CA.
    let (c, _) = tls_node("c", lc, &[la], tls_of(&rogue)).await;
    {
        let h = b.handle.clone();
        wait_until("A<->B linked over TLS", move || linked(&h) == 1).await;
    }
    let mut s = connect(&b_addr, "s").await;
    s.subscribe(&[("secure/#", QoS::AtMostOnce)]).await.unwrap();
    {
        let h = a.handle.clone();
        wait_until("route over TLS", move || routes_to(&h, "b") == 1).await;
    }
    let mut p = connect(&a_addr, "p").await;
    p.publish("secure/1", "encrypted-hop", QoS::AtMostOnce, false).await.unwrap();
    assert_eq!(&next(&mut s).await.payload[..], b"encrypted-hop");
    sleep(Duration::from_millis(500)).await;
    assert_eq!(linked(&c.handle), 0, "rogue CA must not link");
    assert!(!a.handle.cluster_peers().iter().any(|p| p.node.as_deref() == Some("c")));
}
