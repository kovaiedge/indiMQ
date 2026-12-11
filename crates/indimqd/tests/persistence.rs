//! Persistence across broker restarts: retained messages, persistent
//! sessions (subscriptions and offline queue) and delayed messages.

mod common;

use std::{path::PathBuf, time::Duration};

use common::*;
use indimq::{Broker, Config, ListenerConfig, Running, StoreConfig};
use indimq_codec::{reason, Properties, QoS};
use indimq_connectors::client::{Client, ConnectOptions};
use tokio::time::timeout;

fn db(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("indimq-store-{tag}-{}", std::process::id())).join("indimq.redb");
    let _ = std::fs::remove_dir_all(p.parent().unwrap());
    p
}

async fn broker(path: &PathBuf) -> (Running, String) {
    let cfg = Config {
        listeners: vec![ListenerConfig::tcp("tcp", "127.0.0.1:0".parse().unwrap())],
        sys_interval: None,
        persistence: Some(StoreConfig::new(path)),
        ..Default::default()
    };
    start(Broker::builder().config(cfg)).await
}

async fn stop(r: Running) {
    r.handle.shutdown();
    timeout(T, r.join).await.unwrap().unwrap();
}

fn persistent(id: &str) -> ConnectOptions {
    ConnectOptions { client_id: id.into(), clean_session: false, ..Default::default() }
}

#[tokio::test]
async fn retained_sessions_and_queue_survive_restart() {
    let path = db("restart");
    let (b, addr) = broker(&path).await;

    // A persistent subscriber goes offline.
    let mut c = Client::connect(&addr, persistent("dev-1")).await.unwrap();
    assert!(!c.session_present);
    c.subscribe(&[("q/#", QoS::AtLeastOnce), ("other/+", QoS::ExactlyOnce)]).await.unwrap();
    c.disconnect().await.unwrap();

    // Messages arrive while it is offline; one retained topic is set, one cleared.
    let mut p = connect(&addr, "pub").await;
    p.publish("r/keep", "kept", QoS::AtLeastOnce, true).await.unwrap();
    p.publish("r/gone", "x", QoS::AtLeastOnce, true).await.unwrap();
    p.publish("r/gone", "", QoS::AtLeastOnce, true).await.unwrap();
    for i in 0..3 {
        p.publish(&format!("q/{i}"), format!("m{i}"), QoS::AtLeastOnce, false).await.unwrap();
    }
    p.publish("q/zero", "qos0 is not queued offline", QoS::AtMostOnce, false).await.unwrap();
    p.disconnect().await.unwrap();
    stop(b).await;

    // Same database, new broker process state.
    let (b2, addr2) = broker(&path).await;
    let mut c = Client::connect(&addr2, persistent("dev-1")).await.unwrap();
    assert!(c.session_present, "session restored from disk");
    for i in 0..3 {
        let m = next(&mut c).await;
        assert_eq!(&*m.topic, format!("q/{i}"));
        assert_eq!(&m.payload[..], format!("m{i}").as_bytes());
    }
    none(&mut c).await;
    // Restored subscriptions route new messages.
    let mut p = connect(&addr2, "pub2").await;
    p.publish("other/x", "live", QoS::ExactlyOnce, false).await.unwrap();
    let m = next(&mut c).await;
    assert_eq!((&*m.topic, m.qos), ("other/x", QoS::ExactlyOnce));

    let mut r = connect(&addr2, "reader").await;
    r.subscribe(&[("r/#", QoS::AtLeastOnce)]).await.unwrap();
    let m = next(&mut r).await;
    assert_eq!((&*m.topic, &m.payload[..]), ("r/keep", &b"kept"[..]));
    assert!(m.retain);
    none(&mut r).await;
    stop(b2).await;
}

#[tokio::test]
async fn messages_queued_after_restart_and_clean_start_forget() {
    let path = db("clean");
    let (b, addr) = broker(&path).await;
    let mut c = Client::connect(&addr, persistent("keep")).await.unwrap();
    c.subscribe(&[("k", QoS::AtLeastOnce)]).await.unwrap();
    c.disconnect().await.unwrap();
    let mut d = Client::connect(&addr, persistent("forget")).await.unwrap();
    d.subscribe(&[("f", QoS::AtLeastOnce)]).await.unwrap();
    d.disconnect().await.unwrap();
    // A clean session replaces (and deletes) the stored one.
    connect(&addr, "forget").await.disconnect().await.unwrap();
    stop(b).await;

    let (b2, addr2) = broker(&path).await;
    // Offline queueing works for a restored session that has not reconnected.
    let mut p = connect(&addr2, "pub").await;
    p.publish("k", "after restart", QoS::AtLeastOnce, false).await.unwrap();
    stop(b2).await;

    let (b3, addr3) = broker(&path).await;
    let mut c = Client::connect(&addr3, persistent("keep")).await.unwrap();
    assert!(c.session_present);
    assert_eq!(&next(&mut c).await.payload[..], b"after restart");
    let d = Client::connect(&addr3, persistent("forget")).await.unwrap();
    assert!(!d.session_present, "clean start deleted the stored session");
    stop(b3).await;
}

#[tokio::test]
async fn mqtt5_expiry_and_delayed_messages_persist() {
    let path = db("v5");
    let (b, addr) = broker(&path).await;
    // Session Expiry 0 on a v5 connection: never stored.
    let e = Client::connect(&addr, opts5p("ephemeral", Properties { session_expiry_interval: Some(0), ..Default::default() })).await.unwrap();
    e.disconnect().await.unwrap();
    let mut c = Client::connect(
        &addr,
        ConnectOptions { clean_session: false, ..opts5p("v5", Properties { session_expiry_interval: Some(600), ..Default::default() }) },
    )
    .await
    .unwrap();
    c.subscribe(&[("d/#", QoS::AtLeastOnce)]).await.unwrap();
    c.disconnect().await.unwrap();
    let mut p = connect5(&addr, "pub").await;
    assert_eq!(p.publish("$delayed/2/d/later", "late", QoS::AtLeastOnce, false).await.unwrap(), reason::SUCCESS);
    assert_eq!(b.handle.stats().delayed, 1);
    stop(b).await;

    let (b2, addr2) = broker(&path).await;
    assert_eq!(b2.handle.stats().delayed, 1, "delayed message restored");
    assert!(b2.handle.clients().iter().all(|c| c.client_id != "ephemeral"));
    let mut c = Client::connect(
        &addr2,
        ConnectOptions { clean_session: false, ..opts5p("v5", Properties { session_expiry_interval: Some(600), ..Default::default() }) },
    )
    .await
    .unwrap();
    assert!(c.session_present);
    let m = timeout(Duration::from_secs(6), c.next_publish()).await.expect("delayed message after restart").unwrap();
    assert_eq!((&*m.topic, &m.payload[..]), ("d/later", &b"late"[..]));
    stop(b2).await;
}
