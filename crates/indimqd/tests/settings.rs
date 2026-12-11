//! EMQX-style MQTT settings: limits and feature switches, changed live.

mod common;
use std::time::Duration;

use common::*;
use indimq::{Broker, Config, DropReason};
use indimq_codec::{reason, QoS};
use indimq_connectors::client::{Client, ConnectOptions};

#[tokio::test]
async fn feature_switches() {
    let (b, addr) =
        start(Broker::builder().config(Config { wildcard_subscription: false, shared_subscription: false, retain_available: false, ..cfg() })).await;
    // MQTT 5 gets the specific reason codes; 3.1.1 a plain failure.
    let mut c5 = connect5(&addr, "v5").await;
    assert_eq!(c5.subscribe(&[("a/+", QoS::AtMostOnce)]).await.unwrap(), vec![reason::WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED]);
    assert_eq!(c5.subscribe(&[("$share/g/a", QoS::AtMostOnce)]).await.unwrap(), vec![reason::SHARED_SUBSCRIPTIONS_NOT_SUPPORTED]);
    assert_eq!(c5.subscribe(&[("a/b", QoS::AtMostOnce)]).await.unwrap(), vec![0]);
    let mut c3 = connect(&addr, "v3").await;
    assert!(c3.subscribe(&[("a/#", QoS::AtMostOnce)]).await.unwrap()[0] >= 0x80);
    // Retain not available: 3.1.1 publishes are delivered, not retained.
    c3.publish("a/b", "x", QoS::AtLeastOnce, true).await.unwrap();
    let m = next(&mut c5).await;
    assert!(!m.retain);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(b.handle.retained("#", 10).iter().all(|m| &*m.topic != "a/b"));

    // Switch wildcards back on while running: new subscribes see it.
    b.handle.update_config(|c| c.wildcard_subscription = true);
    let mut c5b = connect5(&addr, "v5b").await;
    assert_eq!(c5b.subscribe(&[("a/+", QoS::AtLeastOnce)]).await.unwrap(), vec![1]);
}

#[tokio::test]
async fn offline_queue_limits() {
    let (b, addr) = start(Broker::builder().config(Config { queue_qos0: true, max_queued_bytes: 10, ..cfg() })).await;
    let mut s = Client::connect(&addr, ConnectOptions { clean_session: false, ..opts("sub") }).await.unwrap();
    s.subscribe(&[("t", QoS::AtLeastOnce)]).await.unwrap();
    s.disconnect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let mut p = connect(&addr, "pub").await;
    p.publish("t", "12345", QoS::AtMostOnce, false).await.unwrap(); // QoS 0 queued (queue_qos0)
    p.publish("t", "12345", QoS::AtLeastOnce, false).await.unwrap(); // 10 bytes: fits
    p.publish("t", "1", QoS::AtLeastOnce, false).await.unwrap(); // over max_queued_bytes
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(b.handle.stats().drops_for(DropReason::QueueFull), 1);
    assert_eq!(b.handle.stats().drops_for(DropReason::Offline), 0);
    let mut s = Client::connect(&addr, ConnectOptions { clean_session: false, ..opts("sub") }).await.unwrap();
    assert_eq!(next(&mut s).await.qos, QoS::AtMostOnce);
    assert_eq!(next(&mut s).await.qos, QoS::AtLeastOnce);
    none(&mut s).await;
}
