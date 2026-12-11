//! Dropped messages are counted per reason (EMQX-style breakdown).

mod common;
use std::time::Duration;

use common::*;
use indimq::{Broker, Config, DropReason};
use indimq_codec::QoS;
use indimq_connectors::client::{Client, ConnectOptions};

#[tokio::test]
async fn drop_reasons() {
    let (b, addr) = start(Broker::builder().config(Config { max_queued: 2, ..cfg() })).await;
    let h = b.handle.clone();
    let mut p = connect(&addr, "pub").await;

    // No subscribers: counted, but not as "dropped"; $ topics are not counted.
    p.publish("nobody/home", "x", QoS::AtLeastOnce, false).await.unwrap();
    h.publish("$SYS/test", "x", QoS::AtMostOnce, false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let st = h.stats();
    assert_eq!(st.drops_for(DropReason::NoSubscribers), 1);
    assert_eq!(st.dropped, 0);

    // Offline persistent subscriber: QoS 0 is not kept (offline), QoS 1 is
    // queued up to max_queued, then queue_full.
    let mut s = Client::connect(&addr, ConnectOptions { clean_session: false, ..opts("sub") }).await.unwrap();
    s.subscribe(&[("t", QoS::AtLeastOnce)]).await.unwrap();
    s.disconnect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    p.publish("t", "q0", QoS::AtMostOnce, false).await.unwrap();
    for _ in 0..3 {
        p.publish("t", "q1", QoS::AtLeastOnce, false).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let st = h.stats();
    assert_eq!(st.drops_for(DropReason::Offline), 1);
    assert_eq!(st.drops_for(DropReason::QueueFull), 1);
    assert_eq!(st.drops_for(DropReason::NoSubscribers), 1, "a full queue is not 'no subscribers'");
    assert_eq!(st.dropped, 2);

    // Reserved $ topics refused for network clients: not_authorized.
    p.publish("$SYS/fake", "x", QoS::AtLeastOnce, false).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let st = h.stats();
    assert_eq!(st.drops_for(DropReason::NotAuthorized), 1);
    assert_eq!(st.dropped, 3);
    let total: u64 = DropReason::ALL.iter().filter(|r| r.counts_as_dropped()).map(|r| st.drops_for(*r)).sum();
    assert_eq!(total, st.dropped, "the total is the sum of the reasons");
}
