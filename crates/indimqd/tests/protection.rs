//! Client protection: bans, flapping, authentication failures and slow
//! subscribers.

mod common;

use std::time::Duration;

use common::*;
use indimq::{AuthFailureConfig, BanTarget, Broker, ConnectInfo, Decision, FlappingConfig, Hook, ProtectionConfig, SlowAction, SlowSubscriberConfig};
use indimq_codec::{Packet, QoS};
use indimq_connectors::client::{Client, ConnectOptions};
use tokio::time::{sleep, timeout};

fn refused_code(r: std::io::Result<Client>) -> String {
    match r {
        Ok(_) => panic!("connect should have been refused"),
        Err(e) => e.to_string(),
    }
}

#[tokio::test]
async fn flapping_client_is_banned_then_unbanned() {
    let mut c = cfg();
    c.protection = ProtectionConfig {
        flapping: Some(FlappingConfig { window: Duration::from_secs(60), max_connects: 3, ban: Duration::from_secs(60) }),
        ..Default::default()
    };
    let (b, addr) = start(Broker::builder().config(c)).await;
    for _ in 0..3 {
        connect5(&addr, "flappy").await.disconnect().await.unwrap();
    }
    // The 4th connect in the window trips the ban: MQTT 5 "Banned" (0x8A).
    assert!(refused_code(Client::connect(&addr, opts5("flappy")).await).contains("0x8a"));
    // ...and stays banned; 3.1.1 clients get "not authorized" (5).
    assert!(refused_code(Client::connect(&addr, opts("flappy")).await).contains("0x05"));
    // Other clients are unaffected.
    connect5(&addr, "steady").await;
    let bans = b.handle.bans();
    assert_eq!(bans.len(), 1);
    assert_eq!(bans[0].target, BanTarget::ClientId("flappy".into()));
    assert_eq!(bans[0].reason, "flapping");
    assert!(b.handle.stats().refused_banned >= 2);
    assert!(b.handle.unban(&BanTarget::ClientId("flappy".into())));
    connect5(&addr, "flappy").await;
}

#[tokio::test]
async fn admin_ban_kicks_connected_clients() {
    let (b, addr) = plain().await;
    let mut c = Client::connect(&addr, ConnectOptions { username: Some("mallory".into()), ..opts5("m1") }).await.unwrap();
    b.handle.ban(BanTarget::Username("mallory".into()), Some(Duration::from_secs(30)), "abuse");
    // Connected client is disconnected with "Administrative action".
    match timeout(T, c.recv()).await.unwrap() {
        Ok(Packet::Disconnect(d)) => assert_eq!(d.reason, 0x98),
        other => panic!("expected DISCONNECT, got {other:?}"),
    }
    let r = Client::connect(&addr, ConnectOptions { username: Some("mallory".into()), ..opts5("m2") }).await;
    assert!(refused_code(r).contains("0x8a"));
    // Permanent IP ban: dropped before CONNACK.
    b.handle.ban(BanTarget::Ip("127.0.0.1".parse().unwrap()), None, "test");
    assert!(Client::connect(&addr, opts5("anyone")).await.is_err());
    assert!(b.handle.bans().iter().any(|x| x.target == BanTarget::Ip("127.0.0.1".parse().unwrap()) && x.remaining.is_none()));
}

/// Accepts only the password "good".
struct Pw;
impl Hook for Pw {
    fn name(&self) -> &str {
        "pw"
    }
    fn authenticate(&self, c: &ConnectInfo<'_>) -> Decision {
        if c.password == Some(b"good") {
            Decision::Allow
        } else {
            Decision::Deny
        }
    }
}

#[tokio::test]
async fn repeated_auth_failures_ban_the_ip() {
    let mut c = cfg();
    c.protection = ProtectionConfig {
        auth_failures: Some(AuthFailureConfig { window: Duration::from_secs(60), max_failures: 3, ban: Duration::from_secs(1) }),
        ..Default::default()
    };
    let (b, addr) = start(Broker::builder().config(c).hook(Pw)).await;
    let creds = |pw: &str| ConnectOptions { username: Some("u".into()), password: Some(pw.into()), ..opts5("c") };
    Client::connect(&addr, creds("good")).await.unwrap().disconnect().await.unwrap();
    for _ in 0..4 {
        assert!(refused_code(Client::connect(&addr, creds("bad")).await).contains("0x86"));
    }
    // Now even the right password is refused: the socket is dropped.
    assert!(Client::connect(&addr, creds("good")).await.is_err());
    assert!(matches!(b.handle.bans()[0].target, BanTarget::Ip(_)));
    // The ban expires.
    sleep(Duration::from_millis(1200)).await;
    Client::connect(&addr, creds("good")).await.unwrap();
}

#[tokio::test]
async fn slow_subscriber_is_disconnected_and_its_session_kept() {
    let mut c = cfg();
    c.max_inflight = 8;
    c.protection = ProtectionConfig {
        slow_subscriber: Some(SlowSubscriberConfig {
            max_backlog: 20,
            ack_timeout: Duration::from_secs(30),
            grace: Duration::from_secs(1),
            action: SlowAction::Disconnect,
        }),
        ..Default::default()
    };
    let (b, addr) = start(Broker::builder().config(c)).await;
    // Subscribes at QoS 1 and never acknowledges.
    let mut slow = Client::connect(
        &addr,
        ConnectOptions { clean_session: false, ..opts5p("slow", indimq_codec::Properties { session_expiry_interval: Some(60), ..Default::default() }) },
    )
    .await
    .unwrap();
    slow.subscribe(&[("s/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut fast = connect(&addr, "fast").await;
    fast.subscribe(&[("s/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect(&addr, "pub").await;
    for i in 0..100 {
        p.publish(&format!("s/{i}"), "x", QoS::AtLeastOnce, false).await.unwrap();
    }
    for _ in 0..100 {
        next(&mut fast).await; // the fast client is not affected
    }
    let gone = async {
        loop {
            let still = b.handle.clients().iter().any(|c| c.client_id == "slow" && c.connected);
            if !still {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(Duration::from_secs(6), gone).await.expect("slow subscriber disconnected");
    assert!(b.handle.stats().slow_subscribers >= 1);
    let s = b.handle.clients().into_iter().find(|c| c.client_id == "slow").expect("persistent session kept");
    assert!(s.queued > 0, "undelivered messages stay queued");
    // The slow client got DISCONNECT 0x97 (Quota exceeded) after its PUBLISHes.
    let mut code = None;
    while let Ok(Ok(p)) = timeout(Duration::from_secs(1), slow.recv()).await {
        if let Packet::Disconnect(d) = p {
            code = Some(d.reason);
            break;
        }
    }
    assert_eq!(code, Some(0x97));
}

#[tokio::test]
async fn slow_subscriber_ban_action() {
    let mut c = cfg();
    c.max_inflight = 4;
    c.protection = ProtectionConfig {
        slow_subscriber: Some(SlowSubscriberConfig {
            max_backlog: 1000,
            ack_timeout: Duration::from_millis(500),
            grace: Duration::from_millis(500),
            action: SlowAction::Ban(Duration::from_secs(60)),
        }),
        ..Default::default()
    };
    let (b, addr) = start(Broker::builder().config(c)).await;
    // Few messages, but never acknowledged: caught by ack_timeout.
    let mut s = connect5(&addr, "stuck").await;
    s.subscribe(&[("t", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect(&addr, "pub").await;
    p.publish("t", "1", QoS::AtLeastOnce, false).await.unwrap();
    let banned = async {
        while !b.handle.bans().iter().any(|x| x.target == BanTarget::ClientId("stuck".into())) {
            sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(Duration::from_secs(6), banned).await.expect("stuck client banned");
    assert!(refused_code(Client::connect(&addr, opts5("stuck")).await).contains("0x8a"));
}

#[tokio::test]
async fn client_that_stops_reading_hits_write_timeout() {
    let mut c = cfg();
    c.protection = ProtectionConfig { write_timeout: Some(Duration::from_millis(800)), ..Default::default() };
    let (b, addr) = start(Broker::builder().config(c)).await;
    let mut deaf = connect(&addr, "deaf").await;
    deaf.subscribe(&[("big", QoS::AtMostOnce)]).await.unwrap();
    let mut p = connect(&addr, "pub").await;
    // ~40 MB at QoS 0: far more than loopback socket buffers hold.
    let payload = vec![7u8; 512 * 1024];
    for _ in 0..80 {
        p.publish("big", payload.clone(), QoS::AtMostOnce, false).await.unwrap();
    }
    let gone = async {
        while b.handle.clients().iter().any(|c| c.client_id == "deaf") {
            sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(Duration::from_secs(10), gone).await.expect("client that stopped reading is disconnected");
    drop(deaf);
}
