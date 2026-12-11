//! Throughput benchmark: N publishers -> broker -> M subscribers on `bench/#`.
//!
//! cargo run --release --example bench -- --addr 127.0.0.1:1883 --pubs 4 --subs 4 --msgs 200000 --size 64 --qos 0

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use indimq_codec::{Packet, QoS};
use indimq_connectors::client::{Client, ConnectOptions};

fn arg(name: &str, default: &str) -> String {
    let args: Vec<String> = std::env::args().collect();
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned()).unwrap_or_else(|| default.to_string())
}

#[tokio::main]
async fn main() {
    let addr = arg("--addr", "127.0.0.1:1883");
    // Subscribers may connect to another cluster node.
    let sub_addr = arg("--sub-addr", &addr);
    let pubs: usize = arg("--pubs", "4").parse().unwrap();
    let subs: usize = arg("--subs", "4").parse().unwrap();
    let msgs: u64 = arg("--msgs", "200000").parse().unwrap();
    let size: usize = arg("--size", "64").parse().unwrap();
    let qos = QoS::from_u8(arg("--qos", "0").parse().unwrap()).unwrap();
    let total_expected = msgs * pubs as u64 * subs as u64;
    let received = Arc::new(AtomicU64::new(0));
    let opts = |id: String| ConnectOptions { client_id: id, clean_session: true, keep_alive: 60, ..Default::default() };

    let mut sub_tasks = Vec::new();
    for i in 0..subs {
        let mut c = Client::connect(&sub_addr, opts(format!("bench-sub-{i}"))).await.unwrap();
        c.subscribe(&[("bench/#", qos)]).await.unwrap();
        if sub_addr != addr {
            // Let the route reach the publishers' node.
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let received = received.clone();
        let per_sub = msgs * pubs as u64;
        sub_tasks.push(tokio::spawn(async move {
            let mut n = 0u64;
            let mut unflushed = 0;
            while n < per_sub {
                let p = match c.recv_timeout(Duration::from_millis(2)).await.unwrap() {
                    Some(p) => p,
                    None => {
                        c.flush().await.unwrap();
                        unflushed = 0;
                        continue;
                    }
                };
                if let Packet::Publish(p) = p {
                    n += 1;
                    if p.qos == QoS::AtLeastOnce {
                        c.queue(&Packet::PubAck(indimq_codec::Ack::new(p.pkid)));
                        unflushed += 1;
                        if unflushed >= 16 {
                            c.flush().await.unwrap();
                            unflushed = 0;
                        }
                    }
                    if n.is_multiple_of(1024) {
                        received.fetch_add(1024, Ordering::Relaxed);
                    }
                }
            }
            received.fetch_add(n % 1024, Ordering::Relaxed);
            c.flush().await.unwrap();
        }));
    }

    let payload = bytes::Bytes::from(vec![b'x'; size]);
    let start = Instant::now();
    let mut pub_tasks = Vec::new();
    for i in 0..pubs {
        let mut c = Client::connect(&addr, opts(format!("bench-pub-{i}"))).await.unwrap();
        let payload = payload.clone();
        let topic = format!("bench/{i}");
        pub_tasks.push(tokio::spawn(async move {
            let window = 256u64;
            let (mut sent, mut acked) = (0u64, 0u64);
            while sent < msgs {
                let batch = if qos == QoS::AtMostOnce { 256 } else { window - (sent - acked) };
                for _ in 0..batch.min(msgs - sent) {
                    let p = c.publish_packet(&topic, payload.clone(), qos, false);
                    c.queue(&p);
                    sent += 1;
                }
                c.flush().await.unwrap();
                if qos != QoS::AtMostOnce {
                    while sent - acked >= window / 2 {
                        if let Packet::PubAck(_) = c.recv().await.unwrap() {
                            acked += 1;
                        }
                    }
                } else {
                    tokio::task::yield_now().await;
                }
            }
            while qos != QoS::AtMostOnce && acked < sent {
                if let Packet::PubAck(_) = c.recv().await.unwrap() {
                    acked += 1;
                }
            }
        }));
    }
    for t in pub_tasks {
        t.await.unwrap();
    }
    let pub_elapsed = start.elapsed();
    let all = async {
        for t in sub_tasks {
            t.await.unwrap();
        }
    };
    let done = tokio::time::timeout(Duration::from_secs(120), all).await.is_ok();
    let elapsed = start.elapsed();
    let got = received.load(Ordering::Relaxed);
    let published = msgs * pubs as u64;
    println!(
        "pubs={pubs} subs={subs} size={size}B qos={} published={published} delivered={got}/{total_expected}{}",
        qos as u8,
        if done { "" } else { " (TIMEOUT)" }
    );
    println!("  publish rate : {:>10.0} msg/s", published as f64 / pub_elapsed.as_secs_f64());
    println!(
        "  delivery rate: {:>10.0} msg/s  ({:.1} MB/s payload)",
        got as f64 / elapsed.as_secs_f64(),
        (got as f64 * size as f64) / elapsed.as_secs_f64() / 1e6
    );
}
