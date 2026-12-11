//! IndiMQ load tester. Prints one JSON object per run.
//!
//!   loadtest throughput --pubs 4 --subs 4 --size 64 --qos 0 --secs 10 [--rate 0] [--topics shared|unique]
//!   loadtest conns      --n 19000 --rate 2000 [--tls-ca ca.pem]
//!   common: --addr 127.0.0.1:1883 --pid <broker pid> --proto 4|5
//!
//! Latency: publishers stamp each payload with send time (same process
//! clock), subscribers record receive - send. Broker CPU comes from
//! /proc/<pid>/stat over the run.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};

use bytes::{BufMut, Bytes, BytesMut};
use indimq_codec::{Ack, Packet, QoS};
use indimq_connectors::client::{Client, ConnectOptions, Stream};
use serde_json::json;

static EPOCH: OnceLock<Instant> = OnceLock::new();
fn now_ns() -> u64 {
    EPOCH.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

fn arg(name: &str, default: &str) -> String {
    let a: Vec<String> = std::env::args().collect();
    a.iter().position(|x| x == name).and_then(|i| a.get(i + 1).cloned()).unwrap_or_else(|| default.to_string())
}
fn num<T: std::str::FromStr>(name: &str, d: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    arg(name, d).parse().unwrap()
}

/// (utime+stime ticks, rss kB) of a process.
fn proc_stat(pid: u32) -> Option<(u64, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = &stat[stat.rfind(')')? + 2..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    let ticks = f.get(11)?.parse::<u64>().ok()? + f.get(12)?.parse::<u64>().ok()?;
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let rss = status.lines().find(|l| l.starts_with("VmRSS"))?.split_whitespace().nth(1)?.parse().ok()?;
    Some((ticks, rss))
}

fn pct(v: &mut [u32], p: f64) -> u32 {
    if v.is_empty() {
        return 0;
    }
    let i = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[i]
}

fn latency_json(mut v: Vec<u32>) -> serde_json::Value {
    v.sort_unstable();
    json!({ "samples": v.len(), "p50_us": pct(&mut v, 0.50), "p90_us": pct(&mut v, 0.90), "p99_us": pct(&mut v, 0.99), "p999_us": pct(&mut v, 0.999), "max_us": v.last().copied().unwrap_or(0) })
}

async fn tls_stream(addr: &str, ca: &str) -> std::io::Result<Box<dyn Stream>> {
    use indimq::tls::rustls;
    static CFG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let cfg = CFG
        .get_or_init(|| {
            let mut roots = rustls::RootCertStore::empty();
            for c in indimq::tls::load_certs(std::path::Path::new(ca)).unwrap() {
                roots.add(c).unwrap();
            }
            #[allow(deprecated)]
            let p = Arc::new(rustls::crypto::ring::default_provider());
            Arc::new(
                rustls::ClientConfig::builder_with_provider(p)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            )
        })
        .clone();
    let tcp = tokio::net::TcpStream::connect(addr).await?;
    tcp.set_nodelay(true)?;
    let s = tokio_rustls::TlsConnector::from(cfg).connect(rustls::pki_types::ServerName::try_from("localhost").unwrap(), tcp).await?;
    Ok(Box::new(s))
}

fn opts(id: String, proto: u8) -> ConnectOptions {
    ConnectOptions { client_id: id, protocol: proto, keep_alive: 300, ..Default::default() }
}

/// Subscriber loop: count, record latency, ack QoS 1.
async fn sub_loop(mut c: Client, stop: Arc<AtomicBool>, count: Arc<AtomicU64>, lat: Arc<Mutex<Vec<u32>>>, sample_every: u64) {
    let mut local = Vec::with_capacity(1 << 16);
    let mut n = 0u64;
    let mut unflushed = 0;
    loop {
        match c.recv_timeout(Duration::from_millis(5)).await {
            Ok(Some(Packet::Publish(p))) => {
                n += 1;
                if n.is_multiple_of(sample_every) && p.payload.len() >= 8 {
                    let sent = u64::from_be_bytes(p.payload[..8].try_into().unwrap());
                    local.push(((now_ns().saturating_sub(sent)) / 1000) as u32);
                }
                if p.qos == QoS::AtLeastOnce {
                    c.queue(&Packet::PubAck(Ack::new(p.pkid)));
                    unflushed += 1;
                    if unflushed >= 32 {
                        let _ = c.flush().await;
                        unflushed = 0;
                    }
                }
                if n.is_multiple_of(4096) {
                    count.fetch_add(4096, Ordering::Relaxed);
                }
            }
            Ok(Some(_)) => {}
            Ok(None) => {
                let _ = c.flush().await;
                unflushed = 0;
                if stop.load(Ordering::Relaxed) {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    count.fetch_add(n % 4096, Ordering::Relaxed);
    lat.lock().unwrap().extend(local);
}

async fn throughput() -> serde_json::Value {
    let addr = arg("--addr", "127.0.0.1:1883");
    let pubs: usize = num("--pubs", "4");
    let subs: usize = num("--subs", "4");
    let size: usize = num::<usize>("--size", "64").max(8);
    let qos = QoS::from_u8(num("--qos", "0")).unwrap();
    let secs: f64 = num("--secs", "10");
    let rate: f64 = num("--rate", "0"); // total msg/s across publishers; 0 = max
    let proto: u8 = num("--proto", "4");
    let pid: u32 = num("--pid", "0");
    let unique = arg("--topics", "shared") == "unique";
    let stop = Arc::new(AtomicBool::new(false));
    let received = Arc::new(AtomicU64::new(0));
    let lat = Arc::new(Mutex::new(Vec::new()));
    let sample_every = if rate > 0.0 { 1 } else { 16 };
    let sub_addr = arg("--sub-addr", &addr);
    let mut subs_t = Vec::new();
    for i in 0..subs {
        let mut c = Client::connect(&sub_addr, opts(format!("lt-sub-{i}"), proto)).await.unwrap();
        let f = if unique { format!("lt/{i}/#") } else { "lt/#".into() };
        c.subscribe(&[(&f, qos)]).await.unwrap();
        subs_t.push(tokio::spawn(sub_loop(c, stop.clone(), received.clone(), lat.clone(), sample_every)));
    }
    if sub_addr != addr {
        // Let routes reach the publishers' node.
        tokio::time::sleep(Duration::from_millis(800)).await;
    }
    let sent = Arc::new(AtomicU64::new(0));
    let cpu0 = proc_stat(pid);
    let t0 = Instant::now();
    let mut pubs_t = Vec::new();
    for i in 0..pubs {
        let mut c = Client::connect(&addr, opts(format!("lt-pub-{i}"), proto)).await.unwrap();
        let stop = stop.clone();
        let per_pub = rate / pubs as f64;
        pubs_t.push(tokio::spawn(async move {
            let mut buf = BytesMut::with_capacity(size);
            let mut n = 0u64;
            let mut inflight = 0u32;
            let start = Instant::now();
            let mut k = 0usize;
            while !stop.load(Ordering::Relaxed) {
                // Fixed rate: send what is due; max rate: batches of 128.
                let batch = if per_pub > 0.0 {
                    let due = (start.elapsed().as_secs_f64() * per_pub) as u64;
                    if due <= n {
                        tokio::time::sleep(Duration::from_micros(500)).await;
                        continue;
                    }
                    (due - n).min(1024)
                } else {
                    128
                };
                for _ in 0..batch {
                    let topic = if unique { format!("lt/{}/d", k % subs.max(1)) } else { format!("lt/{i}") };
                    k += 1;
                    buf.clear();
                    buf.put_u64(now_ns());
                    buf.resize(size, b'x');
                    let p = c.publish_packet(&topic, Bytes::copy_from_slice(&buf), qos, false);
                    c.queue(&p);
                    n += 1;
                    if qos != QoS::AtMostOnce {
                        inflight += 1;
                    }
                }
                if c.flush().await.is_err() {
                    break;
                }
                // QoS 1: keep at most 256 unacked.
                while inflight >= 256 {
                    match c.recv().await {
                        Ok(Packet::PubAck(_)) => inflight -= 1,
                        Ok(_) => {}
                        Err(_) => return n,
                    }
                }
                if per_pub <= 0.0 {
                    tokio::task::yield_now().await;
                }
            }
            n
        }));
    }
    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
    stop.store(true, Ordering::Relaxed);
    let mut total_sent = 0;
    for t in pubs_t {
        total_sent += t.await.unwrap();
    }
    let elapsed = t0.elapsed().as_secs_f64();
    sent.store(total_sent, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let cpu1 = proc_stat(pid);
    for t in subs_t {
        let _ = t.await;
    }
    let got = received.load(Ordering::Relaxed);
    let fanout = if unique { 1 } else { subs };
    let expected = total_sent * fanout as u64;
    let cpu = match (cpu0, cpu1) {
        (Some(a), Some(b)) => json!({ "cores_used": ((b.0 - a.0) as f64 / 100.0) / (elapsed + 1.5), "rss_kb": b.1 }),
        _ => json!(null),
    };
    json!({
        "scenario": "throughput", "proto": proto, "qos": qos as u8, "size": size, "pubs": pubs, "subs": subs, "topics": if unique {"unique"} else {"shared"},
        "target_rate": rate, "secs": elapsed,
        "published": total_sent, "publish_rate": total_sent as f64 / elapsed,
        "delivered": got, "expected": expected, "delivery_rate": got as f64 / elapsed, "loss_pct": if expected > 0 { 100.0 * (expected.saturating_sub(got)) as f64 / expected as f64 } else { 0.0 },
        "latency": latency_json(std::mem::take(&mut lat.lock().unwrap())),
        "broker": cpu,
    })
}

async fn conns() -> serde_json::Value {
    let addr = arg("--addr", "127.0.0.1:1883");
    let n: usize = num("--n", "10000");
    let rate: f64 = num("--rate", "2000");
    let pid: u32 = num("--pid", "0");
    let proto: u8 = num("--proto", "4");
    let ca = arg("--tls-ca", "");
    let user = arg("--user", "");
    let pass = arg("--pass", "");
    let before = proc_stat(pid);
    let lat = Arc::new(Mutex::new(Vec::<u32>::new()));
    let fails = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(n);
    let conc = Arc::new(tokio::sync::Semaphore::new(512));
    for i in 0..n {
        // Pace connection attempts at `rate` per second.
        let due = Duration::from_secs_f64(i as f64 / rate);
        if let Some(w) = due.checked_sub(t0.elapsed()) {
            tokio::time::sleep(w).await;
        }
        let (addr, ca, lat, fails, conc) = (addr.clone(), ca.clone(), lat.clone(), fails.clone(), conc.clone());
        let mut o = opts(format!("dev-{i}"), proto);
        if !user.is_empty() {
            o.username = Some(user.replace("{i}", &i.to_string()));
            o.password = Some(pass.clone());
        }
        handles.push(tokio::spawn(async move {
            let _p = conc.acquire().await.unwrap();
            let s = Instant::now();
            let c = if ca.is_empty() {
                Client::connect(&addr, o).await
            } else {
                match tls_stream(&addr, &ca).await {
                    Ok(st) => Client::connect_stream(st, o).await,
                    Err(e) => Err(e),
                }
            };
            match c {
                Ok(mut c) => {
                    let f1 = format!("dev/{i}/cmd");
                    if c.subscribe(&[(&f1, QoS::AtLeastOnce), ("broadcast/all", QoS::AtMostOnce)]).await.is_err() {
                        fails.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    lat.lock().unwrap().push(s.elapsed().as_micros() as u32);
                    Some(c)
                }
                Err(_) => {
                    fails.fetch_add(1, Ordering::Relaxed);
                    None
                }
            }
        }));
    }
    let mut clients = Vec::with_capacity(n);
    for h in handles {
        if let Some(c) = h.await.unwrap() {
            clients.push(c);
        }
    }
    let connect_secs = t0.elapsed().as_secs_f64();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = proc_stat(pid);
    // Idle CPU over 5 s with everything connected.
    let idle0 = proc_stat(pid);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let idle1 = proc_stat(pid);
    // Broadcast fan-out: one message to every connected client.
    let mut bo = opts("lt-broadcaster".into(), proto);
    if !user.is_empty() {
        bo.username = Some(user.replace("{i}", "0"));
        bo.password = Some(pass.clone());
    }
    let mut p = if ca.is_empty() {
        Client::connect(&addr, bo).await.unwrap()
    } else {
        Client::connect_stream(tls_stream(&addr, &ca).await.unwrap(), bo).await.unwrap()
    };
    let connected = clients.len();
    let recv_lat = Arc::new(Mutex::new(Vec::with_capacity(connected)));
    let mut waiters = Vec::new();
    for mut c in clients.drain(..) {
        let recv_lat = recv_lat.clone();
        waiters.push(tokio::spawn(async move {
            if let Ok(Some(Packet::Publish(m))) = c.recv_timeout(Duration::from_secs(30)).await {
                let sent = u64::from_be_bytes(m.payload[..8].try_into().unwrap());
                recv_lat.lock().unwrap().push(((now_ns() - sent) / 1000) as u32);
            }
            c
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut b = BytesMut::new();
    b.put_u64(now_ns());
    b.resize(64, b'x');
    p.publish("broadcast/all", b.freeze(), QoS::AtMostOnce, false).await.unwrap();
    for w in waiters {
        clients.push(w.await.unwrap());
    }
    let fan = latency_json(std::mem::take(&mut recv_lat.lock().unwrap()));
    // Targeted commands: 1 message to each client's own topic.
    let cmd_lat = Arc::new(Mutex::new(Vec::with_capacity(connected)));
    let mut waiters = Vec::new();
    for mut c in clients.drain(..) {
        let cmd_lat = cmd_lat.clone();
        waiters.push(tokio::spawn(async move {
            if let Ok(Some(Packet::Publish(m))) = c.recv_timeout(Duration::from_secs(60)).await {
                let sent = u64::from_be_bytes(m.payload[..8].try_into().unwrap());
                cmd_lat.lock().unwrap().push(((now_ns() - sent) / 1000) as u32);
                if m.qos == QoS::AtLeastOnce {
                    let _ = c.send(&Packet::PubAck(Ack::new(m.pkid))).await;
                }
            }
            c
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let tc = Instant::now();
    for i in 0..n {
        let mut b = BytesMut::new();
        b.put_u64(now_ns());
        b.resize(64, b'x');
        let pk = p.publish_packet(&format!("dev/{i}/cmd"), b.freeze(), QoS::AtLeastOnce, false);
        p.queue(&pk);
        if i % 256 == 255 {
            p.flush().await.unwrap();
        }
    }
    p.flush().await.unwrap();
    for w in waiters {
        clients.push(w.await.unwrap());
    }
    let cmd_secs = tc.elapsed().as_secs_f64();
    let cmd = latency_json(std::mem::take(&mut cmd_lat.lock().unwrap()));
    let mem = match (before, after) {
        (Some(a), Some(b)) => json!({ "rss_before_kb": a.1, "rss_after_kb": b.1, "kb_per_connection": (b.1 as f64 - a.1 as f64) / connected.max(1) as f64 }),
        _ => json!(null),
    };
    let idle = match (idle0, idle1) {
        (Some(a), Some(b)) => json!((b.0 - a.0) as f64 / 100.0 / 5.0),
        _ => json!(null),
    };
    json!({
        "scenario": "conns", "proto": proto, "tls": !ca.is_empty(), "auth": !user.is_empty(), "requested": n, "connected": connected, "failed": fails.load(Ordering::Relaxed),
        "connect_secs": connect_secs, "connect_rate": connected as f64 / connect_secs,
        "connect_latency": latency_json(std::mem::take(&mut lat.lock().unwrap())),
        "memory": mem, "idle_cores": idle,
        "broadcast_fanout": fan,
        "targeted_commands": { "secs": cmd_secs, "rate": connected as f64 / cmd_secs, "latency": cmd },
    })
}

#[tokio::main]
async fn main() {
    EPOCH.get_or_init(Instant::now);
    let mode = std::env::args().nth(1).unwrap_or_default();
    let r = match mode.as_str() {
        "throughput" => throughput().await,
        "conns" => conns().await,
        _ => {
            eprintln!("usage: loadtest throughput|conns [options]");
            std::process::exit(2);
        }
    };
    println!("{r}");
}
