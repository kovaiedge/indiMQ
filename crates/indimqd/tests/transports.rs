//! Multiple listeners: TCP, TLS (incl. mutual TLS), WebSocket and secure
//! WebSocket on one broker.

mod common;

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::*;
use indimq::{tls::rustls, ws::WsStream, Broker, ClientInfo, Config, Hook, ListenerConfig};
use indimq_codec::QoS;
use indimq_connectors::client::{Client, ConnectOptions, Stream};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue};

struct Pki {
    dir: PathBuf,
    ca_der: CertificateDer<'static>,
    client_cert: CertificateDer<'static>,
    client_key: PrivateKeyDer<'static>,
}

/// Throwaway CA, server cert for localhost, and a client cert.
fn pki(tag: &str) -> Pki {
    let dir = std::env::temp_dir().join(format!("indimq-tls-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_p = CertificateParams::new(vec![]).unwrap();
    ca_p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_p.distinguished_name.push(DnType::CommonName, "IndiMQ test CA");
    let ca = ca_p.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::from_params(&ca_p, &ca_key);
    let srv_key = KeyPair::generate().unwrap();
    let srv = CertificateParams::new(vec!["localhost".into()]).unwrap().signed_by(&srv_key, &issuer).unwrap();
    let cli_key = KeyPair::generate().unwrap();
    let mut cli_p = CertificateParams::new(vec![]).unwrap();
    cli_p.distinguished_name.push(DnType::CommonName, "gateway-7");
    let cli = cli_p.signed_by(&cli_key, &issuer).unwrap();
    std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
    std::fs::write(dir.join("server.pem"), srv.pem()).unwrap();
    std::fs::write(dir.join("server.key"), srv_key.serialize_pem()).unwrap();
    Pki { dir, ca_der: ca.der().clone(), client_cert: cli.der().clone(), client_key: PrivateKeyDer::try_from(cli_key.serialize_der()).unwrap() }
}

#[allow(deprecated)]
fn client_tls(p: &Pki, with_cert: bool) -> tokio_rustls::TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(p.ca_der.clone()).unwrap();
    let b = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let cfg = if with_cert { b.with_client_auth_cert(vec![p.client_cert.clone()], p.client_key.clone_key()).unwrap() } else { b.with_no_client_auth() };
    tokio_rustls::TlsConnector::from(Arc::new(cfg))
}

async fn tls_stream(addr: &str, p: &Pki, with_cert: bool) -> std::io::Result<Box<dyn Stream>> {
    let tcp = TcpStream::connect(addr).await?;
    let s = client_tls(p, with_cert).connect(ServerName::try_from("localhost").unwrap(), tcp).await?;
    Ok(Box::new(s))
}

async fn ws_handshake<S: Stream + 'static>(s: S, url: &str) -> Box<dyn Stream> {
    let mut req = url.into_client_request().unwrap();
    req.headers_mut().insert("Sec-WebSocket-Protocol", HeaderValue::from_static("mqtt"));
    let (ws, resp) = tokio_tungstenite::client_async(req, s).await.unwrap();
    assert_eq!(resp.headers().get("Sec-WebSocket-Protocol").unwrap(), "mqtt");
    Box::new(WsStream::new(ws))
}

/// Records which listener each client connected through.
#[derive(Default, Clone)]
struct Seen(Arc<Mutex<Vec<(String, String)>>>);
impl Hook for Seen {
    fn name(&self) -> &str {
        "seen"
    }
    fn on_connected(&self, c: &ClientInfo) {
        self.0.lock().unwrap().push((c.client_id.to_string(), c.listener.to_string()));
    }
}

#[tokio::test]
async fn four_listeners_one_broker() {
    let p = pki("multi");
    let tls = indimq::tls::server_config(&p.dir.join("server.pem"), &p.dir.join("server.key"), None, false).unwrap();
    let any = "127.0.0.1:0".parse().unwrap();
    let seen = Seen::default();
    let cfg = Config {
        listeners: vec![
            ListenerConfig::tcp("plain", any),
            ListenerConfig::tls("secure", any, tls.clone()),
            ListenerConfig::ws("web", any, "/mqtt"),
            ListenerConfig::wss("web-secure", any, "/mqtt", tls),
        ],
        ..cfg()
    };
    let r = Broker::builder().config(cfg).hook(seen.clone()).build().start().await.unwrap();
    let a: Vec<String> = r.local_addrs.iter().map(|a| a.to_string()).collect();

    let mut tcp = Client::connect(&a[0], opts("c-tcp")).await.unwrap();
    let mut tls_c = Client::connect_stream(tls_stream(&a[1], &p, false).await.unwrap(), opts5("c-tls")).await.unwrap();
    let ws_s = ws_handshake(TcpStream::connect(&a[2]).await.unwrap(), &format!("ws://{}/mqtt", a[2])).await;
    let mut ws = Client::connect_stream(ws_s, opts("c-ws")).await.unwrap();
    let wss_tls = client_tls(&p, false).connect(ServerName::try_from("localhost").unwrap(), TcpStream::connect(&a[3]).await.unwrap()).await.unwrap();
    let mut wss =
        Client::connect_stream(ws_handshake(wss_tls, &format!("wss://localhost:{}/mqtt", r.local_addrs[3].port())).await, opts5("c-wss")).await.unwrap();

    for c in [&mut tcp, &mut tls_c, &mut ws, &mut wss] {
        c.subscribe(&[("all/#", QoS::AtLeastOnce)]).await.unwrap();
    }
    // Each client publishes; everyone receives everything.
    for (i, c) in [&mut tcp, &mut tls_c, &mut ws, &mut wss].into_iter().enumerate() {
        c.publish(&format!("all/{i}"), vec![b'z'; 10_000], QoS::AtLeastOnce, false).await.unwrap();
    }
    for c in [&mut tcp, &mut tls_c, &mut ws, &mut wss] {
        let mut topics: Vec<String> = Vec::new();
        for _ in 0..4 {
            let m = next(c).await;
            assert_eq!(m.payload.len(), 10_000);
            topics.push(m.topic.to_string());
        }
        topics.sort();
        assert_eq!(topics, ["all/0", "all/1", "all/2", "all/3"]);
    }
    let mut s = seen.0.lock().unwrap().clone();
    s.sort();
    assert_eq!(s, [("c-tcp".into(), "plain".into()), ("c-tls".into(), "secure".into()), ("c-ws".into(), "web".into()), ("c-wss".into(), "web-secure".into())]);
}

#[tokio::test]
async fn mutual_tls_requires_client_certificate() {
    let p = pki("mtls");
    let ca = p.dir.join("ca.pem");
    let tls = indimq::tls::server_config(&p.dir.join("server.pem"), &p.dir.join("server.key"), Some(&ca), true).unwrap();
    let cfg = Config { listeners: vec![ListenerConfig::tls("mtls", "127.0.0.1:0".parse().unwrap(), tls)], ..cfg() };
    let (_r, addr) = start(Broker::builder().config(cfg)).await;
    // With a client certificate: fine.
    let mut c = Client::connect_stream(tls_stream(&addr, &p, true).await.unwrap(), opts("with-cert")).await.unwrap();
    c.subscribe(&[("x", QoS::AtMostOnce)]).await.unwrap();
    // Without: the handshake (or the first read) fails.
    let r = async {
        let s = tls_stream(&addr, &p, false).await?;
        Client::connect_stream(s, opts("no-cert")).await
    }
    .await;
    assert!(r.is_err(), "connection without client cert must fail");
}

#[tokio::test]
async fn ws_rejects_wrong_path_and_per_listener_limit() {
    let any = "127.0.0.1:0".parse().unwrap();
    let mut limited = ListenerConfig::tcp("limited", any);
    limited.max_connections = Some(1);
    let cfg = Config { listeners: vec![ListenerConfig::ws("web", any, "/mqtt"), limited], ..cfg() };
    let r = Broker::builder().config(cfg).build().start().await.unwrap();
    let ws_addr = r.local_addrs[0].to_string();
    let mut req = format!("ws://{ws_addr}/other").into_client_request().unwrap();
    req.headers_mut().insert("Sec-WebSocket-Protocol", HeaderValue::from_static("mqtt"));
    assert!(tokio_tungstenite::client_async(req, TcpStream::connect(&ws_addr).await.unwrap()).await.is_err());

    let lim = r.local_addrs[1].to_string();
    let _first = Client::connect(&lim, opts("one")).await.unwrap();
    let second = tokio::time::timeout(Duration::from_secs(2), Client::connect(&lim, ConnectOptions { client_id: "two".into(), ..Default::default() })).await;
    assert!(!matches!(second, Ok(Ok(_))), "second connection should be refused by the listener limit");
}

// ---------------------------------------------------------------- PROXY protocol

type PeerLog = Vec<(String, Option<std::net::SocketAddr>)>;

/// Records each client's peer address as the broker sees it.
#[derive(Default, Clone)]
struct Peers(Arc<Mutex<PeerLog>>);
impl Hook for Peers {
    fn name(&self) -> &str {
        "peers"
    }
    fn on_connected(&self, c: &ClientInfo) {
        self.0.lock().unwrap().push((c.client_id.to_string(), c.peer));
    }
}

async fn proxied(addr: &str, header: &[u8], id: &str) -> std::io::Result<Client> {
    use tokio::io::AsyncWriteExt;
    let mut s = TcpStream::connect(addr).await?;
    s.write_all(header).await?;
    Client::connect_stream(Box::new(s), ConnectOptions { client_id: id.into(), ..Default::default() }).await
}

#[tokio::test]
async fn proxy_protocol_v1_v2_and_ip_bans() {
    let peers = Peers::default();
    let cfg = Config {
        listeners: vec![
            ListenerConfig::tcp("behind-lb", "127.0.0.1:0".parse().unwrap()).with_proxy_protocol(),
            ListenerConfig::tcp("direct", "127.0.0.1:0".parse().unwrap()),
        ],
        sys_interval: None,
        ..Default::default()
    };
    let r = Broker::builder().config(cfg).hook(peers.clone()).build().start().await.unwrap();
    let lb = r.local_addrs[0].to_string();
    let direct = r.local_addrs[1].to_string();

    let mut a = proxied(&lb, b"PROXY TCP4 203.0.113.9 10.0.0.1 40001 1883\r\n", "v1").await.unwrap();
    let mut v2 = vec![0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A, 0x21, 0x11, 0, 12];
    v2.extend_from_slice(&[198, 51, 100, 4, 10, 0, 0, 1, 0x9C, 0x41, 0x07, 0x5B]);
    let _b = proxied(&lb, &v2, "v2").await.unwrap();
    // A health check (LOCAL) keeps the proxy's own address.
    let local = [0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A, 0x20, 0x00, 0, 0];
    let _c = proxied(&lb, &local, "hc").await.unwrap();
    // Without a header the PROXY listener drops the connection.
    assert!(Client::connect(&lb, opts("nohdr")).await.is_err());
    {
        let seen = peers.0.lock().unwrap().clone();
        let peer = |id: &str| seen.iter().find(|(c, _)| c == id).unwrap().1.unwrap();
        assert_eq!(peer("v1"), "203.0.113.9:40001".parse().unwrap());
        assert_eq!(peer("v2"), "198.51.100.4:40001".parse().unwrap());
        assert!(peer("hc").ip().is_loopback());
    }
    // Bans use the real client address, not the load balancer's.
    r.handle.ban(indimq::BanTarget::Ip("203.0.113.9".parse().unwrap()), None, "test");
    match tokio::time::timeout(T, a.recv()).await.unwrap() {
        Ok(indimq_codec::Packet::Disconnect(_)) | Err(_) => {}
        other => panic!("banned client should be disconnected: {other:?}"),
    }
    assert!(proxied(&lb, b"PROXY TCP4 203.0.113.9 10.0.0.1 40002 1883\r\n", "again").await.is_err());
    proxied(&lb, b"PROXY TCP4 203.0.113.10 10.0.0.1 40002 1883\r\n", "neighbour").await.unwrap();
    connect(&direct, "direct-client").await;
}

// ---------------------------------------------------------------- Unix socket

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_listener() {
    let dir = std::env::temp_dir().join(format!("indimq-unix-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("mqtt.sock");
    // A stale socket file from a previous run is replaced.
    drop(std::os::unix::net::UnixListener::bind(&path));
    let mut unix = ListenerConfig::unix("ipc", &path);
    if let indimq::ListenerKind::Unix { mode, .. } = &mut unix.kind {
        *mode = Some(0o600);
    }
    let cfg = Config { listeners: vec![unix, ListenerConfig::tcp("tcp", "127.0.0.1:0".parse().unwrap())], sys_interval: None, ..Default::default() };
    let r = Broker::builder().config(cfg).build().start().await.unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let s = tokio::net::UnixStream::connect(&path).await.unwrap();
    let mut local = Client::connect_stream(Box::new(s), ConnectOptions { client_id: "ipc-app".into(), ..Default::default() }).await.unwrap();
    local.subscribe(&[("x/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut net = connect(&r.local_addrs[1].to_string(), "net").await;
    net.publish("x/1", "over tcp", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&next(&mut local).await.payload[..], b"over tcp");
    let listener = r.handle.clients().into_iter().find(|c| c.client_id == "ipc-app").unwrap().listener;
    assert_eq!(listener, "ipc");
}

// ---------------------------------------------------------------- QUIC

#[tokio::test]
async fn mqtt_over_quic() {
    let p = pki("quic");
    let tls = indimq::tls::server_config(&p.dir.join("server.pem"), &p.dir.join("server.key"), None, false).unwrap();
    let cfg = Config {
        listeners: vec![ListenerConfig::quic("quic", "127.0.0.1:0".parse().unwrap(), tls), ListenerConfig::tcp("tcp", "127.0.0.1:0".parse().unwrap())],
        sys_interval: None,
        ..Default::default()
    };
    let r = Broker::builder().config(cfg).build().start().await.unwrap();
    let quic_addr = r.local_addrs[0];
    assert_ne!(quic_addr.port(), 0);

    // QUIC client: trusts the test CA, ALPN "mqtt", one bidirectional stream.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(p.ca_der.clone()).unwrap();
    #[allow(deprecated)]
    let mut c = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    c.alpn_protocols = vec![b"mqtt".to_vec()];
    let qc = quinn::crypto::rustls::QuicClientConfig::try_from(c).unwrap();
    let mut ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    ep.set_default_client_config(quinn::ClientConfig::new(Arc::new(qc)));
    let conn = ep.connect(quic_addr, "localhost").unwrap().await.unwrap();
    let (send, recv) = conn.open_bi().await.unwrap();
    let mut q =
        Client::connect_stream(Box::new(tokio::io::join(recv, send)), ConnectOptions { client_id: "quic-dev".into(), protocol: 5, ..Default::default() })
            .await
            .unwrap();
    q.subscribe(&[("q/#", QoS::ExactlyOnce)]).await.unwrap();
    let mut t = connect(&r.local_addrs[1].to_string(), "tcp-side").await;
    t.publish("q/1", "via quic", QoS::ExactlyOnce, false).await.unwrap();
    let m = next(&mut q).await;
    assert_eq!((&m.payload[..], m.qos), (&b"via quic"[..], QoS::ExactlyOnce));
    q.publish("q/back", "from quic", QoS::AtLeastOnce, false).await.unwrap();
    t.subscribe(&[("reply", QoS::AtLeastOnce)]).await.unwrap();
    q.publish("reply", "pong", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&next(&mut t).await.payload[..], b"pong");
    let c = r.handle.clients().into_iter().find(|c| c.client_id == "quic-dev").unwrap();
    assert_eq!((c.listener.as_str(), c.protocol), ("quic", 5));
}
