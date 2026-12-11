//! Post-quantum TLS key exchange: `hybrid` prefers X25519MLKEM768 and still
//! serves classic clients; `pq_only` refuses them and allows TLS 1.3 only.
#![cfg(all(feature = "pq", feature = "quic"))]

mod common;

use std::sync::Arc;

use common::*;
use indimq::{
    tls::{self, rustls, KeyExchange},
    Broker, Config, ListenerConfig,
};
use indimq_connectors::client::Client;
use rcgen::{CertificateParams, KeyPair};
use rustls::{
    crypto::{aws_lc_rs, CryptoProvider},
    pki_types::{CertificateDer, ServerName},
    NamedGroup, ProtocolVersion,
};
use tokio::net::TcpStream;

struct Pki {
    dir: std::path::PathBuf,
    cert: CertificateDer<'static>,
}

fn pki() -> Pki {
    let dir = std::env::temp_dir().join(format!("indimq-pq-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["localhost".into()]).unwrap().self_signed(&key).unwrap();
    std::fs::write(dir.join("server.pem"), cert.pem()).unwrap();
    std::fs::write(dir.join("server.key"), key.serialize_pem()).unwrap();
    Pki { dir, cert: cert.der().clone() }
}

/// A client that offers only `groups`.
fn connector(p: &Pki, groups: Vec<&'static dyn rustls::crypto::SupportedKxGroup>) -> tokio_rustls::TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(p.cert.clone()).unwrap();
    let provider = CryptoProvider { kx_groups: groups, ..aws_lc_rs::default_provider() };
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tokio_rustls::TlsConnector::from(Arc::new(cfg))
}

async fn handshake(addr: &str, c: &tokio_rustls::TlsConnector) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    c.connect(ServerName::try_from("localhost").unwrap(), TcpStream::connect(addr).await?).await
}

async fn broker(p: &Pki) -> (indimq::Running, String) {
    let tls = tls::server_config(&p.dir.join("server.pem"), &p.dir.join("server.key"), None, false).unwrap();
    let cfg = Config { listeners: vec![ListenerConfig::tls("secure", "127.0.0.1:0".parse().unwrap(), tls)], ..cfg() };
    let r = Broker::builder().config(cfg).build().start().await.unwrap();
    let a = r.local_addrs[0].to_string();
    (r, a)
}

#[tokio::test]
async fn hybrid_and_pq_only_key_exchange() {
    let p = pki();
    let g = aws_lc_rs::kx_group::X25519MLKEM768;
    let classic = vec![aws_lc_rs::kx_group::X25519, aws_lc_rs::kx_group::SECP256R1];

    // hybrid: a post-quantum client gets X25519MLKEM768, a classic one X25519.
    tls::set_key_exchange(KeyExchange::Hybrid).unwrap();
    let (_h, addr) = broker(&p).await;
    let s = handshake(&addr, &connector(&p, vec![g, aws_lc_rs::kx_group::X25519])).await.unwrap();
    assert_eq!(s.get_ref().1.negotiated_key_exchange_group().map(|k| k.name()), Some(NamedGroup::X25519MLKEM768));
    let c = Client::connect_stream(Box::new(s), opts("pq-client")).await.unwrap();
    c.disconnect().await.unwrap();
    let s = handshake(&addr, &connector(&p, classic.clone())).await.unwrap();
    assert_eq!(s.get_ref().1.negotiated_key_exchange_group().map(|k| k.name()), Some(NamedGroup::X25519));

    // pq_only: classic clients are refused, post-quantum ones get TLS 1.3 with ML-KEM.
    tls::set_key_exchange(KeyExchange::PqOnly).unwrap();
    let (_q, addr) = broker(&p).await;
    assert!(handshake(&addr, &connector(&p, classic)).await.is_err(), "classic client must be refused");
    let s = handshake(&addr, &connector(&p, vec![g])).await.unwrap();
    assert_eq!(s.get_ref().1.protocol_version(), Some(ProtocolVersion::TLSv1_3));
    assert_eq!(s.get_ref().1.negotiated_key_exchange_group().map(|k| k.name()), Some(NamedGroup::X25519MLKEM768));

    // QUIC under pq_only: a post-quantum client connects (its ClientHello spans several packets).
    let qtls = tls::server_config(&p.dir.join("server.pem"), &p.dir.join("server.key"), None, false).unwrap();
    let cfg = Config { listeners: vec![ListenerConfig::quic("quic", "127.0.0.1:0".parse().unwrap(), qtls)], ..cfg() };
    let r = Broker::builder().config(cfg).build().start().await.unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(p.cert.clone()).unwrap();
    let mut c = rustls::ClientConfig::builder_with_provider(Arc::new(CryptoProvider { kx_groups: vec![g], ..aws_lc_rs::default_provider() }))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    c.alpn_protocols = vec![b"mqtt".to_vec()];
    let mut ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    ep.set_default_client_config(quinn::ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(c).unwrap())));
    let conn = ep.connect(r.local_addrs[0], "localhost").unwrap().await.unwrap();
    let (send, recv) = conn.open_bi().await.unwrap();
    Client::connect_stream(Box::new(tokio::io::join(recv, send)), opts("pq-quic")).await.unwrap();

    tls::set_key_exchange(KeyExchange::Classic).unwrap();
    let _ = std::fs::remove_dir_all(&p.dir);
}
