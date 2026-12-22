//! TLS for the HTTP side: MCP over HTTPS (optionally with client
//! certificates) and webhooks to https:// endpoints.

mod common;

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use common::*;
use indimq::Broker;
use indimq_codec::QoS;
use indimq_connectors::{ConnectorConfig, Outgoing};
use indimq_http::{client_tls, request, Connector, HttpServer, Response};
use indimq_mcp::{McpConfig, McpPlugin};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
use serde_json::{json, Value};

const TOKEN: &str = "0123456789abcdef-https";

/// (topic header, body) of each webhook request.
type Received = Vec<(String, Vec<u8>)>;

/// CA, server cert for localhost/127.0.0.1, client cert; PEM files in a temp dir.
fn pki(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("indimq-https-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_p = CertificateParams::new(vec![]).unwrap();
    ca_p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_p.distinguished_name.push(DnType::CommonName, "IndiMQ https test CA");
    let ca = ca_p.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::from_params(&ca_p, &ca_key);
    let srv_key = KeyPair::generate().unwrap();
    let srv = CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap().signed_by(&srv_key, &issuer).unwrap();
    let cli_key = KeyPair::generate().unwrap();
    let mut cli_p = CertificateParams::new(vec![]).unwrap();
    cli_p.distinguished_name.push(DnType::CommonName, "agent");
    let cli = cli_p.signed_by(&cli_key, &issuer).unwrap();
    for (n, v) in [
        ("ca.pem", ca.pem()),
        ("server.pem", srv.pem()),
        ("server.key", srv_key.serialize_pem()),
        ("client.pem", cli.pem()),
        ("client.key", cli_key.serialize_pem()),
    ] {
        std::fs::write(dir.join(n), v).unwrap();
    }
    dir
}

fn rpc(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})).unwrap()
}

#[tokio::test]
async fn mcp_over_https() {
    let d = pki("mcp");
    let mcp = McpPlugin::new(McpConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        token: TOKEN.into(),
        cert: Some(d.join("server.pem")),
        key: Some(d.join("server.key")),
        ..Default::default()
    })
    .unwrap();
    let h = mcp.handle();
    let (_b, _addr) = start(Broker::builder().config(cfg()).hook(mcp)).await;
    let url = format!("https://localhost:{}/mcp", h.local_addr().unwrap().port());
    let trusting = Connector::new(Some(client_tls(Some(&d.join("ca.pem")), None).unwrap())).unwrap();
    let auth = format!("Bearer {TOKEN}");
    let (st, body) =
        request(&trusting, "POST", &url, &[("Authorization", &auth)], &rpc("tools/call", json!({"name": "broker_stats", "arguments": {}}))).await.unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    let v: Value = serde_json::from_slice(&body).unwrap();
    assert!(v["result"]["structuredContent"]["uptime_secs"].is_u64());
    // The default trust store does not know our private CA.
    assert!(indimq_http::post(&url, &[("Authorization", &auth)], b"{}").await.is_err());
    // Plain HTTP to the TLS port fails.
    assert!(indimq_http::post(&url.replace("https", "http"), &[], b"{}").await.is_err());
}

#[tokio::test]
async fn mcp_with_required_client_certificate() {
    let d = pki("mtls");
    let mcp = McpPlugin::new(McpConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        token: TOKEN.into(),
        cert: Some(d.join("server.pem")),
        key: Some(d.join("server.key")),
        client_ca: Some(d.join("ca.pem")),
        ..Default::default()
    })
    .unwrap();
    let h = mcp.handle();
    let (_b, _addr) = start(Broker::builder().config(cfg()).hook(mcp)).await;
    let url = format!("https://127.0.0.1:{}/mcp", h.local_addr().unwrap().port());
    let auth = format!("Bearer {TOKEN}");
    let no_cert = Connector::new(Some(client_tls(Some(&d.join("ca.pem")), None).unwrap())).unwrap();
    let r = request(&no_cert, "POST", &url, &[("Authorization", &auth)], &rpc("ping", json!({}))).await;
    assert!(r.is_err() || r.unwrap().0 != 200, "a client without a certificate must be refused");
    let with_cert = Connector::new(Some(client_tls(Some(&d.join("ca.pem")), Some((&d.join("client.pem"), &d.join("client.key")))).unwrap())).unwrap();
    let (st, _) = request(&with_cert, "POST", &url, &[("Authorization", &auth)], &rpc("ping", json!({}))).await.unwrap();
    assert_eq!(st, 200);
    // The bearer token is still required with a certificate.
    let (st, _) = request(&with_cert, "POST", &url, &[], &rpc("ping", json!({}))).await.unwrap();
    assert_eq!(st, 401);
}

#[tokio::test]
async fn mcp_config_errors() {
    let half = McpConfig { token: TOKEN.into(), cert: Some("/x.pem".into()), ..Default::default() };
    assert!(McpPlugin::new(half).err().unwrap().contains("both cert and key"));
    let ca_only = McpConfig { token: TOKEN.into(), client_ca: Some("/ca.pem".into()), ..Default::default() };
    assert!(McpPlugin::new(ca_only).is_err());
}

#[tokio::test]
async fn webhook_to_https_endpoint() {
    let d = pki("hook");
    // An HTTPS receiver that requires a client certificate.
    let tls = indimq_http::server_tls(&d.join("server.pem"), &d.join("server.key"), Some(&d.join("ca.pem")), true).unwrap();
    let srv = HttpServer::bind("127.0.0.1:0".parse().unwrap(), Some(tls)).await.unwrap();
    let port = srv.local_addr().unwrap().port();
    let got: Arc<Mutex<Received>> = Arc::default();
    let g = got.clone();
    tokio::spawn(srv.serve(move |req| {
        let g = g.clone();
        async move {
            g.lock().unwrap().push((req.header("x-mqtt-topic").unwrap_or("").to_string(), req.body));
            Response::empty(204)
        }
    }));
    let conf = format!(
        "name = \"hook\"\ntype = \"webhook\"\nurl = \"https://localhost:{port}/ingest\"\nca_file = \"{}\"\nclient_cert = \"{}\"\nclient_key = \"{}\"",
        d.join("ca.pem").display(),
        d.join("client.pem").display(),
        d.join("client.key").display()
    );
    let c: ConnectorConfig = toml::from_str(&conf).unwrap();
    let hooks = indimq_connectors::start_all(vec![c]).unwrap();
    let hook = hooks["hook"].clone();
    for i in 0..3 {
        assert!(hook.send(Outgoing {
            topic: format!("plant/{i}"),
            payload: Bytes::from(format!("{{\"v\":{i}}}")),
            qos: QoS::AtLeastOnce,
            retain: false,
            props: None
        }));
    }
    // The receiver records a request before the connector reads the response and
    // counts it as sent, so wait for both.
    let sent = || hook.stats.sent.load(std::sync::atomic::Ordering::Relaxed);
    let deadline = std::time::Instant::now() + T;
    while (got.lock().unwrap().len() < 3 || sent() < 3) && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let got = got.lock().unwrap().clone();
    assert_eq!(got.len(), 3, "delivered over one kept-alive TLS connection");
    assert_eq!(got[2], ("plant/2".to_string(), b"{\"v\":2}".to_vec()));
    assert_eq!(sent(), 3);

    // Misconfiguration is caught at startup.
    let bad: ConnectorConfig = toml::from_str("name = \"b\"\ntype = \"webhook\"\nurl = \"http://x/\"\nca_file = \"/ca.pem\"").unwrap();
    assert!(indimq_connectors::start_all(vec![bad]).is_err());
}
