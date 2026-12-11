//! Web dashboard: login, roles, CSRF protection and the REST API against a
//! live broker.

mod common;

use std::{net::SocketAddr, time::Duration};

use common::*;
use indimq::Broker;
use indimq_auth::{AuthConfig, AuthPlugin};
use indimq_codec::QoS;
use indimq_dashboard::{ApiToken, DashboardConfig, DashboardPlugin, DashboardUser, Role};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const TOKEN: &str = "ci-token-0123456789abcdef";

struct Resp {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Resp {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }
    fn header(&self, k: &str) -> Option<&str> {
        self.headers.iter().find(|(h, _)| h.eq_ignore_ascii_case(k)).map(|(_, v)| v.as_str())
    }
}

/// Minimal raw HTTP client (keeps response headers, unlike indimq_http::request).
async fn http(addr: SocketAddr, method: &str, path: &str, headers: &[(&str, &str)], body: Option<Value>) -> Resp {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let b = body.map(|v| v.to_string()).unwrap_or_default();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n", b.len());
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(&b);
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), s.read_to_end(&mut out)).await.unwrap().unwrap();
    let he = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let head = String::from_utf8_lossy(&out[..he]).to_string();
    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap().split(' ').nth(1).unwrap().parse().unwrap();
    let headers = lines.filter_map(|l| l.split_once(':')).map(|(k, v)| (k.trim().to_string(), v.trim().to_string())).collect();
    Resp { status, headers, body: out[he..].to_vec() }
}

struct Session {
    addr: SocketAddr,
    cookie: String,
}

impl Session {
    async fn login(addr: SocketAddr, user: &str, pw: &str) -> Session {
        let r = http(addr, "POST", "/api/login", &[("X-Requested-With", "indimq")], Some(json!({"username": user, "password": pw}))).await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        let c = r.header("set-cookie").unwrap();
        assert!(c.contains("HttpOnly") && c.contains("SameSite=Strict"), "{c}");
        Session { addr, cookie: c.split(';').next().unwrap().to_string() }
    }
    async fn get(&self, path: &str) -> Resp {
        http(self.addr, "GET", path, &[("Cookie", &self.cookie)], None).await
    }
    async fn send(&self, method: &str, path: &str, body: Option<Value>) -> Resp {
        http(self.addr, method, path, &[("Cookie", &self.cookie), ("X-Requested-With", "indimq")], body).await
    }
}

fn users() -> Vec<DashboardUser> {
    vec![
        DashboardUser { username: "admin".into(), password_hash: None, password: Some("admin-pass-1".into()), role: Role::Admin },
        DashboardUser { username: "watch".into(), password_hash: None, password: Some("viewer-pass-1".into()), role: Role::Viewer },
    ]
}

async fn setup() -> (indimq::Running, String, SocketAddr) {
    let dash = DashboardPlugin::new(DashboardConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        users: users(),
        api_tokens: vec![ApiToken { name: "ci".into(), token: Some(TOKEN.into()), token_sha256: None, role: Role::Admin }],
        sample_secs: 1,
        ..Default::default()
    })
    .unwrap();
    let device = indimq_auth::User {
        username: "device".into(),
        password: Some("pw".into()),
        password_hash: None,
        password_sha256: None,
        salt: String::new(),
        superuser: false,
    };
    let auth = AuthPlugin::new(AuthConfig { users: vec![device], acl_default: indimq_auth::Permission::Allow, ..Default::default() }).unwrap();
    let dash = dash.with_auth(auth.store());
    let d = dash.local_addr();
    let (r, a) = start(Broker::builder().config(cfg()).hook(auth).hook(dash)).await;
    (r, a, d)
}

#[tokio::test]
async fn ui_login_and_security_rules() {
    let (_b, _addr, d) = setup().await;
    let ui = http(d, "GET", "/", &[], None).await;
    assert_eq!(ui.status, 200);
    assert!(String::from_utf8_lossy(&ui.body).contains("IndiMQ dashboard"));
    let csp = ui.header("content-security-policy").unwrap();
    assert!(csp.contains("frame-ancestors 'none'") && csp.contains("connect-src 'self'"));
    assert_eq!(ui.header("x-frame-options"), Some("DENY"));

    assert_eq!(http(d, "GET", "/api/overview", &[], None).await.status, 401);
    // Login needs the CSRF header too.
    assert_eq!(http(d, "POST", "/api/login", &[], Some(json!({"username": "admin", "password": "admin-pass-1"}))).await.status, 403);
    let bad = http(d, "POST", "/api/login", &[("X-Requested-With", "indimq")], Some(json!({"username": "admin", "password": "nope"}))).await;
    assert_eq!(bad.status, 401);
    let s = Session::login(d, "admin", "admin-pass-1").await;
    assert_eq!(s.get("/api/me").await.json()["role"], "admin");
    // A cookie-authenticated write without the header is refused (CSRF).
    let r = http(d, "POST", "/api/publish", &[("Cookie", &s.cookie)], Some(json!({"topic": "a", "payload": "x"}))).await;
    assert_eq!(r.status, 403);
    // Viewer: read yes, write no.
    let v = Session::login(d, "watch", "viewer-pass-1").await;
    assert_eq!(v.get("/api/overview").await.status, 200);
    assert_eq!(v.send("POST", "/api/publish", Some(json!({"topic": "a", "payload": "x"}))).await.status, 403);
    // API token: no cookie or CSRF header needed.
    let r = http(d, "POST", "/api/publish", &[("Authorization", &format!("Bearer {TOKEN}"))], Some(json!({"topic": "t", "payload": "x"}))).await;
    assert_eq!(r.status, 200);
    assert_eq!(http(d, "GET", "/api/me", &[("Authorization", "Bearer wrong-token-0000000000000")], None).await.status, 401);
    // Logout ends the session.
    assert_eq!(s.send("POST", "/api/logout", None).await.status, 204);
    assert_eq!(s.get("/api/me").await.status, 401);
}

#[tokio::test]
async fn failed_logins_are_throttled() {
    let (_b, _addr, d) = setup().await;
    for _ in 0..10 {
        let r = http(d, "POST", "/api/login", &[("X-Requested-With", "indimq")], Some(json!({"username": "admin", "password": "x"}))).await;
        assert_eq!(r.status, 401);
    }
    let r = http(d, "POST", "/api/login", &[("X-Requested-With", "indimq")], Some(json!({"username": "admin", "password": "admin-pass-1"}))).await;
    assert_eq!(r.status, 429, "even the right password waits");
}

#[tokio::test]
async fn api_against_live_broker() {
    let (_b, addr, d) = setup().await;
    let s = Session::login(d, "admin", "admin-pass-1").await;
    let mut dev = Client::connect(&addr, ConnectOptions { username: Some("device".into()), password: Some("pw".into()), ..opts5("plc-line1") }).await.unwrap();
    dev.subscribe(&[("cmd/line1/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect(&addr, "publisher").await;
    p.publish("plant/line1/status", "{\"state\":\"running\"}", QoS::AtLeastOnce, true).await.unwrap();
    p.publish("plant/bin", vec![0u8, 159, 146, 150], QoS::AtMostOnce, true).await.unwrap();

    let o = s.get("/api/overview").await.json();
    assert_eq!(o["stats"]["connected"], 2);
    assert_eq!(o["listeners"][0]["scheme"], "mqtt");
    assert_eq!(o["listeners"][0]["connections"], 2);
    assert_eq!(o["features"]["acl"], true);

    let c = s.get("/api/clients?q=plc").await.json();
    assert_eq!(c["total"], 1);
    assert_eq!(c["items"][0]["username"], "device");
    assert_eq!(c["items"][0]["subscriptions"][0], "cmd/line1/#");
    assert!(c["items"][0]["peer"].as_str().unwrap().starts_with("127.0.0.1:"));
    let subs = s.get("/api/subscriptions?q=cmd").await.json();
    assert_eq!(subs["items"][0]["client_id"], "plc-line1");

    let r = s.get("/api/retained?filter=plant/%23").await.json();
    assert_eq!(r["items"].as_array().unwrap().len(), 2);
    assert_eq!(r["items"][1]["payload"], "{\"state\":\"running\"}");
    assert_eq!(r["items"][0]["encoding"], "base64", "binary payloads come back base64");
    assert_eq!(s.get("/api/retained?filter=a/%23/b").await.status, 400);
    assert_eq!(s.send("DELETE", "/api/retained?topic=plant%2Fbin", None).await.status, 200);
    assert_eq!(s.get("/api/retained?filter=%23").await.json()["items"].as_array().unwrap().len(), 1);

    // Publish from the dashboard reaches MQTT subscribers.
    assert_eq!(s.send("POST", "/api/publish", Some(json!({"topic": "cmd/line1/start", "payload": "go", "qos": 1}))).await.status, 200);
    let m = next(&mut dev).await;
    assert_eq!((&*m.topic, &m.payload[..]), ("cmd/line1/start", &b"go"[..]));
    assert_eq!(s.send("POST", "/api/publish", Some(json!({"topic": "bad/#", "payload": ""}))).await.status, 400);

    // Live sampling sees messages published during the window.
    let live = {
        let a = d;
        let c = s.cookie.clone();
        tokio::spawn(async move { http(a, "GET", "/api/live?filter=plant/%2B/temp&ms=1500", &[("Cookie", &c)], None).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    p.publish("plant/l2/temp", "21.5", QoS::AtMostOnce, false).await.unwrap();
    let got = live.await.unwrap().json();
    assert_eq!(got["items"][0]["topic"], "plant/l2/temp");

    // Bans and kick.
    assert_eq!(s.send("POST", "/api/bans", Some(json!({"kind": "client_id", "value": "plc-line1", "seconds": 60}))).await.status, 200);
    assert_eq!(s.get("/api/bans").await.json()["items"][0]["target"], "client_id:plc-line1");
    assert!(Client::connect(&addr, opts5("plc-line1")).await.is_err());
    assert_eq!(s.send("DELETE", "/api/bans?kind=client_id&value=plc-line1", None).await.status, 200);
    assert_eq!(s.send("POST", "/api/bans", Some(json!({"kind": "ip", "value": "nope"}))).await.status, 400);
    let _kick = connect(&addr, "kickme").await;
    assert_eq!(s.send("DELETE", "/api/clients/kickme", None).await.status, 200);
    assert_eq!(s.send("DELETE", "/api/clients/kickme", None).await.status, 404);

    // ACL rules: add, list, remove.
    let r =
        s.send("POST", "/api/acl/rules", Some(json!({"id": "dash-deny", "permission": "deny", "action": "publish", "topic": "locked/#", "position": 0}))).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(s.get("/api/acl").await.json()["rules"][0]["id"], "dash-deny");
    assert_eq!(s.send("DELETE", "/api/acl/rules/dash-deny", None).await.status, 200);

    assert_eq!(s.get("/api/cluster").await.json()["peers"], json!([]));
    assert_eq!(s.get("/api/sparkplug").await.status, 404);
    // Metrics history fills at sample_secs.
    tokio::time::sleep(Duration::from_millis(2300)).await;
    let mt = s.get("/api/metrics?range=1h").await.json();
    assert!(!mt["points"].as_array().unwrap().is_empty(), "{mt}");
    assert!(mt["points"][0]["msgs_in"].is_number());
    assert_eq!(mt["tier"], "raw");
    assert_eq!(s.get("/api/metrics?range=30d").await.json()["tier"], "5m");
    assert_eq!(s.get("/api/metrics?range=soon").await.status, 400);
}

/// Authentication users, client detail metrics, and listener / cluster edits
/// applied to the running broker and saved to the runtime file.
#[tokio::test]
async fn edit_users_listeners_and_cluster() {
    let dir = std::env::temp_dir().join(format!("indimq-dash-rt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let rt_path = dir.join("runtime.json");
    let spec = indimq_config::ListenerSpec { name: Some("tcp".into()), bind: "127.0.0.1:0".parse().unwrap(), ..Default::default() };
    let rt = indimq_config::Runtime::new(Some(rt_path.clone()), vec![spec], None);
    let auth = AuthPlugin::new(AuthConfig { acl_default: indimq_auth::Permission::Allow, ..Default::default() }).unwrap();
    let dash = DashboardPlugin::new(DashboardConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        users: users(),
        metrics_path: Some(dir.join("metrics.redb")),
        sample_secs: 1,
        ..Default::default()
    })
    .unwrap()
    .with_auth(auth.store())
    .with_runtime(rt.clone());
    let d = dash.local_addr();
    let (_b, addr) = start(Broker::builder().config(cfg()).hook(auth).hook(dash)).await;
    let s = Session::login(d, "admin", "admin-pass-1").await;

    // Users.
    assert_eq!(s.send("POST", "/api/auth/users", Some(json!({"username": "line1", "password": "short"}))).await.status, 400);
    assert_eq!(s.send("POST", "/api/auth/users", Some(json!({"username": "line1", "password": "line1-pass-1"}))).await.status, 200);
    let mut c =
        Client::connect(&addr, ConnectOptions { username: Some("line1".into()), password: Some("line1-pass-1".into()), ..opts5("plc-7") }).await.unwrap();
    assert_eq!(s.send("PATCH", "/api/auth/users/line1", Some(json!({"superuser": true}))).await.status, 200);
    let u = s.get("/api/auth/users").await.json();
    assert_eq!(u["items"][0], json!({"username": "line1", "superuser": true}));
    assert_eq!(s.send("PATCH", "/api/auth/users/ghost", Some(json!({"superuser": true}))).await.status, 404);
    let v = Session::login(d, "watch", "viewer-pass-1").await;
    assert_eq!(v.send("POST", "/api/auth/users", Some(json!({"username": "x", "password": "xxxxxxxxxx"}))).await.status, 403);

    // Client detail, EMQX style.
    c.subscribe(&[("plant/#", QoS::AtLeastOnce)]).await.unwrap();
    for _ in 0..3 {
        c.publish("plant/a", "x", QoS::AtLeastOnce, false).await.unwrap();
        next(&mut c).await;
    }
    let cd = s.get("/api/clients/plc-7").await.json();
    assert_eq!(cd["msgs_in"], 3);
    assert_eq!(cd["msgs_out"], 3);
    assert!(cd["bytes_in"].as_u64().unwrap() > 0);
    assert!(cd["connected_at"].as_u64().unwrap() > 0);
    assert!(cd["keep_alive"].as_u64().unwrap() > 0);
    assert_eq!(cd["subscription_details"][0]["filter"], "plant/#");
    assert_eq!(cd["subscription_details"][0]["qos"], 1);
    assert_eq!(s.get("/api/clients/nobody").await.status, 404);
    let list = s.get("/api/clients").await.json();
    assert_eq!(list["items"][0]["msgs_in"], 3);

    // Deleting the user disconnects it.
    assert_eq!(s.send("DELETE", "/api/auth/users/line1", None).await.status, 200);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let gone = s.get("/api/clients/plc-7").await;
    assert!(gone.status == 404 || gone.json()["connected"] == false, "session ended with the connection");

    // Listeners: add, edit, delete, at runtime.
    let l = s.get("/api/listeners").await.json();
    assert_eq!(l["editable"], true);
    assert_eq!(l["specs"][0]["name"], "tcp");
    let r = s.send("POST", "/api/listeners", Some(json!({"name": "extra", "bind": "127.0.0.1:0"}))).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let a1 = r.json()["address"].as_str().unwrap().to_string();
    connect(&a1, "via-extra").await;
    // Disable keeps it defined but stops it; enable starts it again.
    assert_eq!(s.send("POST", "/api/listeners/extra/disable?disconnect=1", None).await.status, 200);
    assert!(Client::connect(&a1, opts("off")).await.is_err(), "disabled listener refuses connections");
    let l = s.get("/api/listeners").await.json();
    let spec = l["specs"].as_array().unwrap().iter().find(|x| x["name"] == "extra").unwrap().clone();
    assert_eq!(spec["enabled"], false);
    assert_eq!(spec["running"], false);
    let r = s.send("POST", "/api/listeners/extra/enable", None).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let a1 = r.json()["address"].as_str().unwrap().to_string();
    connect(&a1, "back-on").await;
    assert_eq!(s.send("POST", "/api/listeners", Some(json!({"name": "extra", "bind": "127.0.0.1:0"}))).await.status, 400, "duplicate name");
    assert_eq!(s.send("POST", "/api/listeners", Some(json!({"name": "t", "type": "tls"}))).await.status, 400, "tls needs a cert");
    assert_eq!(s.send("POST", "/api/listeners", Some(json!({"name": "x", "bogus": 1}))).await.status, 400);
    let r = s.send("PUT", "/api/listeners/extra", Some(json!({"name": "extra", "bind": "127.0.0.1:0", "type": "ws", "max_connections": 5}))).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let saved: Value = serde_json::from_slice(&std::fs::read(&rt_path).unwrap()).unwrap();
    assert_eq!(saved["listeners"][1]["type"], "ws");
    let live = s.get("/api/listeners").await.json();
    assert!(live["items"].as_array().unwrap().iter().any(|x| x["name"] == "extra" && x["scheme"] == "ws"));
    assert_eq!(s.send("DELETE", "/api/listeners/extra?disconnect=1", None).await.status, 200);
    assert_eq!(s.send("DELETE", "/api/listeners/extra", None).await.status, 404);
    assert!(Client::connect(&a1, opts("late")).await.is_err(), "removed listener refuses connections");

    // Cluster: off here; settings are saved for the next start.
    let cl = s.get("/api/cluster").await.json();
    assert_eq!(cl["running"], false);
    assert_eq!(s.send("POST", "/api/cluster/peers", Some(json!({"address": "10.0.0.2:7883"}))).await.status, 400);
    assert_eq!(s.send("PUT", "/api/cluster", Some(json!({"node_name": "a", "bind": "127.0.0.1:7883", "secret": "short"}))).await.status, 400);
    let r = s
        .send("PUT", "/api/cluster", Some(json!({"node_name": "a", "bind": "127.0.0.1:7883", "secret": "0123456789abcdef!", "peers": ["10.0.0.2:7883"]})))
        .await;
    assert_eq!(r.json()["restart_required"], true);
    let cl = s.get("/api/cluster").await.json();
    assert_eq!(cl["settings"]["secret"], "********", "the secret never leaves the server");
    assert_eq!(cl["settings"]["peers"][0], "10.0.0.2:7883");
    let saved: Value = serde_json::from_slice(&std::fs::read(&rt_path).unwrap()).unwrap();
    assert_eq!(saved["cluster"]["node_name"], "a");
    assert_eq!(s.send("PUT", "/api/cluster", Some(json!({"enabled": false}))).await.json()["restart_required"], false);

    // History is stored on disk.
    tokio::time::sleep(Duration::from_millis(2300)).await;
    assert_eq!(s.get("/api/metrics?range=1d").await.json()["stored"], true);
    assert!(dir.join("metrics.redb").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn dashboard_over_https_and_config_errors() {
    let dir = std::env::temp_dir().join(format!("indimq-dash-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap().self_signed(&key).unwrap();
    std::fs::write(dir.join("c.pem"), cert.pem()).unwrap();
    std::fs::write(dir.join("k.pem"), key.serialize_pem()).unwrap();
    let dash = DashboardPlugin::new(DashboardConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        users: users(),
        cert: Some(dir.join("c.pem")),
        key: Some(dir.join("k.pem")),
        ..Default::default()
    })
    .unwrap();
    let d = dash.local_addr();
    let (_b, _a) = start(Broker::builder().config(cfg()).hook(dash)).await;
    let conn = indimq_http::Connector::new(Some(indimq_http::client_tls(Some(&dir.join("c.pem")), None).unwrap())).unwrap();
    let (st, body) = indimq_http::request(&conn, "GET", &format!("https://localhost:{}/", d.port()), &[], b"").await.unwrap();
    assert_eq!(st, 200);
    assert!(String::from_utf8_lossy(&body).contains("<!DOCTYPE html>"));

    assert!(DashboardPlugin::new(DashboardConfig { bind: "127.0.0.1:0".parse().unwrap(), ..Default::default() }).is_err(), "needs a user");
    let weak = vec![DashboardUser { username: "a".into(), password_hash: None, password: Some("short".into()), role: Role::Admin }];
    assert!(DashboardPlugin::new(DashboardConfig { bind: "127.0.0.1:0".parse().unwrap(), users: weak, ..Default::default() }).is_err());
    let bad_hash = vec![DashboardUser { username: "a".into(), password_hash: Some("plain".into()), password: None, role: Role::Admin }];
    assert!(DashboardPlugin::new(DashboardConfig { bind: "127.0.0.1:0".parse().unwrap(), users: bad_hash, ..Default::default() }).is_err());
}

use indimq_connectors::client::{Client, ConnectOptions};

/// Rules and connectors managed from the dashboard while the broker runs.
#[tokio::test]
async fn rule_engine_pages() {
    let dir = std::env::temp_dir().join(format!("indimq-dash-rules-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let rt_path = dir.join("runtime.json");
    let rt = indimq_config::Runtime::new(Some(rt_path.clone()), vec![], None);
    let engine = indimq_rules::RuleEngine::with_connectors(vec![], vec![], 64).unwrap();
    let dash = DashboardPlugin::new(DashboardConfig { bind: "127.0.0.1:0".parse().unwrap(), users: users(), ..Default::default() })
        .unwrap()
        .with_runtime(rt.clone())
        .with_rules(engine.clone());
    let d = dash.local_addr();
    let (_b, addr) = start(Broker::builder().config(cfg()).hook(dash).hook(engine)).await;
    let s = Session::login(d, "admin", "admin-pass-1").await;

    // A connector with a secret: the password never comes back.
    let r = s
        .send("POST", "/api/connectors", Some(json!({"name": "cloud", "type": "mqtt", "address": "127.0.0.1:1", "client_id": "edge", "password": "s3cret-pw"})))
        .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let c = s.get("/api/connectors").await.json();
    assert_eq!(c["items"][0]["config"]["password"], "********");
    assert_eq!(c["items"][0]["type"], "mqtt");
    // Saving it back with the mask keeps the real password.
    let mut cfg_back = c["items"][0]["config"].clone();
    cfg_back["topic_prefix"] = json!("site-a/");
    assert_eq!(s.send("PUT", "/api/connectors/cloud", Some(cfg_back)).await.status, 200);
    let saved: Value = serde_json::from_slice(&std::fs::read(&rt_path).unwrap()).unwrap();
    assert_eq!(saved["connectors"][0]["password"], "s3cret-pw");
    assert_eq!(saved["connectors"][0]["topic_prefix"], "site-a/");

    // Dry run.
    let t = s
        .send(
            "POST",
            "/api/rules/test",
            Some(json!({"sql": "SELECT payload.t AS t, clientid FROM \"plant/#\" WHERE payload.t > 30", "topic": "plant/a", "payload": "{\"t\": 41}", "clientid": "plc-1",
                "actions": [{"type": "republish", "topic": "alerts/${clientid}"}]})),
        )
        .await
        .json();
    assert_eq!(t["matched"], true);
    assert_eq!(t["passed"], true);
    assert_eq!(t["output"], json!({"t": 41, "clientid": "plc-1"}));
    assert!(t["actions"][0].as_str().unwrap().contains("alerts/plc-1"));
    assert_eq!(s.send("POST", "/api/rules/test", Some(json!({"sql": "SELEKT", "topic": "a"}))).await.status, 400);

    // A live rule.
    let rule = json!({"name": "hot", "sql": "SELECT payload.t AS t FROM \"plant/#\" WHERE payload.t > 30", "actions": [{"type": "republish", "topic": "alerts/hot", "qos": 1}, {"type": "connector", "name": "cloud"}]});
    let r = s.send("POST", "/api/rules", Some(rule.clone())).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(s.send("POST", "/api/rules", Some(rule)).await.status, 400, "duplicate name");
    assert_eq!(
        s.send("POST", "/api/rules", Some(json!({"name": "bad", "sql": "SELECT * FROM \"x\"", "actions": [{"type": "connector", "name": "nope"}]})))
            .await
            .status,
        400
    );
    let mut sub = connect(&addr, "watcher").await;
    sub.subscribe(&[("alerts/#", QoS::AtLeastOnce)]).await.unwrap();
    let mut p = connect(&addr, "plc").await;
    p.publish("plant/a", r#"{"t": 35}"#, QoS::AtMostOnce, false).await.unwrap();
    p.publish("plant/a", r#"{"t": 20}"#, QoS::AtMostOnce, false).await.unwrap();
    let m = next(&mut sub).await;
    assert_eq!(&m.payload[..], br#"{"t":35}"#);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let rs = s.get("/api/rules").await.json();
    assert_eq!(rs["items"][0]["matched"], 2);
    assert_eq!(rs["items"][0]["passed"], 1);
    let cs = s.get("/api/connectors").await.json();
    assert_eq!(cs["items"][0]["used_by"], json!(["hot"]));

    // Disable stops it; the connector cannot go while a rule uses it.
    assert_eq!(s.send("POST", "/api/rules/hot/disable", None).await.status, 200);
    p.publish("plant/a", r#"{"t": 50}"#, QoS::AtMostOnce, false).await.unwrap();
    none(&mut sub).await;
    assert_eq!(s.get("/api/rules").await.json()["items"][0]["enabled"], false);
    assert_eq!(s.send("DELETE", "/api/connectors/cloud", None).await.status, 400);
    assert_eq!(s.send("POST", "/api/rules/hot/reset", None).await.status, 200);
    assert_eq!(s.get("/api/rules").await.json()["items"][0]["matched"], 0);
    assert_eq!(s.send("DELETE", "/api/rules/hot", None).await.status, 200);
    assert_eq!(s.send("DELETE", "/api/connectors/cloud", None).await.status, 200);
    let saved: Value = serde_json::from_slice(&std::fs::read(&rt_path).unwrap()).unwrap();
    assert_eq!(saved["rules"], json!([]));

    // Viewers can read and dry-run, not change.
    let v = Session::login(d, "watch", "viewer-pass-1").await;
    assert_eq!(v.send("POST", "/api/rules/test", Some(json!({"sql": "SELECT * FROM \"a\"", "topic": "a"}))).await.status, 200);
    assert_eq!(v.send("POST", "/api/rules", Some(json!({"name": "x", "sql": "SELECT * FROM \"a\""}))).await.status, 403);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The OpenAPI document matches the routes: every documented operation is
/// served, and every route in the code is documented. Swagger UI is served.
#[tokio::test]
async fn openapi_matches_routes() {
    let spec: Value = serde_json::from_str(indimq_dashboard::OPENAPI_JSON).unwrap();
    let paths = spec["paths"].as_object().unwrap();

    // Code -> spec: literal routes `("GET", "metrics")` in the router sources.
    let src = [
        include_str!("../../indimq-dashboard/src/lib.rs"),
        include_str!("../../indimq-dashboard/src/rules_api.rs"),
        include_str!("../../indimq-dashboard/src/admin_api.rs"),
    ]
    .concat();
    let mut n = 0;
    for cap in src.split("(\"").skip(1) {
        let Some((method, rest)) = cap.split_once("\", \"") else { continue };
        if !["GET", "POST", "PUT", "PATCH", "DELETE"].contains(&method) {
            continue;
        }
        let route = rest.split('"').next().unwrap();
        let p = format!("/api/{route}");
        assert!(paths.get(&p).and_then(|o| o.get(method.to_lowercase())).is_some(), "{method} {p} is served but not in openapi.json");
        n += 1;
    }
    assert!(n > 20, "found only {n} routes");

    // Spec -> code: call every operation; the router must know it.
    let rt = indimq_config::Runtime::new(None, vec![], None);
    let engine = indimq_rules::RuleEngine::with_connectors(vec![], vec![], 8).unwrap();
    let auth = AuthPlugin::new(AuthConfig::default()).unwrap();
    let dash = DashboardPlugin::new(DashboardConfig { bind: "127.0.0.1:0".parse().unwrap(), users: users(), ..Default::default() })
        .unwrap()
        .with_auth(auth.store())
        .with_runtime(rt)
        .with_rules(engine.clone());
    let d = dash.local_addr();
    let (_b, _addr) = start(Broker::builder().config(cfg()).hook(auth).hook(dash).hook(engine)).await;
    let s = Session::login(d, "admin", "admin-pass-1").await;
    for (path, ops) in paths {
        for (method, _) in ops.as_object().unwrap() {
            if path == "/api/logout" || path == "/api/login" || path == "/api/live" || path == "/api/restore" || path == "/api/me/password" {
                continue;
            }
            let url = path.replace("{id}", "nobody").replace("{name}", "nothing").replace("{username}", "nobody");
            let r = s.send(&method.to_uppercase(), &url, (method != "get" && method != "delete").then(|| json!({}))).await;
            let body = String::from_utf8_lossy(&r.body).to_string();
            assert!(!(r.status == 404 && body.contains("\"not found\"")) && r.status != 405, "{method} {path} documented but not routed: {} {body}", r.status);
        }
    }

    // Swagger UI and the document itself, without a login.
    let r = http(d, "GET", "/api/docs", &[], None).await;
    assert_eq!(r.status, 200);
    assert!(String::from_utf8_lossy(&r.body).contains("swagger-ui-bundle.js"));
    let r = http(d, "GET", "/api/docs/swagger-ui-bundle.js", &[], None).await;
    assert_eq!(r.status, 200);
    assert_eq!(r.header("content-encoding"), Some("gzip"));
    let r = http(d, "GET", "/api/openapi.json", &[], None).await;
    assert_eq!(serde_json::from_slice::<Value>(&r.body).unwrap()["openapi"], "3.1.0");
}

/// MQTT settings change live, dashboard logins are managed, and a backup
/// restores into another broker.
#[tokio::test]
async fn settings_users_and_backup() {
    let dir = std::env::temp_dir().join(format!("indimq-dash-admin-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let rt = indimq_config::Runtime::new(Some(dir.join("runtime.json")), vec![], None);
    let auth = AuthPlugin::new(AuthConfig { acl_default: indimq_auth::Permission::Allow, ..Default::default() }).unwrap();
    let engine = indimq_rules::RuleEngine::with_connectors(vec![], vec![], 8).unwrap();
    let dash = DashboardPlugin::new(DashboardConfig { bind: "127.0.0.1:0".parse().unwrap(), users: users(), ..Default::default() })
        .unwrap()
        .with_auth(auth.store())
        .with_runtime(rt.clone())
        .with_rules(engine.clone());
    let d = dash.local_addr();
    let (b, addr) = start(Broker::builder().config(cfg()).hook(auth).hook(dash).hook(engine)).await;
    let s = Session::login(d, "admin", "admin-pass-1").await;

    // Settings: max QoS 1 and a client id limit, live for new connections.
    let mut st = s.get("/api/settings").await.json()["settings"].clone();
    assert_eq!(st["max_qos"], 2);
    st["max_qos"] = json!(1);
    st["max_client_id_len"] = json!(30);
    st["flapping"]["enabled"] = json!(true);
    assert_eq!(s.send("PUT", "/api/settings", Some(st.clone())).await.status, 200);
    assert_eq!(b.handle.config().max_qos, QoS::AtLeastOnce);
    assert!(b.handle.config().protection.flapping.is_some());
    let mut bad = st.clone();
    bad["max_client_id_len"] = json!(3);
    assert_eq!(s.send("PUT", "/api/settings", Some(bad)).await.status, 400);
    assert!(Client::connect(&addr, opts(&"x".repeat(31))).await.is_err(), "client id longer than the limit");
    let mut c = connect5(&addr, "short-id").await;
    c.subscribe(&[("t/#", QoS::ExactlyOnce)]).await.unwrap();
    let subs = s.get("/api/clients/short-id").await.json();
    assert_eq!(subs["subscription_details"][0]["qos"], 1, "granted QoS capped at max_qos");

    // Dashboard logins.
    assert_eq!(s.send("POST", "/api/dashboard/users", Some(json!({"username": "ops", "password": "short", "role": "viewer"}))).await.status, 400);
    assert_eq!(s.send("POST", "/api/dashboard/users", Some(json!({"username": "ops", "password": "ops-password-1", "role": "viewer"}))).await.status, 200);
    let ops = Session::login(d, "ops", "ops-password-1").await;
    assert_eq!(ops.send("PUT", "/api/settings", Some(st.clone())).await.status, 403, "viewer");
    assert_eq!(ops.send("PUT", "/api/me/password", Some(json!({"current": "wrong", "new": "another-pass-1"}))).await.status, 403);
    assert_eq!(ops.send("PUT", "/api/me/password", Some(json!({"current": "ops-password-1", "new": "another-pass-1"}))).await.status, 200);
    Session::login(d, "ops", "another-pass-1").await;
    assert_eq!(s.send("DELETE", "/api/dashboard/users/admin", None).await.status, 400, "not yourself");
    assert_eq!(s.send("PATCH", "/api/dashboard/users/admin", Some(json!({"role": "viewer"}))).await.status, 400, "last admin");
    assert_eq!(s.send("PATCH", "/api/dashboard/users/ops", Some(json!({"role": "admin"}))).await.status, 200);
    assert_eq!(ops.get("/api/me").await.status, 401, "role change ends their sessions");

    // Backup with retained messages, MQTT users, rules and settings.
    s.send("POST", "/api/auth/users", Some(json!({"username": "plc", "password": "plc-password-1"}))).await;
    s.send("POST", "/api/rules", Some(json!({"name": "r1", "sql": "SELECT * FROM \"a/#\""}))).await;
    s.send("POST", "/api/bans", Some(json!({"kind": "client_id", "value": "bad-guy", "seconds": 600}))).await;
    let mut p = connect(&addr, "pub").await;
    p.publish("plant/state", "running", QoS::AtLeastOnce, true).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let bk = s.get("/api/backup").await;
    assert_eq!(bk.status, 200);
    assert!(bk.header("content-disposition").unwrap().contains("attachment"));
    let doc: Value = bk.json();
    assert_eq!(doc["format"], "indimq-backup");
    assert_eq!(doc["runtime"]["settings"]["max_qos"], 1);
    assert!(doc["retained"].as_array().unwrap().iter().any(|m| m["topic"] == "plant/state"));

    // Restore into a fresh broker.
    let auth2 = AuthPlugin::new(AuthConfig::default()).unwrap();
    let engine2 = indimq_rules::RuleEngine::with_connectors(vec![], vec![], 8).unwrap();
    let dash2 = DashboardPlugin::new(DashboardConfig { bind: "127.0.0.1:0".parse().unwrap(), users: users(), ..Default::default() })
        .unwrap()
        .with_auth(auth2.store())
        .with_runtime(indimq_config::Runtime::new(Some(dir.join("rt2.json")), vec![], None))
        .with_rules(engine2.clone());
    let d2 = dash2.local_addr();
    let (b2, addr2) = start(Broker::builder().config(cfg()).hook(auth2).hook(dash2).hook(engine2)).await;
    let s2 = Session::login(d2, "admin", "admin-pass-1").await;
    let plan = s2.send("POST", "/api/restore?dry_run=1", Some(doc.clone())).await.json();
    let ids: Vec<&str> = plan["sections"].as_array().unwrap().iter().map(|x| x["id"].as_str().unwrap()).collect();
    assert!(["settings", "auth", "rules", "dashboard_users", "bans", "retained"].iter().all(|i| ids.contains(i)), "{ids:?}");
    assert_eq!(b2.handle.config().max_qos, QoS::ExactlyOnce, "dry run changes nothing");
    assert_eq!(s2.send("POST", "/api/restore", Some(json!({"format": "nope"}))).await.status, 400);
    let r = s2.send("POST", "/api/restore", Some(doc)).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(b2.handle.config().max_qos, QoS::AtLeastOnce);
    assert!(b2.handle.is_banned(&indimq::BanTarget::ClientId("bad-guy".into())));
    assert_eq!(s2.get("/api/rules").await.json()["items"][0]["name"], "r1");
    let mut sub =
        Client::connect(&addr2, ConnectOptions { username: Some("plc".into()), password: Some("plc-password-1".into()), ..opts("after") }).await.unwrap();
    sub.subscribe(&[("plant/#", QoS::AtLeastOnce)]).await.unwrap();
    let m = next(&mut sub).await;
    assert_eq!(&m.payload[..], b"running", "retained message restored");
    Session::login(d2, "ops", "another-pass-1").await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn api_only_mode_tokens_and_no_console() {
    let viewer = "viewer-token-abcdefghijklmnop";
    let api = DashboardPlugin::api(indimq_dashboard::ApiConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        tokens: vec![
            ApiToken { name: "ci".into(), token: None, token_sha256: Some(indimq_dashboard::token_sha256(TOKEN)), role: Role::Admin },
            ApiToken { name: "mon".into(), token: Some(viewer.into()), token_sha256: None, role: Role::Viewer },
        ],
        ..Default::default()
    })
    .unwrap();
    let a = api.local_addr();
    let (_b, _addr) = start(Broker::builder().config(cfg()).hook(api)).await;
    let bearer = format!("Bearer {TOKEN}");
    // No web console, no logins.
    assert_eq!(http(a, "GET", "/", &[], None).await.status, 404);
    let login = http(a, "POST", "/api/login", &[("X-Requested-With", "indimq")], Some(json!({"username": "ci", "password": TOKEN}))).await;
    assert_eq!(login.status, 401);
    assert_eq!(http(a, "GET", "/api/overview", &[], None).await.status, 401);
    // Bearer token (stored as a SHA-256 hash).
    let me = http(a, "GET", "/api/me", &[("Authorization", &bearer)], None).await;
    assert_eq!(me.status, 200);
    assert_eq!(me.json()["username"], "ci");
    assert_eq!(http(a, "GET", "/api/overview", &[("Authorization", &bearer)], None).await.status, 200);
    assert_eq!(http(a, "GET", "/api/openapi.json", &[], None).await.status, 200);
    // HTTP Basic: token name + token (curl -u ci:<token>).
    let basic = format!("Basic {}", b64(&format!("ci:{TOKEN}")));
    assert_eq!(http(a, "GET", "/api/me", &[("Authorization", &basic)], None).await.status, 200);
    let wrong_name = format!("Basic {}", b64(&format!("mon:{TOKEN}")));
    assert_eq!(http(a, "GET", "/api/me", &[("Authorization", &wrong_name)], None).await.status, 401);
    // Roles still apply.
    let v = format!("Bearer {viewer}");
    assert_eq!(http(a, "POST", "/api/publish", &[("Authorization", &v)], Some(json!({"topic": "t", "payload": "x"}))).await.status, 403);
    assert_eq!(http(a, "POST", "/api/publish", &[("Authorization", &bearer)], Some(json!({"topic": "t", "payload": "x"}))).await.status, 200);
    // Console-only endpoints are not part of the API.
    assert_eq!(http(a, "GET", "/api/dashboard/users", &[("Authorization", &bearer)], None).await.status, 404);
    // Bad configs.
    assert!(DashboardPlugin::api(indimq_dashboard::ApiConfig::default()).is_err());
    let short = ApiToken { name: "x".into(), token: Some("short".into()), token_sha256: None, role: Role::Admin };
    assert!(DashboardPlugin::api(indimq_dashboard::ApiConfig { bind: "127.0.0.1:0".parse().unwrap(), tokens: vec![short], ..Default::default() }).is_err());
    let bad_hash = ApiToken { name: "x".into(), token: None, token_sha256: Some("abc".into()), role: Role::Admin };
    assert!(DashboardPlugin::api(indimq_dashboard::ApiConfig { bind: "127.0.0.1:0".parse().unwrap(), tokens: vec![bad_hash], ..Default::default() }).is_err());
}

fn b64(s: &str) -> String {
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in s.as_bytes().chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            out.push(if i <= c.len() { A[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    out
}
