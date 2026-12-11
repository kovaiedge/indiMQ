//! Dynamic ACL through the MQTT admin API and the ACL file.

mod common;

use std::time::Duration;

use common::*;
use indimq::{Broker, Config};
use indimq_auth::{AclAction, AclRule, AuthConfig, AuthPlugin, Permission, User};
use indimq_codec::{reason, Packet, Properties, QoS};
use indimq_connectors::client::{Client, ConnectOptions};
use serde_json::{json, Value};
use tokio::time::sleep;

fn user(name: &str, pw: &str, su: bool) -> User {
    User { username: name.into(), password: Some(pw.into()), password_hash: None, password_sha256: None, salt: String::new(), superuser: su }
}

fn login(id: &str, u: &str, p: &str, v5: bool) -> ConnectOptions {
    ConnectOptions { username: Some(u.into()), password: Some(p.into()), ..if v5 { opts5(id) } else { opts(id) } }
}

/// Send an admin request (MQTT 5 request/response) and return the reply.
async fn admin(c: &mut Client, op: &str, body: Value) -> Value {
    let props = Properties { response_topic: Some("admin/replies".into()), correlation_data: Some(op.as_bytes().to_vec().into()), ..Default::default() };
    c.publish_with(&format!("$admin/auth/{op}"), serde_json::to_vec(&body).unwrap(), QoS::AtLeastOnce, false, props).await.unwrap();
    let m = next(c).await;
    assert_eq!(&*m.topic, "admin/replies");
    assert_eq!(m.props.as_ref().unwrap().correlation_data.as_deref(), Some(op.as_bytes()));
    serde_json::from_slice(&m.payload).unwrap()
}

#[tokio::test]
async fn admin_api_changes_acl_live() {
    let dir = std::env::temp_dir().join(format!("indimq-dacl-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("acl.toml");
    let _ = std::fs::remove_file(&file);
    let auth = AuthPlugin::new(AuthConfig {
        users: vec![user("admin", "root", true), user("dev", "pw", false)],
        acl: vec![AclRule {
            id: Some("own".into()),
            permission: Permission::Allow,
            action: AclAction::All,
            topic: "devices/%c/#".into(),
            username: None,
            clientid: None,
            listener: None,
        }],
        acl_default: Permission::Deny,
        acl_file: Some(file.clone()),
        persist: true,
        watch_secs: 1,
        ..Default::default()
    })
    .unwrap();
    let (_b, addr) = start(Broker::builder().config(Config { allow_anonymous: false, ..cfg() }).hook(auth)).await;

    let mut adm = Client::connect(&addr, login("ops", "admin", "root", true)).await.unwrap();
    adm.subscribe(&[("admin/replies", QoS::AtLeastOnce)]).await.unwrap();
    let mut dev = Client::connect(&addr, login("gw1", "dev", "pw", true)).await.unwrap();

    assert_eq!(dev.subscribe(&[("alerts/#", QoS::AtLeastOnce)]).await.unwrap(), vec![reason::NOT_AUTHORIZED]);

    // Grant at runtime.
    let r = admin(&mut adm, "acl/add", json!({ "rule": { "id": "alerts-read", "permission": "allow", "action": "subscribe", "topic": "alerts/#" } })).await;
    assert_eq!(r["ok"], true, "{r}");
    assert_eq!(dev.subscribe(&[("alerts/#", QoS::AtLeastOnce)]).await.unwrap(), vec![1]);
    adm.publish("alerts/fire", "!", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&next(&mut dev).await.payload[..], b"!");

    // Persisted to the ACL file (hashed passwords only).
    let text = std::fs::read_to_string(&file).unwrap();
    assert!(text.contains("alerts-read") && text.contains("password_hash = \"SCRAM-SHA-256$") && !text.contains("password = "));

    // Revoke: the live subscription is removed, not just future ones.
    let r = admin(&mut adm, "acl/remove", json!({ "id": "alerts-read" })).await;
    assert_eq!(r["ok"], true);
    adm.publish("alerts/fire", "again", QoS::AtLeastOnce, false).await.unwrap();
    none(&mut dev).await;

    // list
    let r = admin(&mut adm, "list", json!({})).await;
    assert_eq!(r["data"]["acl"].as_array().unwrap().len(), 1);
    assert_eq!(r["data"]["acl_default"], "deny");

    // Users: add, connect, remove (kicks the live client with 0x98).
    assert_eq!(admin(&mut adm, "user/add", json!({ "username": "temp", "password": "t1" })).await["ok"], true);
    let mut tmp = Client::connect(&addr, login("tmp-client", "temp", "t1", true)).await.unwrap();
    assert_eq!(admin(&mut adm, "user/remove", json!({ "username": "temp" })).await["ok"], true);
    match tokio::time::timeout(T, tmp.recv()).await.unwrap() {
        Ok(Packet::Disconnect(d)) => assert_eq!(d.reason, reason::ADMINISTRATIVE_ACTION),
        other => panic!("expected DISCONNECT 0x98, got {other:?}"),
    }
    assert!(Client::connect(&addr, login("tmp-client", "temp", "t1", true)).await.is_err());

    // clients + kick
    let r = admin(&mut adm, "clients", json!({})).await;
    assert!(r["data"].as_array().unwrap().iter().any(|c| c["client_id"] == "gw1" && c["listener"] == "tcp"));
    // Errors are reported, not swallowed.
    let r = admin(&mut adm, "acl/add", json!({ "rule": { "permission": "allow", "action": "all", "topic": "bad/#/x" } })).await;
    assert_eq!(r["ok"], false);

    // Non-superusers cannot use the admin API (no reply, and denied).
    assert_eq!(dev.publish("$admin/auth/list", "{}", QoS::AtLeastOnce, false).await.unwrap(), reason::NOT_AUTHORIZED);

    // Hand-edit the file: picked up by the watcher.
    std::fs::write(
        &file,
        r#"acl_default = "deny"
[[users]]
username = "admin"
password = "root"
superuser = true
[[users]]
username = "dev"
password = "pw"
[[acl]]
permission = "allow"
action = "all"
topic = "devices/%c/#"
[[acl]]
permission = "allow"
action = "publish"
topic = "telemetry/#"
"#,
    )
    .unwrap();
    sleep(Duration::from_millis(2500)).await;
    assert_eq!(dev.publish("telemetry/x", "1", QoS::AtLeastOnce, false).await.unwrap(), reason::NO_MATCHING_SUBSCRIBERS);
}

#[tokio::test]
async fn v3_admin_reply_topic() {
    let auth = AuthPlugin::new(AuthConfig { users: vec![user("admin", "root", true)], ..Default::default() }).unwrap();
    let (_b, addr) = start(Broker::builder().config(cfg()).hook(auth)).await;
    let mut adm = Client::connect(&addr, login("ops3", "admin", "root", false)).await.unwrap();
    adm.subscribe(&[("$admin/response/ops3", QoS::AtLeastOnce)]).await.unwrap();
    adm.publish("$admin/auth/acl/default", r#"{"permission":"deny"}"#, QoS::AtLeastOnce, false).await.unwrap();
    let r: Value = serde_json::from_slice(&next(&mut adm).await.payload).unwrap();
    assert_eq!(r, json!({ "ok": true, "op": "acl/default", "data": { "acl_default": "deny" } }));
}
