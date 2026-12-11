//! MCP server: JSON-RPC over Streamable HTTP, tools, and access control.

mod common;

use std::time::Duration;

use common::*;
use indimq::Broker;
use indimq_auth::{AuthConfig, AuthPlugin};
use indimq_codec::QoS;
use indimq_connectors::client::Client;
use indimq_mcp::{http, McpConfig, McpPlugin};
use serde_json::{json, Value};

const TOKEN: &str = "test-token-0123456789";

async fn rpc(url: &str, token: &str, body: Value) -> (u16, Value) {
    let (st, b) = http::post(url, &[("Authorization", &format!("Bearer {token}"))], &serde_json::to_vec(&body).unwrap()).await.unwrap();
    (st, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

async fn call(url: &str, name: &str, args: Value) -> Value {
    let (st, r) = rpc(url, TOKEN, json!({"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {"name": name, "arguments": args}})).await;
    assert_eq!(st, 200, "{r}");
    r["result"].clone()
}

async fn setup(cfg: McpConfig) -> (indimq::Running, String, String) {
    let auth = AuthPlugin::new(AuthConfig::default()).unwrap();
    let store = auth.store();
    let mcp = McpPlugin::new(McpConfig { bind: "127.0.0.1:0".parse().unwrap(), token: TOKEN.into(), ..cfg }).unwrap().with_auth(store);
    let h = mcp.handle();
    let (r, addr) = start(Broker::builder().config(common::cfg()).hook(auth).hook(mcp)).await;
    let url = format!("http://{}/mcp", h.local_addr().unwrap());
    (r, addr, url)
}

#[tokio::test]
async fn handshake_tools_and_read_only_default() {
    let (_r, addr, url) = setup(McpConfig::default()).await;
    let (st, init) = rpc(&url, TOKEN, json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}})).await;
    assert_eq!(st, 200);
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["serverInfo"]["name"], "IndiMQ");
    // Notification -> 202, no body.
    let (st, _) = rpc(&url, TOKEN, json!({"jsonrpc": "2.0", "method": "notifications/initialized"})).await;
    assert_eq!(st, 202);
    let (_, tools) = rpc(&url, TOKEN, json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})).await;
    let names: Vec<&str> = tools["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert!(names.contains(&"broker_stats") && names.contains(&"sample_messages"));
    assert!(!names.contains(&"publish") && !names.contains(&"kick_client"), "read-only by default: {names:?}");

    // Data tools against real traffic.
    let mut dev = connect(&addr, "dev-1").await;
    dev.subscribe(&[("x/#", QoS::AtMostOnce)]).await.unwrap();
    dev.publish("plant/line1/status", "running", QoS::AtLeastOnce, true).await.unwrap();
    let st = call(&url, "broker_stats", json!({})).await;
    assert_eq!(st["structuredContent"]["connected"], 1);
    let cl = call(&url, "list_clients", json!({"connected_only": true})).await;
    assert_eq!(cl["structuredContent"]["clients"][0]["client_id"], "dev-1");
    let ret = call(&url, "get_retained", json!({"filter": "plant/#"})).await;
    assert_eq!(ret["structuredContent"]["messages"][0]["payload"], "running");

    // sample_messages while a device publishes.
    let pubr = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        for i in 0..3 {
            dev.publish("plant/line1/temp", format!("{}", 20 + i), QoS::AtMostOnce, false).await.unwrap();
        }
        dev
    });
    let s = call(&url, "sample_messages", json!({"filter": "plant/+/temp", "max_messages": 3, "timeout_ms": 3000})).await;
    assert_eq!(s["structuredContent"]["count"], 3, "{s}");
    let _dev = pubr.await.unwrap();

    // Unknown tool / method.
    let (_, r) = rpc(&url, TOKEN, json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "publish", "arguments": {}}})).await;
    assert_eq!(r["error"]["code"], -32602);
    let (_, r) = rpc(&url, TOKEN, json!({"jsonrpc": "2.0", "id": 4, "method": "nope"})).await;
    assert_eq!(r["error"]["code"], -32601);
    // Resources.
    let (_, r) = rpc(&url, TOKEN, json!({"jsonrpc": "2.0", "id": 5, "method": "resources/read", "params": {"uri": "indimq://stats"}})).await;
    assert!(r["result"]["contents"][0]["text"].as_str().unwrap().contains("uptime_secs"));
}

#[tokio::test]
async fn auth_origin_and_scopes() {
    let cfg =
        McpConfig { allow_publish: true, publish_allow: vec!["cmd/#".into()], read_allow: vec!["plant/#".into()], allow_admin: true, ..Default::default() };
    let (_r, addr, url) = setup(cfg).await;
    // Bad / missing token.
    let (st, _) = rpc(&url, "wrong-token-xxxxxxxx", json!({"jsonrpc": "2.0", "id": 1, "method": "ping"})).await;
    assert_eq!(st, 401);
    let (st, _) = http::post(&url, &[], b"{}").await.unwrap();
    assert_eq!(st, 401);
    // Foreign browser origin (DNS rebinding) is refused even with a token.
    let (st, _) =
        http::post(&url, &[("Authorization", &format!("Bearer {TOKEN}")), ("Origin", "http://evil.example")], br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#)
            .await
            .unwrap();
    assert_eq!(st, 403);

    let mut sub = connect(&addr, "plc").await;
    sub.subscribe(&[("cmd/#", QoS::AtLeastOnce)]).await.unwrap();
    let ok = call(&url, "publish", json!({"topic": "cmd/pump1", "payload": "start", "qos": 1, "user_properties": {"reason": "agent"}})).await;
    assert_eq!(ok["isError"], false, "{ok}");
    let m = next(&mut sub).await;
    assert_eq!(&m.payload[..], b"start");
    let denied = call(&url, "publish", json!({"topic": "plant/valve", "payload": "open"})).await;
    assert_eq!(denied["isError"], true);
    let denied = call(&url, "get_retained", json!({"filter": "#"})).await;
    assert_eq!(denied["isError"], true, "read_allow must apply");
    // Admin: ACL tools change the live broker.
    let r = call(&url, "acl_add_rule", json!({"id": "from-mcp", "permission": "deny", "action": "all", "topic": "blocked/#"})).await;
    assert_eq!(r["structuredContent"]["id"], "from-mcp");
    let r = call(&url, "acl_list", json!({})).await;
    assert_eq!(r["structuredContent"]["acl"][0]["id"], "from-mcp");
    let r = call(&url, "kick_client", json!({"client_id": "plc"})).await;
    assert_eq!(r["isError"], false);
    // The kicked client sees DISCONNECT/EOF.
    let r = tokio::time::timeout(T, sub.recv()).await.unwrap();
    assert!(r.is_err() || matches!(r, Ok(indimq_codec::Packet::Disconnect(_))));
    // Bans.
    let r = call(&url, "ban", json!({"kind": "client_id", "value": "plc", "seconds": 60, "reason": "agent test"})).await;
    assert_eq!(r["isError"], false, "{r}");
    let r = call(&url, "list_bans", json!({})).await;
    assert_eq!(r["structuredContent"]["bans"][0]["target"], "client_id:plc");
    assert!(Client::connect(&addr, opts("plc")).await.is_err());
    let r = call(&url, "ban", json!({"kind": "ip", "value": "not-an-ip"})).await;
    assert_eq!(r["isError"], true);
    let r = call(&url, "unban", json!({"kind": "client_id", "value": "plc"})).await;
    assert_eq!(r["isError"], false);
    connect(&addr, "plc").await;
}
