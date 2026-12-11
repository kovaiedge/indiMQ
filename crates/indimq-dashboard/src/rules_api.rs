//! `/api/rules` and `/api/connectors`: the rule engine, editable at runtime.

use indimq_connectors::{ConnectorConfig, ConnectorKind};
use indimq_rules::{RuleConfig, RuleEngine, TestMessage};
use serde_json::{json, Value};
use tracing::info;

use crate::{err, ok, percent_decode, Inner, Request, Response};

const MASK: &str = "********";

/// Secrets are not sent to the browser: the MQTT bridge password and webhook
/// header values.
fn masked(c: &ConnectorConfig) -> Value {
    let mut v = serde_json::to_value(c).unwrap_or_default();
    if v.get("password").is_some_and(|p| !p.is_null()) {
        v["password"] = json!(MASK);
    }
    if let Some(h) = v.get_mut("headers").and_then(|h| h.as_object_mut()) {
        for val in h.values_mut() {
            *val = json!(MASK);
        }
    }
    v
}

/// Put back secrets the browser sent as the mask.
fn unmask(new: &mut ConnectorConfig, old: Option<&ConnectorConfig>) {
    match (&mut new.kind, old.map(|o| &o.kind)) {
        (ConnectorKind::Mqtt(n), Some(ConnectorKind::Mqtt(o))) => {
            if n.password.as_deref() == Some(MASK) {
                n.password = o.password.clone();
            }
        }
        (ConnectorKind::Webhook(n), Some(ConnectorKind::Webhook(o))) => {
            for (k, v) in n.headers.iter_mut() {
                if v == MASK {
                    if let Some(ov) = o.headers.get(k) {
                        *v = ov.clone();
                    }
                }
            }
        }
        _ => {}
    }
}

fn save(inner: &Inner, e: &RuleEngine) -> Result<bool, String> {
    match &inner.runtime {
        Some(rt) => {
            rt.save_rules(e.rule_configs(), e.connector_configs())?;
            Ok(rt.path().is_some())
        }
        None => Ok(false),
    }
}

fn done(inner: &Inner, e: &RuleEngine, what: &str, who: &str) -> Response {
    info!(by = %who, "dashboard: {what}");
    match save(inner, e) {
        Ok(saved) => ok(json!({ "ok": true, "saved": saved })),
        Err(x) => err(500, &format!("applied, but {x}")),
    }
}

/// Handles the request if it is for the rule engine.
pub(crate) fn handle(inner: &Inner, who: &str, m: &str, rest: &str, req: &Request) -> Option<Response> {
    if !(rest == "rules" || rest.starts_with("rules/") || rest == "connectors" || rest.starts_with("connectors/")) {
        return None;
    }
    let Some(e) = &inner.rules else { return Some(err(404, "the rule engine is not available")) };
    let body = || serde_json::from_slice::<Value>(&req.body).unwrap_or_default();
    Some(match (m, rest) {
        ("GET", "rules") => ok(json!({
            "items": e.rules(),
            "queue_dropped": e.dropped(),
            "saved_to": inner.runtime.as_ref().and_then(|r| r.path()).map(|p| p.display().to_string()),
        })),
        ("POST", "rules/test") => {
            let v = body();
            let rule = RuleConfig {
                name: "test".into(),
                sql: v["sql"].as_str().unwrap_or("").into(),
                enabled: true,
                actions: serde_json::from_value(v["actions"].clone()).unwrap_or_default(),
            };
            let m = TestMessage {
                topic: v["topic"].as_str().unwrap_or("").into(),
                payload: v["payload"].as_str().unwrap_or("").as_bytes().to_vec(),
                clientid: v["clientid"].as_str().unwrap_or("test-client").into(),
                username: v["username"].as_str().map(Into::into),
                qos: v["qos"].as_u64().unwrap_or(0) as u8,
                retain: v["retain"].as_bool().unwrap_or(false),
            };
            match e.test(&rule, &m) {
                Ok(r) => ok(serde_json::to_value(r).unwrap_or_default()),
                Err(x) => err(400, &x.to_string()),
            }
        }
        ("POST", "rules") => match serde_json::from_slice::<RuleConfig>(&req.body) {
            Ok(r) => {
                let name = r.name.clone();
                match e.upsert_rule(r, None) {
                    Ok(()) => done(inner, e, &format!("rule '{name}' added"), who),
                    Err(x) => err(400, &x.to_string()),
                }
            }
            Err(x) => err(400, &format!("rule: {x}")),
        },
        (_, r) if r.starts_with("rules/") => {
            let tail = &r["rules/".len()..];
            let (name, op) = match tail.rsplit_once('/') {
                Some((n, op @ ("enable" | "disable" | "reset"))) => (percent_decode(n), Some(op)),
                _ => (percent_decode(tail), None),
            };
            match (m, op) {
                ("PUT", None) => match serde_json::from_slice::<RuleConfig>(&req.body) {
                    Ok(r) => match e.upsert_rule(r, Some(&name)) {
                        Ok(()) => done(inner, e, &format!("rule '{name}' updated"), who),
                        Err(x) => err(400, &x.to_string()),
                    },
                    Err(x) => err(400, &format!("rule: {x}")),
                },
                ("DELETE", None) => match e.remove_rule(&name) {
                    Ok(()) => done(inner, e, &format!("rule '{name}' deleted"), who),
                    Err(x) => err(404, &x.to_string()),
                },
                ("POST", Some(op @ ("enable" | "disable"))) => match e.set_rule_enabled(&name, op == "enable") {
                    Ok(()) => done(inner, e, &format!("rule '{name}' {op}d"), who),
                    Err(x) => err(404, &x.to_string()),
                },
                ("POST", Some("reset")) if e.reset_stats(&name) => ok(json!({ "ok": true })),
                ("POST", Some("reset")) => err(404, "no such rule"),
                _ => err(405, "method not allowed"),
            }
        }
        ("GET", "connectors") => ok(json!({
            "items": e.connectors().into_iter().map(|c| {
                let mut v = serde_json::to_value(&c).unwrap_or_default();
                v["config"] = c.config.as_ref().map(masked).unwrap_or(Value::Null);
                v
            }).collect::<Vec<_>>(),
        })),
        ("POST", "connectors") => match serde_json::from_slice::<ConnectorConfig>(&req.body) {
            Ok(c) => {
                let name = c.name.clone();
                match e.upsert_connector(c, None) {
                    Ok(()) => done(inner, e, &format!("connector '{name}' added"), who),
                    Err(x) => err(400, &x.to_string()),
                }
            }
            Err(x) => err(400, &format!("connector: {x}")),
        },
        (_, r) if r.starts_with("connectors/") => {
            let name = percent_decode(&r["connectors/".len()..]);
            match m {
                "PUT" => match serde_json::from_slice::<ConnectorConfig>(&req.body) {
                    Ok(mut c) => {
                        let old = e.connector_configs().into_iter().find(|o| o.name == name);
                        unmask(&mut c, old.as_ref());
                        match e.upsert_connector(c, Some(&name)) {
                            Ok(()) => done(inner, e, &format!("connector '{name}' updated"), who),
                            Err(x) => err(400, &x.to_string()),
                        }
                    }
                    Err(x) => err(400, &format!("connector: {x}")),
                },
                "DELETE" => match e.remove_connector(&name) {
                    Ok(()) => done(inner, e, &format!("connector '{name}' deleted"), who),
                    Err(x) => err(400, &x.to_string()),
                },
                _ => err(405, "method not allowed"),
            }
        }
        _ => err(404, "not found"),
    })
}
