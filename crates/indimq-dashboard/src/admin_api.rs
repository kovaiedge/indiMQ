//! MQTT settings, logs, dashboard logins and backup / restore.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use indimq::{BanTarget, BrokerHandle, Message, QoS};
use indimq_auth::{scram::ScramCred, AuthFile};
use indimq_config::{MqttSettings, RuntimeFile};
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::{err, ok, percent_decode, Caller, Inner, Request, Response, Role, User};

const BACKUP_FORMAT: &str = "indimq-backup";

pub(crate) async fn handle(inner: &Inner, who: &Caller, m: &str, rest: &str, req: &Request) -> Option<Response> {
    let b = inner.broker.get().and_then(|w| w.upgrade())?;
    let body = || serde_json::from_slice::<Value>(&req.body).unwrap_or_default();
    Some(match (m, rest) {
        // ------------------------------------------------------- settings
        ("GET", "settings") => ok(json!({
            "settings": MqttSettings::from_config(&b.config()),
            "defaults": MqttSettings::default(),
            "saved_to": inner.runtime.as_ref().and_then(|r| r.path()).map(|p| p.display().to_string()),
        })),
        ("PUT", "settings") => match serde_json::from_slice::<MqttSettings>(&req.body) {
            Ok(s) => match apply_settings(inner, &b, s, &who.name) {
                Ok(saved) => ok(json!({ "ok": true, "saved": saved })),
                Err(e) => err(400, &e),
            },
            Err(e) => err(400, &format!("settings: {e}")),
        },
        // ------------------------------------------------------- logs
        ("GET", "logs") => match &inner.logs {
            Some(l) => {
                let limit = req.query("limit").and_then(|v| v.parse().ok()).unwrap_or(500usize).min(5000);
                let lines = l.recent(limit, req.query("level").as_deref(), req.query("q").as_deref());
                ok(json!({ "filter": l.filter(), "file": l.file(), "lines": lines }))
            }
            None => err(404, "log control is not available"),
        },
        ("GET", "logs/download") => match &inner.logs {
            Some(l) => {
                let mut text = String::new();
                for x in l.recent(5000, None, None) {
                    text.push_str(&format!("{} {:5} {} {}\n", iso(x.ts), x.level.to_uppercase(), x.target, x.message));
                }
                Response::new(200, Some("text/plain; charset=utf-8"), &[("Content-Disposition", "attachment; filename=\"indimq.log\"")], text)
            }
            None => err(404, "log control is not available"),
        },
        ("PUT", "logs/settings") => match &inner.logs {
            Some(l) => {
                let f = body()["filter"].as_str().unwrap_or("").trim().to_string();
                if f.is_empty() {
                    return Some(err(400, "filter is required, e.g. info or info,indimq::conn=debug"));
                }
                match l.set_filter(&f) {
                    Ok(()) => {
                        info!(by = %who.name, filter = %f, "dashboard: log filter changed");
                        let saved = inner.runtime.as_ref().map(|r| r.save_log_filter(f.clone()).is_ok() && r.path().is_some()).unwrap_or(false);
                        ok(json!({ "filter": f, "saved": saved }))
                    }
                    Err(e) => err(400, &e),
                }
            }
            None => err(404, "log control is not available"),
        },
        // ------------------------------------------------------- dashboard logins
        ("PUT", "me/password") => {
            let v = body();
            let (Some(cur), Some(new)) = (v["current"].as_str(), v["new"].as_str()) else {
                return Some(err(400, "current and new password are required"));
            };
            let mut users = inner.users.lock().unwrap();
            let Some(u) = users.get_mut(&who.name) else { return Some(err(400, "API tokens have no password")) };
            if !u.cred.verify_password(cur.as_bytes()) {
                return Some(err(403, "current password is wrong"));
            }
            if new.len() < 10 {
                return Some(err(400, "new password must be at least 10 characters"));
            }
            u.cred = ScramCred::new(new, 4096);
            u.from_config = false;
            drop(users);
            info!(user = %who.name, "dashboard: password changed");
            match save_users(inner) {
                Ok(saved) => ok(json!({ "ok": true, "saved": saved })),
                Err(e) => err(500, &e),
            }
        }
        ("GET", "dashboard/users") => {
            let users = inner.users.lock().unwrap();
            let mut v: Vec<Value> = users
                .iter()
                .map(|(n, u)| json!({ "username": n, "role": crate::role_str(u.role), "you": *n == who.name, "from_config": u.from_config }))
                .collect();
            v.sort_by(|a, b| a["username"].as_str().cmp(&b["username"].as_str()));
            ok(
                json!({ "items": v, "tokens": inner.cfg.api_tokens.iter().map(|t| json!({ "name": t.name, "role": crate::role_str(t.role) })).collect::<Vec<_>>(),
                "saved_to": inner.runtime.as_ref().and_then(|r| r.path()).map(|p| p.display().to_string()) }),
            )
        }
        ("POST", "dashboard/users") => {
            let v = body();
            let name = v["username"].as_str().unwrap_or("").trim();
            let Some(pw) = v["password"].as_str() else { return Some(err(400, "password is required")) };
            if name.is_empty() || name.chars().any(|c| c.is_control() || c.is_whitespace()) {
                return Some(err(400, "username is required (no spaces)"));
            }
            if pw.len() < 10 {
                return Some(err(400, "password must be at least 10 characters"));
            }
            let role = match v["role"].as_str() {
                Some("admin") => Role::Admin,
                Some("viewer") | None => Role::Viewer,
                _ => return Some(err(400, "role must be admin or viewer")),
            };
            {
                let mut users = inner.users.lock().unwrap();
                if users.contains_key(name) {
                    return Some(err(400, &format!("user '{name}' already exists")));
                }
                users.insert(name.to_string(), User { cred: ScramCred::new(pw, 4096), role, from_config: false });
            }
            info!(by = %who.name, user = %name, "dashboard: login added");
            match save_users(inner) {
                Ok(saved) => ok(json!({ "ok": true, "saved": saved })),
                Err(e) => err(500, &e),
            }
        }
        (_, r) if r.starts_with("dashboard/users/") => {
            let name = percent_decode(&r["dashboard/users/".len()..]);
            let mut users = inner.users.lock().unwrap();
            if !users.contains_key(&name) {
                return Some(err(404, "no such user"));
            }
            let admins = users.values().filter(|u| u.role == Role::Admin).count();
            let is_admin = users[&name].role == Role::Admin;
            match m {
                "DELETE" => {
                    if name == who.name {
                        return Some(err(400, "you cannot delete yourself"));
                    }
                    if is_admin && admins == 1 {
                        return Some(err(400, "cannot delete the last admin"));
                    }
                    users.remove(&name);
                }
                "PATCH" => {
                    let v = body();
                    if let Some(r) = v["role"].as_str() {
                        let role = match r {
                            "admin" => Role::Admin,
                            "viewer" => Role::Viewer,
                            _ => return Some(err(400, "role must be admin or viewer")),
                        };
                        if is_admin && role == Role::Viewer && admins == 1 {
                            return Some(err(400, "cannot demote the last admin"));
                        }
                        users.get_mut(&name).unwrap().role = role;
                    }
                    if let Some(p) = v["password"].as_str() {
                        if p.len() < 10 {
                            return Some(err(400, "password must be at least 10 characters"));
                        }
                        users.get_mut(&name).unwrap().cred = ScramCred::new(p, 4096);
                    }
                    users.get_mut(&name).unwrap().from_config = false;
                }
                _ => return Some(err(405, "method not allowed")),
            }
            drop(users);
            // Their sessions end (role and password are checked at login).
            if name != who.name {
                inner.sessions.lock().unwrap().retain(|_, s| s.username != name);
            }
            info!(by = %who.name, user = %name, "dashboard: login {}", if m == "DELETE" { "deleted" } else { "changed" });
            match save_users(inner) {
                Ok(saved) => ok(json!({ "ok": true, "saved": saved })),
                Err(e) => err(500, &e),
            }
        }
        // ------------------------------------------------------- backup / restore
        ("GET", "backup") => {
            let retained = req.query("retained").is_none_or(|v| v != "0");
            let doc = backup(inner, &b, retained);
            let name = format!("indimq-backup-{}.json", iso(now_ms()).replace([':', '-'], "").split('.').next().unwrap_or("now"));
            info!(by = %who.name, retained, "dashboard: backup downloaded");
            Response::new(
                200,
                Some("application/json"),
                &[("Content-Disposition", &format!("attachment; filename=\"{name}\"")), ("Cache-Control", "no-store")],
                serde_json::to_vec_pretty(&doc).unwrap_or_default(),
            )
        }
        ("POST", "restore") => {
            let doc: Value = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => return Some(err(400, &format!("not a backup file: {e}"))),
            };
            if doc["format"] != BACKUP_FORMAT {
                return Some(err(400, "not an IndiMQ backup (format is not indimq-backup)"));
            }
            let dry = req.query("dry_run").is_some_and(|v| v == "1" || v == "true");
            let only: Option<Vec<String>> = req.query("sections").map(|s| s.split(',').map(|x| x.trim().to_string()).collect());
            match restore(inner, &b, who, &doc, dry, only.as_deref()) {
                Ok(v) => ok(v),
                Err(e) => err(400, &e),
            }
        }
        _ => return None,
    })
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// `2026-12-10T09:31:12.621Z`
fn iso(ms: u64) -> String {
    let s = ms / 1000;
    let (days, rem) = (s / 86400, s % 86400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    format!("{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", rem / 3600, rem % 3600 / 60, rem % 60, ms % 1000)
}

fn apply_settings(inner: &Inner, b: &BrokerHandle, s: MqttSettings, who: &str) -> Result<bool, String> {
    s.validate()?;
    let mut err = None;
    b.update_config(|c| {
        if let Err(e) = s.apply(c) {
            err = Some(e);
        }
    });
    if let Some(e) = err {
        return Err(e);
    }
    info!(by = %who, "dashboard: MQTT settings changed");
    match &inner.runtime {
        Some(rt) => {
            rt.save_settings(s)?;
            Ok(rt.path().is_some())
        }
        None => Ok(false),
    }
}

fn users_json(inner: &Inner) -> Vec<Value> {
    let users = inner.users.lock().unwrap();
    let mut v: Vec<Value> = users.iter().map(|(n, u)| json!({ "username": n, "password_hash": u.cred.encode(), "role": crate::role_str(u.role) })).collect();
    v.sort_by(|a, b| a["username"].as_str().cmp(&b["username"].as_str()));
    v
}

fn save_users(inner: &Inner) -> Result<bool, String> {
    match &inner.runtime {
        Some(rt) => {
            rt.save_dashboard_users(users_json(inner))?;
            Ok(rt.path().is_some())
        }
        None => Ok(false),
    }
}

fn ban_json(t: &BanTarget) -> (&'static str, String) {
    match t {
        BanTarget::ClientId(v) => ("client_id", v.clone()),
        BanTarget::Username(v) => ("username", v.clone()),
        BanTarget::Ip(v) => ("ip", v.to_string()),
        #[allow(unreachable_patterns)]
        _ => ("other", String::new()),
    }
}

/// Everything needed to rebuild this node: settings, listeners, cluster,
/// rules and connectors, MQTT users and ACL, dashboard logins, bans and
/// (optionally) retained messages. Contains secrets.
fn backup(inner: &Inner, b: &BrokerHandle, retained: bool) -> Value {
    let mut rt: RuntimeFile = inner.runtime.as_ref().map(|r| r.snapshot()).unwrap_or_default();
    rt.settings = Some(MqttSettings::from_config(&b.config()));
    #[cfg(feature = "rules")]
    if let Some(e) = &inner.rules {
        rt.rules = Some(e.rule_configs());
        rt.connectors = Some(e.connector_configs());
    }
    rt.dashboard_users = Some(users_json(inner));
    if let Some(l) = &inner.logs {
        rt.log_filter = Some(l.filter());
    }
    let bans: Vec<Value> = b
        .bans()
        .iter()
        .map(|x| {
            let (k, v) = ban_json(&x.target);
            json!({ "kind": k, "value": v, "reason": x.reason, "seconds": x.remaining.map(|d| d.as_secs()) })
        })
        .collect();
    let ret: Vec<Value> = if retained {
        b.retained("#", usize::MAX)
            .iter()
            .filter(|m| !m.topic.starts_with("$SYS/"))
            .map(|m| json!({ "topic": &*m.topic, "qos": m.qos as u8, "payload": B64.encode(&m.payload) }))
            .collect()
    } else {
        Vec::new()
    };
    json!({
        "format": BACKUP_FORMAT,
        "version": 1,
        "created_at": iso(now_ms()),
        "broker_version": env!("CARGO_PKG_VERSION"),
        "node": b.node_name(),
        "runtime": rt,
        "auth": inner.auth.as_ref().map(|a| a.export()),
        "bans": bans,
        "retained": ret,
        "retained_included": retained,
    })
}

fn len(v: &Value) -> usize {
    v.as_array().map(|a| a.len()).unwrap_or(0)
}

/// Preview (`dry`) or apply a backup. `only` limits the sections.
fn restore(inner: &Inner, b: &BrokerHandle, who: &Caller, doc: &Value, dry: bool, only: Option<&[String]>) -> Result<Value, String> {
    let rt: RuntimeFile = serde_json::from_value(doc["runtime"].clone()).map_err(|e| format!("runtime section: {e}"))?;
    let want = |s: &str| only.is_none_or(|o| o.iter().any(|x| x == s));
    let mut plan: Vec<Value> = Vec::new();
    let mut add = |id: &str, title: &str, detail: String, when: &str, available: bool| {
        plan.push(json!({ "id": id, "title": title, "detail": detail, "when": when, "available": available, "selected": available && want(id) }));
    };
    let cur = MqttSettings::from_config(&b.config());
    if let Some(s) = &rt.settings {
        let a = serde_json::to_value(s).unwrap_or_default();
        let c = serde_json::to_value(&cur).unwrap_or_default();
        let diff = a.as_object().map(|o| o.iter().filter(|(k, v)| c.get(*k) != Some(*v)).map(|(k, _)| k.clone()).collect::<Vec<_>>()).unwrap_or_default();
        add(
            "settings",
            "MQTT settings",
            if diff.is_empty() { "same as now".into() } else { format!("{} differ: {}", diff.len(), diff.join(", ")) },
            "now (new connections)",
            true,
        );
    }
    let auth: Option<AuthFile> = match &doc["auth"] {
        Value::Null => None,
        v => Some(serde_json::from_value(v.clone()).map_err(|e| format!("auth section: {e}"))?),
    };
    match (&auth, &inner.auth) {
        (Some(a), Some(_)) => add(
            "auth",
            "MQTT users and ACL",
            format!("{} users, {} ACL rules, default {:?}", a.users.len(), a.acl.len(), a.acl_default).to_lowercase(),
            "now",
            true,
        ),
        (Some(_), None) => add("auth", "MQTT users and ACL", "the auth plugin is not enabled here".into(), "–", false),
        _ => {}
    }
    if rt.rules.is_some() || rt.connectors.is_some() {
        add(
            "rules",
            "Rules and connectors",
            format!(
                "{} rules, {} connectors (replace the current ones)",
                rt.rules.as_ref().map_or(0, |r| r.len()),
                rt.connectors.as_ref().map_or(0, |c| c.len())
            ),
            "now",
            inner.rules.is_some(),
        );
    }
    if let Some(u) = &rt.dashboard_users {
        let keeps_you = u.iter().any(|x| x["username"] == who.name.as_str() && x["role"] == "admin");
        add(
            "dashboard_users",
            "Dashboard logins",
            format!("{} logins{}", u.len(), if keeps_you { "" } else { "; you are not an admin in it and will be logged out" }),
            "now",
            true,
        );
    }
    if rt.listeners.is_some() || rt.cluster.is_some() {
        add(
            "network",
            "Listeners and cluster",
            format!("{} listeners{}", rt.listeners.as_ref().map_or(0, |l| l.len()), if rt.cluster.is_some() { ", cluster settings" } else { "" }),
            "next restart",
            inner.runtime.as_ref().is_some_and(|r| r.path().is_some()),
        );
    }
    add("bans", "Bans", format!("{} bans (added to the current ones)", len(&doc["bans"])), "now", len(&doc["bans"]) > 0);
    if doc["retained_included"] == true {
        add("retained", "Retained messages", format!("{} messages (not delivered to current subscribers)", len(&doc["retained"])), "now", true);
    }
    if let Some(f) = &rt.log_filter {
        add("logs", "Log filter", f.clone(), "now", inner.logs.is_some());
    }
    let summary = json!({ "created_at": doc["created_at"], "broker_version": doc["broker_version"], "node": doc["node"], "sections": plan });
    if dry {
        return Ok(summary);
    }
    let chosen = |id: &str| plan.iter().any(|p| p["id"] == id && p["selected"] == true);
    let mut done: Vec<String> = Vec::new();
    // Validate before changing anything.
    if chosen("settings") {
        rt.settings.as_ref().map(|s| s.validate()).transpose().map_err(|e| format!("settings: {e}"))?;
    }
    if chosen("settings") {
        if let Some(s) = rt.settings.clone() {
            apply_settings(inner, b, s, &who.name)?;
            done.push("settings".into());
        }
    }
    if chosen("auth") {
        if let (Some(a), Some(st)) = (auth, &inner.auth) {
            st.import(a)?;
            b.revalidate_subscriptions();
            done.push("auth".into());
        }
    }
    #[cfg(feature = "rules")]
    if chosen("rules") {
        if let Some(e) = &inner.rules {
            e.replace_all(rt.rules.clone().unwrap_or_default(), rt.connectors.clone().unwrap_or_default()).map_err(|e| e.to_string())?;
            if let Some(r) = &inner.runtime {
                r.save_rules(e.rule_configs(), e.connector_configs())?;
            }
            done.push("rules".into());
        }
    }
    if chosen("dashboard_users") {
        if let Some(list) = &rt.dashboard_users {
            let mut m = std::collections::HashMap::new();
            for v in list {
                let (Some(u), Some(h)) = (v["username"].as_str(), v["password_hash"].as_str()) else { continue };
                let cred = ScramCred::parse(h).map_err(|e| format!("dashboard user '{u}': {e}"))?;
                m.insert(u.to_string(), User { cred, role: if v["role"] == "admin" { Role::Admin } else { Role::Viewer }, from_config: false });
            }
            if !m.values().any(|u| u.role == Role::Admin) {
                return Err("dashboard logins in the backup have no admin; not restored".into());
            }
            *inner.users.lock().unwrap() = m;
            // Sessions of users that are gone or changed end.
            let users = inner.users.lock().unwrap();
            inner.sessions.lock().unwrap().retain(|_, s| users.get(&s.username).is_some_and(|u| u.role == s.role));
            drop(users);
            save_users(inner)?;
            done.push("dashboard_users".into());
        }
    }
    if chosen("network") {
        if let Some(r) = &inner.runtime {
            r.restore_network(rt.listeners.clone(), rt.cluster.clone())?;
            done.push("network".into());
        }
    }
    if chosen("bans") {
        for x in doc["bans"].as_array().into_iter().flatten() {
            let t = match (x["kind"].as_str(), x["value"].as_str()) {
                (Some("client_id"), Some(v)) => BanTarget::ClientId(v.into()),
                (Some("username"), Some(v)) => BanTarget::Username(v.into()),
                (Some("ip"), Some(v)) => match v.parse() {
                    Ok(ip) => BanTarget::Ip(ip),
                    Err(_) => continue,
                },
                _ => continue,
            };
            b.ban(t, x["seconds"].as_u64().map(Duration::from_secs), x["reason"].as_str().unwrap_or("restored"));
        }
        done.push("bans".into());
    }
    if chosen("retained") {
        let mut n = 0;
        for x in doc["retained"].as_array().into_iter().flatten() {
            let (Some(t), Some(p)) = (x["topic"].as_str(), x["payload"].as_str()) else { continue };
            let Ok(payload) = B64.decode(p) else { continue };
            let qos = QoS::from_u8(x["qos"].as_u64().unwrap_or(0) as u8).unwrap_or(QoS::AtMostOnce);
            if indimq::codec::valid_topic(t) {
                b.store_retained(Message::new(t, payload, qos, true, "$restore".into()));
                n += 1;
            }
        }
        info!(messages = n, "restored retained messages");
        done.push("retained".into());
    }
    if chosen("logs") {
        if let (Some(l), Some(f)) = (&inner.logs, &rt.log_filter) {
            if let Err(e) = l.set_filter(f) {
                warn!("restore: log filter ignored: {e}");
            } else if let Some(r) = &inner.runtime {
                let _ = r.save_log_filter(f.clone());
            }
            done.push("logs".into());
        }
    }
    info!(by = %who.name, sections = ?done, "dashboard: backup restored");
    Ok(json!({ "restored": done, "plan": summary }))
}
