//! Configuration overrides from environment variables, for containers and
//! Kubernetes, in the style of EMQX and NanoMQ.
//!
//! `INDIMQ__<SECTION>__<KEY>[__<KEY>...]=<value>` sets one key of the config
//! file. Names are matched case-insensitively and `__` separates the levels:
//!
//! ```text
//! INDIMQ__BROKER__MAX_CONNECTIONS=50000           [broker] max_connections
//! INDIMQ__LISTENERS__MQTTS__BIND=0.0.0.0:8883     [[listeners]] name = "mqtts"
//! INDIMQ__AUTH__USERS__SENSOR1__PASSWORD_HASH=... [[auth.users]] username = "sensor1"
//! INDIMQ__LISTENERS__0__BIND=0.0.0.0:1883         first [[listeners]] entry
//! INDIMQ__CLUSTER__SECRET__FILE=/run/secrets/c    value read from a file
//! ```
//!
//! An element of an array of tables (`[[listeners]]`, `[[auth.users]]`, ...)
//! is picked by its `name`, `username` or `id` (`-` in names is written `_`),
//! or by its index; one that does not exist yet is created. Values are TOML
//! (`true`, `5`, `["a", "b"]`); anything that does not parse as TOML, or that
//! replaces a string, stays a string. Quote a value (`'"0123"'`) to force a
//! string where the file has no value yet.

use toml::{Table, Value};

/// Prefix of override variables.
pub const PREFIX: &str = "INDIMQ__";

/// Arrays of tables, and the key that names their elements.
const ARRAYS: &[(&str, &str)] = &[
    ("listeners", "name"),
    ("connectors", "name"),
    ("rules", "name"),
    ("rewrite", "source"),
    ("auto_subscribe", "topic"),
    ("auth.users", "username"),
    ("auth.acl", "id"),
    ("dashboard.users", "username"),
    ("dashboard.api_tokens", "name"),
    ("api.tokens", "name"),
];

/// Apply every `INDIMQ__*` variable to `doc`. Returns the config keys that were
/// set (never their values, which may be secrets), sorted.
pub fn apply(doc: &mut Table, vars: impl IntoIterator<Item = (String, String)>) -> Result<Vec<String>, String> {
    let mut vars: Vec<(String, String)> = vars.into_iter().filter(|(k, _)| k.starts_with(PREFIX)).collect();
    vars.sort(); // deterministic: index 0 before 1, etc.
    let mut applied = Vec::new();
    for (name, raw) in vars {
        let (path, value) = match name.strip_suffix("__FILE") {
            Some(p) => {
                let v = std::fs::read_to_string(&raw).map_err(|e| format!("{name}: cannot read {raw}: {e}"))?;
                (p.to_string(), v.trim_end_matches(['\r', '\n']).to_string())
            }
            None => (name.clone(), raw),
        };
        let segs: Vec<String> = path[PREFIX.len()..].split("__").map(str::to_ascii_lowercase).collect();
        if segs.iter().any(String::is_empty) {
            return Err(format!("{name}: empty level in the name (use __ only between levels)"));
        }
        let key = set(doc, &segs, &value).map_err(|e| format!("{name}: {e}"))?;
        applied.push(key);
    }
    Ok(applied)
}

fn norm(s: &str) -> String {
    s.to_ascii_lowercase().replace('-', "_")
}

/// Set one value; returns its dotted config path.
fn set(doc: &mut Table, segs: &[String], value: &str) -> Result<String, String> {
    let mut table = doc;
    let mut path = String::new();
    let mut i = 0;
    loop {
        let seg = &segs[i];
        let dotted = if path.is_empty() { seg.clone() } else { format!("{path}.{seg}") };
        if i == segs.len() - 1 {
            let v = parse(value, table.get(seg));
            table.insert(seg.clone(), v);
            return Ok(dotted);
        }
        let array_key = ARRAYS.iter().find(|(p, _)| *p == strip_indexes(&dotted)).map(|(_, k)| *k);
        let entry = table.entry(seg.clone()).or_insert_with(|| if array_key.is_some() { Value::Array(Vec::new()) } else { Value::Table(Table::new()) });
        match entry {
            Value::Table(t) => {
                table = t;
                path = dotted;
                i += 1;
            }
            Value::Array(items) => {
                // The next level picks an element.
                let pick = &segs[i + 1];
                if i + 1 == segs.len() - 1 {
                    return Err(format!("'{dotted}' is a list: name an element ({dotted}__<name or index>__<key>)"));
                }
                let pos = match pick.parse::<usize>() {
                    Ok(n) if n < items.len() => n,
                    Ok(n) if n == items.len() => {
                        items.push(Value::Table(Table::new()));
                        n
                    }
                    Ok(n) => return Err(format!("'{dotted}' has {} entries; index {n} would leave a gap", items.len())),
                    Err(_) => match items.iter().position(|it| element_name(it).is_some_and(|n| norm(n) == *pick)) {
                        Some(p) => p,
                        None => {
                            let key = array_key.unwrap_or("name");
                            let mut t = Table::new();
                            t.insert(key.into(), Value::String(pick.clone()));
                            items.push(Value::Table(t));
                            items.len() - 1
                        }
                    },
                };
                let Value::Table(t) = &mut items[pos] else { return Err(format!("'{dotted}' is not a list of tables")) };
                table = t;
                path = format!("{dotted}.{pick}");
                i += 2;
            }
            _ => return Err(format!("'{dotted}' is a value, not a section")),
        }
    }
}

fn element_name(v: &Value) -> Option<&str> {
    let t = v.as_table()?;
    ["name", "username", "id"].iter().find_map(|k| t.get(*k).and_then(Value::as_str))
}

/// `listeners.mqtts.tls` -> `listeners.tls`: array paths without the element.
fn strip_indexes(dotted: &str) -> String {
    let parts: Vec<&str> = dotted.split('.').collect();
    let mut out: Vec<&str> = Vec::new();
    let mut i = 0;
    while i < parts.len() {
        out.push(parts[i]);
        let so_far = out.join(".");
        i += if ARRAYS.iter().any(|(p, _)| *p == so_far) { 2 } else { 1 };
    }
    out.join(".")
}

fn parse(raw: &str, existing: Option<&Value>) -> Value {
    if matches!(existing, Some(Value::String(_))) {
        // A quoted value still loses its quotes.
        if let Ok(Value::String(s)) = parse_toml(raw) {
            return Value::String(s);
        }
        return Value::String(raw.to_string());
    }
    parse_toml(raw).unwrap_or_else(|_| Value::String(raw.to_string()))
}

fn parse_toml(raw: &str) -> Result<Value, ()> {
    let t: Table = toml::from_str(&format!("v = {raw}")).map_err(|_| ())?;
    t.get("v").cloned().ok_or(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(toml_src: &str, vars: &[(&str, &str)]) -> Result<(Table, Vec<String>), String> {
        let mut doc: Table = toml::from_str(toml_src).unwrap();
        let keys = apply(&mut doc, vars.iter().map(|(k, v)| (k.to_string(), v.to_string())))?;
        Ok((doc, keys))
    }

    #[test]
    fn scalars_and_types() {
        let (d, keys) = run(
            "[broker]\nlog = \"info\"\n",
            &[
                ("INDIMQ__BROKER__MAX_CONNECTIONS", "5000"),
                ("INDIMQ__BROKER__ALLOW_ANONYMOUS", "true"),
                ("INDIMQ__BROKER__LOG", "debug"),
                ("INDIMQ__BROKER__KEEP_ALIVE_MULTIPLIER", "1.5"),
                ("PATH", "/usr/bin"),
                ("INDIMQ_MCP_TOKEN", "x"),
            ],
        )
        .unwrap();
        let b = d["broker"].as_table().unwrap();
        assert_eq!(b["max_connections"].as_integer(), Some(5000));
        assert_eq!(b["allow_anonymous"].as_bool(), Some(true));
        assert_eq!(b["log"].as_str(), Some("debug"));
        assert_eq!(b["keep_alive_multiplier"].as_float(), Some(1.5));
        assert_eq!(keys, ["broker.allow_anonymous", "broker.keep_alive_multiplier", "broker.log", "broker.max_connections"]);
    }

    #[test]
    fn strings_stay_strings() {
        let (d, _) = run(
            "[cluster]\nsecret = \"old\"\n",
            &[("INDIMQ__CLUSTER__SECRET", "12345678901234567"), ("INDIMQ__CLUSTER__NODE_NAME", "\"0042\""), ("INDIMQ__CLUSTER__BIND", "0.0.0.0:7883")],
        )
        .unwrap();
        let c = d["cluster"].as_table().unwrap();
        assert_eq!(c["secret"].as_str(), Some("12345678901234567"));
        assert_eq!(c["node_name"].as_str(), Some("0042"));
        assert_eq!(c["bind"].as_str(), Some("0.0.0.0:7883"));
    }

    #[test]
    fn arrays_and_lists() {
        let (d, _) = run("", &[("INDIMQ__CLUSTER__PEERS", r#"["a:7883", "b:7883"]"#)]).unwrap();
        assert_eq!(d["cluster"]["peers"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn array_elements_by_name_index_and_new() {
        let src = "[[listeners]]\nname = \"mqtt-tls\"\nbind = \"127.0.0.1:8883\"\n[[listeners]]\nname = \"plain\"\nbind = \"127.0.0.1:1883\"\n";
        let (d, keys) = run(
            src,
            &[
                ("INDIMQ__LISTENERS__MQTT_TLS__BIND", "0.0.0.0:8883"),
                ("INDIMQ__LISTENERS__1__BIND", "0.0.0.0:1883"),
                ("INDIMQ__LISTENERS__WS__BIND", "0.0.0.0:8083"),
                ("INDIMQ__LISTENERS__WS__TYPE", "ws"),
            ],
        )
        .unwrap();
        let l = d["listeners"].as_array().unwrap();
        assert_eq!(l.len(), 3);
        assert_eq!(l[0]["bind"].as_str(), Some("0.0.0.0:8883"));
        assert_eq!(l[1]["bind"].as_str(), Some("0.0.0.0:1883"));
        assert_eq!(l[2]["name"].as_str(), Some("ws"));
        assert_eq!(l[2]["type"].as_str(), Some("ws"));
        assert!(keys.contains(&"listeners.mqtt_tls.bind".to_string()));
    }

    #[test]
    fn new_users_get_username_key() {
        let (d, _) = run("", &[("INDIMQ__AUTH__USERS__SENSOR1__PASSWORD_HASH", "SCRAM-SHA-256$4096:abc$x:y"), ("INDIMQ__AUTH__ACL_DEFAULT", "deny")]).unwrap();
        let u = &d["auth"]["users"].as_array().unwrap()[0];
        assert_eq!(u["username"].as_str(), Some("sensor1"));
        assert_eq!(u["password_hash"].as_str(), Some("SCRAM-SHA-256$4096:abc$x:y"));
        assert_eq!(d["auth"]["acl_default"].as_str(), Some("deny"));
    }

    #[test]
    fn nested_table_inside_element() {
        let (d, _) = run("", &[("INDIMQ__CONNECTORS__CLOUD__QUEUE", "100"), ("INDIMQ__CONNECTORS__CLOUD__KIND__TYPE", "mqtt")]).unwrap();
        let c = &d["connectors"].as_array().unwrap()[0];
        assert_eq!(c["name"].as_str(), Some("cloud"));
        assert_eq!(c["queue"].as_integer(), Some(100));
        assert_eq!(c["kind"]["type"].as_str(), Some("mqtt"));
    }

    #[test]
    fn value_from_file() {
        let dir = std::env::temp_dir().join(format!("indimq-env-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("secret");
        std::fs::write(&f, "s3cret-from-file\n").unwrap();
        let (d, keys) = run("", &[("INDIMQ__CLUSTER__SECRET__FILE", f.to_str().unwrap())]).unwrap();
        assert_eq!(d["cluster"]["secret"].as_str(), Some("s3cret-from-file"));
        assert_eq!(keys, ["cluster.secret"]);
        assert!(run("", &[("INDIMQ__CLUSTER__SECRET__FILE", "/nonexistent/x")]).is_err());
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn errors() {
        assert!(run("", &[("INDIMQ__BROKER____LOG", "x")]).is_err());
        assert!(run("[broker]\nlog = \"info\"\n", &[("INDIMQ__BROKER__LOG__LEVEL", "x")]).is_err());
        assert!(run("", &[("INDIMQ__LISTENERS__0", "x")]).is_err());
        assert!(run("", &[("INDIMQ__LISTENERS__3__BIND", "x")]).is_err());
    }
}
