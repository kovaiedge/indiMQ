//! The committed JSON Schema (and the reference generated from it) must match
//! what this build of indimqd accepts.

use std::process::Command;

#[test]
fn committed_schema_is_current() {
    let out = Command::new(env!("CARGO_BIN_EXE_indimqd")).arg("--print-schema").output().unwrap();
    assert!(out.status.success());
    let now: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../schemas/indimq.schema.json");
    let committed: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert!(
        now == committed,
        "schemas/indimq.schema.json is out of date: run `cargo run -p indimqd -- --print-schema > schemas/indimq.schema.json && python3 website/gen-config.py`"
    );
    let out = Command::new(env!("CARGO_BIN_EXE_indimqd")).args(["--print-schema", "settings"]).output().unwrap();
    let now_s: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../schemas/indimq-settings.schema.json");
    let committed_s: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert!(
        now_s == committed_s,
        "schemas/indimq-settings.schema.json is out of date: run `cargo run -p indimqd -- --print-schema settings > schemas/indimq-settings.schema.json`"
    );
    for (k, v) in now_s["properties"].as_object().unwrap() {
        assert!(v["description"].as_str().is_some_and(|d| !d.is_empty()), "settings.{k} has no description");
    }
    // Every section of the root is documented.
    for (k, v) in now["properties"].as_object().unwrap() {
        assert!(v["description"].as_str().is_some_and(|d| !d.is_empty()), "section {k} has no description");
    }
    // ...and every key of every section.
    for (name, def) in now["$defs"].as_object().unwrap() {
        for (k, v) in def["properties"].as_object().into_iter().flatten() {
            if k == "type" && v.get("const").is_some() {
                continue;
            }
            assert!(v["description"].as_str().is_some_and(|d| !d.is_empty()), "{name}.{k} has no description");
        }
    }
}
