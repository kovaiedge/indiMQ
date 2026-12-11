//! Every config under examples/ must pass `indimqd --check`.

use std::{path::Path, process::Command};

use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};

fn certs(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_p = CertificateParams::new(vec![]).unwrap();
    ca_p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_p.distinguished_name.push(DnType::CommonName, "examples CA");
    let ca = ca_p.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::from_params(&ca_p, &ca_key);
    let names = vec!["localhost".into(), "indimq-cluster".into(), "127.0.0.1".into()];
    let sk = KeyPair::generate().unwrap();
    let srv = CertificateParams::new(names).unwrap().signed_by(&sk, &issuer).unwrap();
    let ck = KeyPair::generate().unwrap();
    let cli = CertificateParams::new(vec!["device-001".into()]).unwrap().signed_by(&ck, &issuer).unwrap();
    for (n, v) in
        [("ca.pem", ca.pem()), ("server.pem", srv.pem()), ("server.key", sk.serialize_pem()), ("client.pem", cli.pem()), ("client.key", ck.serialize_pem())]
    {
        std::fs::write(dir.join(n), v).unwrap();
    }
}

fn tomls(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            tomls(&p, out);
        } else if p.extension().is_some_and(|x| x == "toml") && p.file_name().unwrap() != "Cargo.toml" {
            out.push(p);
        }
    }
}

#[test]
fn every_example_config_passes_check() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let mut files = Vec::new();
    tomls(&root, &mut files);
    files.sort();
    assert!(files.len() >= 18, "found only {} example configs", files.len());
    let work = std::env::temp_dir().join(format!("indimq-examples-{}", std::process::id()));
    certs(&work.join("certs"));
    std::fs::create_dir_all(work.join("data")).unwrap();
    let mut failed = Vec::new();
    for f in &files {
        // Fixed ports bound during --check (dashboard, MQTT-SN) become ephemeral.
        let text = std::fs::read_to_string(f).unwrap().replace(":18083\"", ":0\"").replace(":1884\"", ":0\"");
        let cfg = work.join("config.toml");
        std::fs::write(&cfg, text).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_indimqd")).arg("-c").arg(&cfg).arg("--check").current_dir(&work).output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() || !stdout.contains("config OK") {
            failed.push(format!("{}: {}{}", f.strip_prefix(&root).unwrap().display(), stdout, String::from_utf8_lossy(&out.stderr)));
        }
    }
    assert!(failed.is_empty(), "example configs failed --check:\n{}", failed.join("\n"));
}
