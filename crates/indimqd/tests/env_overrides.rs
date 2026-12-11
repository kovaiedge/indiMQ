//! `INDIMQ__*` environment overrides and `INDIMQ_CONFIG`, through the real binary.

use std::{
    io::{BufRead, BufReader},
    net::TcpListener,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn bin() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_indimqd"));
    for (k, _) in std::env::vars() {
        if k.starts_with("INDIMQ") {
            c.env_remove(k);
        }
    }
    c
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

#[test]
fn check_with_overrides_and_errors() {
    let dir = std::env::temp_dir().join(format!("indimq-envtest-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = dir.join("indimq.toml");
    std::fs::write(&cfg, "[broker]\nmax_connections = 10\n\n[[listeners]]\nname = \"main\"\nbind = \"127.0.0.1:1883\"\n").unwrap();

    // INDIMQ_CONFIG instead of -c, plus overrides.
    let out = bin()
        .arg("--check")
        .env("INDIMQ_CONFIG", &cfg)
        .env("INDIMQ__BROKER__MAX_CONNECTIONS", "500")
        .env("INDIMQ__LISTENERS__MAIN__BIND", "127.0.0.1:2883")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(String::from_utf8_lossy(&out.stdout).contains("config OK"));

    // A wrong type is reported with where it came from.
    let out = bin().arg("--check").arg("-c").arg(&cfg).env("INDIMQ__BROKER__MAX_CONNECTIONS", "lots").output().unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("INDIMQ__* overrides"), "{err}");

    // Unknown keys are refused, as in the file.
    let out = bin().arg("--check").env("INDIMQ__BROKER__NO_SUCH_KEY", "1").output().unwrap();
    assert!(!out.status.success());
    std::fs::remove_dir_all(dir).ok();
}

#[test]
fn overrides_apply_to_a_running_broker() {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("indimq-envrun-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let secret = dir.join("secret");
    std::fs::write(&secret, "s3cret-value-from-a-file\n").unwrap();
    let mut child = bin()
        .env("INDIMQ__LISTENERS__0__BIND", format!("127.0.0.1:{port}"))
        .env("INDIMQ__AUTH__USERS__DEV__PASSWORD__FILE", &secret)
        .env("INDIMQ__BROKER__LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    let mut ok = false;
    while start.elapsed() < Duration::from_secs(10) {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            ok = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    child.kill().ok();
    let out = child.wait_with_output().unwrap();
    let log = String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    assert!(ok, "broker did not listen on the overridden port: {log}");
    // Keys are logged, values (secrets) are not.
    let line = BufReader::new(log.as_bytes()).lines().map_while(Result::ok).find(|l| l.contains("INDIMQ__")).unwrap_or_default();
    assert!(line.contains("auth.users.dev.password"), "{log}");
    assert!(!log.contains("s3cret-value"), "secret leaked to the log");
    std::fs::remove_dir_all(dir).ok();
}

#[test]
fn version_lists_features() {
    let out = bin().arg("-V").output().unwrap();
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(s.contains("features:") && s.contains("rules"), "{s}");
}

#[test]
fn token_helpers() {
    let out = bin().arg("--new-token").output().unwrap();
    let s = String::from_utf8_lossy(&out.stdout).to_string();
    let token = s.lines().next().unwrap().split('=').nth(1).unwrap().trim().to_string();
    let hash = s.lines().nth(1).unwrap().split('"').nth(1).unwrap().to_string();
    let out = bin().args(["--token-hash", &token]).output().unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), hash);
    assert_eq!(hash.len(), 64);
}
