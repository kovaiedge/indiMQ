//! The `indimq` binary against an in-process broker.

use std::{process::Stdio, time::Duration};

use indimq::{Broker, Config, ListenerConfig, Running};
use indimq_client::{Client, QoS};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

const T: Duration = Duration::from_secs(10);

async fn broker() -> (Running, u16) {
    let cfg = Config { listeners: vec![ListenerConfig::tcp("tcp", "127.0.0.1:0".parse().unwrap())], sys_interval: None, ..Default::default() };
    let r = Broker::builder().config(cfg).build().start().await.unwrap();
    let port = r.local_addrs[0].port();
    (r, port)
}

fn cli(port: u16, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_indimq"));
    c.args(&args[..1]).args(["-h", "127.0.0.1", "-p", &port.to_string()]).args(&args[1..]);
    c.env_remove("INDIMQ_USERNAME").env_remove("INDIMQ_PASSWORD").kill_on_drop(true);
    c
}

/// Run to the end; (exit code, stdout, stderr).
async fn run(mut c: Command) -> (i32, String, String) {
    let out = timeout(T, c.output()).await.expect("indimq timed out").unwrap();
    (out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stdout).into(), String::from_utf8_lossy(&out.stderr).into())
}

/// Start `indimq sub` and give it time to subscribe.
async fn spawn_sub(port: u16, args: &[&str]) -> tokio::process::Child {
    let mut c = cli(port, &[&["sub"], args].concat());
    let child = c.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    child
}

async fn finish(child: tokio::process::Child) -> (i32, String, String) {
    let out = timeout(T, child.wait_with_output()).await.expect("indimq sub did not exit").unwrap();
    (out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stdout).into(), String::from_utf8_lossy(&out.stderr).into())
}

#[tokio::test(flavor = "multi_thread")]
async fn pub_sub_round_trip_and_formats() {
    let (_b, port) = broker().await;
    let sub = spawn_sub(port, &["-t", "plant/#", "-C", "3", "-v", "-q", "1"]).await;
    for (t, m) in [("plant/a", "1"), ("plant/b/c", "hello world"), ("plant/a", "3")] {
        let (code, _, err) = run(cli(port, &["pub", "-t", t, "-m", m, "-q", "1"])).await;
        assert_eq!(code, 0, "{err}");
    }
    let (code, out, err) = finish(sub).await;
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "plant/a 1\nplant/b/c hello world\nplant/a 3\n");

    // -F, MQTT 5 properties, and --json.
    let sub = spawn_sub(port, &["-t", "f/x", "-C", "1", "-F", "%t|%p|%x|%l|%q|%r|%C|%P"]).await;
    let (code, _, err) = run(cli(port, &["pub", "-t", "f/x", "-m", "AB", "-q", "2", "--content-type", "text/plain", "-D", "k=v"])).await;
    assert_eq!(code, 0, "{err}");
    assert_eq!(finish(sub).await.1, "f/x|AB|4142|2|0|0|text/plain|k=v\n");
    let sub = spawn_sub(port, &["-t", "j/#", "-C", "2", "--json"]).await;
    run(cli(port, &["pub", "-t", "j/1", "-m", r#"{"temp":21.5}"#])).await;
    run(cli(port, &["pub", "-t", "j/2", "-m", "plain"])).await;
    let out = finish(sub).await.1;
    let lines: Vec<serde_json::Value> = out.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(lines[0]["payload"]["temp"], 21.5);
    assert_eq!(lines[0]["topic"], "j/1");
    assert_eq!(lines[1]["payload"], "plain");
    assert!(lines[1]["tst"].as_str().unwrap().ends_with('Z'));
}

#[tokio::test(flavor = "multi_thread")]
async fn stdin_lines_files_repeat_and_filter_out() {
    let (_b, port) = broker().await;
    let sub = spawn_sub(port, &["-t", "l/#", "-T", "l/skip", "-C", "5"]).await;
    let mut p = cli(port, &["pub", "-t", "l/x", "-l"]).stdin(Stdio::piped()).stdout(Stdio::null()).spawn().unwrap();
    p.stdin.as_mut().unwrap().write_all(b"one\ntwo\n").await.unwrap();
    drop(p.stdin.take());
    assert!(timeout(T, p.wait()).await.unwrap().unwrap().success());
    run(cli(port, &["pub", "-t", "l/skip", "-m", "hidden"])).await;
    let file = std::env::temp_dir().join(format!("indimq-cli-{}.txt", std::process::id()));
    std::fs::write(&file, "from file").unwrap();
    run(cli(port, &["pub", "-t", "l/f", "-f", file.to_str().unwrap()])).await;
    run(cli(port, &["pub", "-t", "l/r", "-m", "again", "--repeat", "2", "--repeat-delay", "0.05"])).await;
    std::fs::remove_file(file).ok();
    assert_eq!(finish(sub).await.1, "one\ntwo\nfrom file\nagain\nagain\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn retained_options() {
    let (_b, port) = broker().await;
    for (t, m) in [("r/1", "a"), ("r/2", "b")] {
        assert_eq!(run(cli(port, &["pub", "-t", t, "-m", m, "-r"])).await.0, 0);
    }
    // --retained-only prints the retained messages and exits at the first live one.
    let sub = spawn_sub(port, &["-t", "r/#", "--retained-only", "-F", "%t=%p:%r"]).await;
    run(cli(port, &["pub", "-t", "r/live", "-m", "x"])).await;
    let (code, out, _) = finish(sub).await;
    assert_eq!(code, 0);
    let mut lines: Vec<&str> = out.lines().collect();
    lines.sort();
    assert_eq!(lines, ["r/1=a:1", "r/2=b:1"]);
    // -R skips them.
    let sub = spawn_sub(port, &["-t", "r/#", "-R", "-C", "1"]).await;
    run(cli(port, &["pub", "-t", "r/3", "-m", "live"])).await;
    assert_eq!(finish(sub).await.1, "live\n");
    // --remove-retained clears them.
    let (code, _, _) = run(cli(port, &["sub", "-t", "r/#", "--remove-retained", "-W", "1"])).await;
    assert_eq!(code, 0);
    let (code, out, _) = run(cli(port, &["sub", "-t", "r/#", "--retained-only", "-W", "1"])).await;
    assert_eq!((code, out.as_str()), (0, ""));
}

#[tokio::test(flavor = "multi_thread")]
async fn timeouts_errors_and_exit_codes() {
    let (_b, port) = broker().await;
    // -W with -C not reached: exit 27, as mosquitto_sub.
    assert_eq!(run(cli(port, &["sub", "-t", "none", "-C", "1", "-W", "1"])).await.0, 27);
    assert_eq!(run(cli(port, &["sub", "-t", "none", "-W", "1"])).await.0, 0);
    assert_eq!(run(cli(port, &["sub", "-t", "x", "-E"])).await.0, 0);
    let (code, _, err) = run(cli(port, &["pub", "-t", "x"])).await;
    assert_eq!(code, 1);
    assert!(err.contains("no payload"), "{err}");
    let (code, _, err) = run(cli(port, &["pub", "-m", "x"])).await;
    assert!(code == 1 && err.contains("no topic"), "{err}");
    let (code, _, err) = run(cli(port, &["pub", "-t", "a/#", "-m", "x"])).await;
    assert_eq!(code, 1, "{err}");
    let (code, _, err) = run(cli(port, &["pub", "-t", "x", "-m", "x", "--cafile", "/x"])).await;
    assert!(code == 1 && err.contains("not TLS"), "{err}");
    // Nothing listens on port 1.
    let mut c = Command::new(env!("CARGO_BIN_EXE_indimq"));
    c.args(["pub", "-h", "127.0.0.1", "-p", "1", "-t", "x", "-m", "x", "--connect-timeout", "2"]);
    let (code, _, err) = run(c).await;
    assert!(code == 1 && err.contains("cannot connect"), "{err}");
    // MQTT 3.1.1.
    let sub = spawn_sub(port, &["-t", "v3", "-C", "1", "-V", "mqttv311"]).await;
    run(cli(port, &["pub", "-t", "v3", "-m", "old", "-V", "311"])).await;
    assert_eq!(finish(sub).await.1, "old\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn url_with_topic_and_credentials() {
    let (_b, port) = broker().await;
    let url = format!("mqtt://user:pass@127.0.0.1:{port}/u/topic");
    let mut s = Command::new(env!("CARGO_BIN_EXE_indimq"));
    s.args(["sub", "-L", &url, "-C", "1"]).stdout(Stdio::piped()).kill_on_drop(true);
    let sub = s.spawn().unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let mut p = Command::new(env!("CARGO_BIN_EXE_indimq"));
    p.args(["pub", "-L", &url, "-m", "via url"]);
    assert_eq!(run(p).await.0, 0);
    assert_eq!(finish(sub).await.1, "via url\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn request_response() {
    let (_b, port) = broker().await;
    let svc = Client::connect(&format!("mqtt://127.0.0.1:{port}"), "svc").await.unwrap();
    let mut reqs = svc.subscribe("svc/echo", QoS::AtLeastOnce).await.unwrap();
    tokio::spawn(async move {
        while let Some(m) = reqs.recv().await {
            let reply = format!("echo:{}", m.payload_str().unwrap_or(""));
            svc.respond(&m, reply).send().await.unwrap();
        }
    });
    let (code, out, err) = run(cli(port, &["req", "-t", "svc/echo", "-m", "hi"])).await;
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "echo:hi\n");
    let (code, _, _) = run(cli(port, &["req", "-t", "svc/nobody", "-m", "hi", "-W", "1"])).await;
    assert_eq!(code, 27);
}

#[tokio::test(flavor = "multi_thread")]
async fn busybox_style_names() {
    let (_b, port) = broker().await;
    let dir = std::env::temp_dir().join(format!("indimq-cli-bin-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let link = dir.join("indimq_pub");
    std::fs::copy(env!("CARGO_BIN_EXE_indimq"), &link).unwrap();
    let sub = spawn_sub(port, &["-t", "bb", "-C", "1"]).await;
    let mut c = Command::new(&link);
    c.args(["-h", "127.0.0.1", "-p", &port.to_string(), "-t", "bb", "-m", "busybox"]);
    assert_eq!(run(c).await.0, 0);
    assert_eq!(finish(sub).await.1, "busybox\n");
    std::fs::remove_dir_all(dir).ok();
}
