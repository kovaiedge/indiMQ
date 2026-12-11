//! `indimq`: a command-line MQTT client, in the spirit of `mosquitto_pub` and
//! `mosquitto_sub`, with the same short options where they exist.
//!
//! ```text
//! indimq pub -t plant/line1/temp -m 21.5 -q 1
//! indimq sub -t 'plant/#' -v
//! indimq req -t svc/time -m now
//! ```
//!
//! Installed (or symlinked) as `indimq_pub`, `indimq_sub` or `indimq_req`, the
//! binary runs that command directly.

mod format;
mod tls;

use std::{
    io::{IsTerminal, Read, Write},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use clap::{ArgAction, Args, Parser, Subcommand};
use indimq_client::{Client, ClientBuilder, Event, Limit, Message, Properties, QoS, Reconnect, SubOptions, TlsOptions, Will};
use tokio::io::AsyncBufReadExt;

/// Exit code when `-W` runs out before the expected messages arrived (as mosquitto_sub).
const EXIT_TIMEOUT: u8 = 27;

#[derive(Parser, Debug)]
#[command(name = "indimq", version, about = "MQTT command-line client: publish, subscribe, request/response", disable_help_subcommand = true)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Publish one message, a file, stdin or one message per line (like mosquitto_pub).
    #[command(name = "pub", visible_alias = "publish", disable_help_flag = true)]
    Pub(PubArgs),
    /// Subscribe and print messages (like mosquitto_sub).
    #[command(name = "sub", visible_alias = "subscribe", disable_help_flag = true)]
    Sub(SubArgs),
    /// Send an MQTT 5 request and print the response (like mosquitto_rr).
    #[command(name = "req", visible_alias = "rr", disable_help_flag = true)]
    Req(ReqArgs),
}

/// Connection options shared by all commands.
#[derive(Args, Debug, Clone)]
struct Conn {
    /// Broker host.
    #[arg(short = 'h', long, default_value = "localhost", help_heading = "Connection")]
    host: String,
    /// Broker port (default: 1883, 8883 with --tls).
    #[arg(short = 'p', long, help_heading = "Connection")]
    port: Option<u16>,
    /// Broker URL instead of -h/-p: mqtt://, mqtts://, ws://, wss://, quic://, unix:///path.
    /// `user:password@` sets the credentials; for mqtt(s) and quic the path is the topic.
    #[arg(short = 'L', long, help_heading = "Connection")]
    url: Option<String>,
    /// Client ID (default: "indimq-" and 12 random hex digits).
    #[arg(short = 'i', long = "id", help_heading = "Connection")]
    id: Option<String>,
    /// Client ID prefix; a random suffix is added.
    #[arg(short = 'I', long = "id-prefix", help_heading = "Connection")]
    id_prefix: Option<String>,
    /// Username.
    #[arg(short = 'u', long, env = "INDIMQ_USERNAME", help_heading = "Connection")]
    username: Option<String>,
    /// Password (or INDIMQ_PASSWORD).
    #[arg(short = 'P', long = "pw", env = "INDIMQ_PASSWORD", hide_env_values = true, help_heading = "Connection")]
    password: Option<String>,
    /// Keep-alive in seconds.
    #[arg(short = 'k', long, default_value_t = 60, help_heading = "Connection")]
    keepalive: u16,
    /// MQTT version: 5 (mqttv5) or 311 (mqttv311).
    #[arg(short = 'V', long = "protocol-version", default_value = "5", value_parser = parse_version, help_heading = "Connection")]
    version: u8,
    /// Keep the session (no clean start); use with a fixed -i and -x.
    #[arg(short = 'c', long = "disable-clean-session", help_heading = "Connection")]
    no_clean: bool,
    /// Session expiry in seconds (MQTT 5).
    #[arg(short = 'x', long = "session-expiry", help_heading = "Connection")]
    session_expiry: Option<u32>,
    /// Seconds to wait for the connection.
    #[arg(long = "connect-timeout", default_value_t = 10, help_heading = "Connection")]
    connect_timeout: u64,
    /// Reconnect when the connection drops (sub, and pub -l).
    #[arg(long, help_heading = "Connection")]
    reconnect: bool,

    /// Use TLS (mqtts://) with -h/-p.
    #[arg(long, help_heading = "TLS")]
    tls: bool,
    /// CA certificates (PEM) to trust instead of the built-in roots.
    #[arg(long, help_heading = "TLS")]
    cafile: Option<PathBuf>,
    /// Client certificate chain (PEM), for mutual TLS.
    #[arg(long, requires = "key", help_heading = "TLS")]
    cert: Option<PathBuf>,
    /// Client private key (PEM).
    #[arg(long, requires = "cert", help_heading = "TLS")]
    key: Option<PathBuf>,
    /// Name to verify in the server certificate (default: the host).
    #[arg(long = "tls-server-name", help_heading = "TLS")]
    server_name: Option<String>,
    /// Do not verify the server certificate. Testing only.
    #[arg(long, help_heading = "TLS")]
    insecure: bool,
    /// TLS key exchange: classic, hybrid (X25519MLKEM768) or pq-only.
    #[cfg(feature = "pq")]
    #[arg(long = "key-exchange", default_value = "classic", help_heading = "TLS")]
    key_exchange: String,

    /// Will topic: published by the broker if this client vanishes.
    #[arg(long = "will-topic", help_heading = "Will")]
    will_topic: Option<String>,
    /// Will payload.
    #[arg(long = "will-payload", requires = "will_topic", default_value = "", help_heading = "Will")]
    will_payload: String,
    /// Will QoS.
    #[arg(long = "will-qos", default_value_t = 0, value_parser = clap::value_parser!(u8).range(0..=2), help_heading = "Will")]
    will_qos: u8,
    /// Retain the will.
    #[arg(long = "will-retain", help_heading = "Will")]
    will_retain: bool,
    /// Seconds the broker waits before sending the will (MQTT 5).
    #[arg(long = "will-delay", help_heading = "Will")]
    will_delay: Option<u32>,

    /// Print connection events and client logs to stderr.
    #[arg(short = 'd', long, help_heading = "Output")]
    debug: bool,
    /// Print no errors.
    #[arg(long, help_heading = "Output")]
    quiet: bool,
    /// Print help.
    #[arg(long, action = ArgAction::Help)]
    help: Option<bool>,
}

/// Where the payload comes from (one at most; default `-m ""` is refused).
#[derive(Args, Debug, Clone)]
#[group(multiple = false)]
struct Payload {
    /// Message payload.
    #[arg(short = 'm', long = "message", help_heading = "Message")]
    message: Option<String>,
    /// Send this file as the payload.
    #[arg(short = 'f', long = "file", help_heading = "Message")]
    file: Option<PathBuf>,
    /// Read the payload from stdin, until end of file.
    #[arg(short = 's', long = "stdin-file", help_heading = "Message")]
    stdin_file: bool,
    /// Read stdin; send each line as one message.
    #[arg(short = 'l', long = "stdin-line", help_heading = "Message")]
    stdin_line: bool,
    /// Send an empty payload (with -r: delete the retained message).
    #[arg(short = 'n', long = "null-message", help_heading = "Message")]
    null: bool,
}

/// MQTT 5 publish properties.
#[derive(Args, Debug, Clone)]
struct PubProps {
    /// Content type, e.g. application/json.
    #[arg(long = "content-type", help_heading = "Message")]
    content_type: Option<String>,
    /// User property, as name=value (repeatable).
    #[arg(short = 'D', long = "prop", value_parser = parse_prop, help_heading = "Message")]
    props: Vec<(String, String)>,
    /// Message expiry in seconds.
    #[arg(long = "message-expiry", help_heading = "Message")]
    message_expiry: Option<u32>,
}

#[derive(Args, Debug)]
struct PubArgs {
    #[command(flatten)]
    conn: Conn,
    /// Topic to publish to.
    #[arg(short = 't', long, help_heading = "Message")]
    topic: Option<String>,
    #[command(flatten)]
    payload: Payload,
    #[command(flatten)]
    props: PubProps,
    /// QoS.
    #[arg(short = 'q', long, default_value_t = 0, value_parser = clap::value_parser!(u8).range(0..=2), help_heading = "Message")]
    qos: u8,
    /// Retain the message.
    #[arg(short = 'r', long, help_heading = "Message")]
    retain: bool,
    /// Response topic (MQTT 5).
    #[arg(long = "response-topic", help_heading = "Message")]
    response_topic: Option<String>,
    /// Correlation data (MQTT 5).
    #[arg(long = "correlation-data", help_heading = "Message")]
    correlation: Option<String>,
    /// Publish the message this many times.
    #[arg(long, default_value_t = 1, help_heading = "Message")]
    repeat: u64,
    /// Seconds between repeats (fractions allowed).
    #[arg(long = "repeat-delay", default_value_t = 0.0, help_heading = "Message")]
    repeat_delay: f64,
}

#[derive(Args, Debug)]
struct SubArgs {
    #[command(flatten)]
    conn: Conn,
    /// Topic filter (repeatable).
    #[arg(short = 't', long = "topic", help_heading = "Subscription")]
    topics: Vec<String>,
    /// Do not print messages on topics matching this filter (repeatable).
    #[arg(short = 'T', long = "filter-out", help_heading = "Subscription")]
    filter_out: Vec<String>,
    /// QoS of the subscription.
    #[arg(short = 'q', long, default_value_t = 0, value_parser = clap::value_parser!(u8).range(0..=2), help_heading = "Subscription")]
    qos: u8,
    /// Exit after this many messages.
    #[arg(short = 'C', long, help_heading = "Subscription")]
    count: Option<u64>,
    /// Exit after this many seconds (exit code 27 if -C was not reached).
    #[arg(short = 'W', long, help_heading = "Subscription")]
    timeout: Option<u64>,
    /// Do not print retained messages sent on subscribe.
    #[arg(short = 'R', long = "no-retained", help_heading = "Subscription")]
    no_retained: bool,
    /// Print only retained messages; exit at the first live one (or after -W).
    #[arg(long = "retained-only", help_heading = "Subscription")]
    retained_only: bool,
    /// Delete every retained message received (publish an empty retained message to its topic).
    #[arg(long = "remove-retained", help_heading = "Subscription")]
    remove_retained: bool,
    /// Exit as soon as the subscription is made.
    #[arg(short = 'E', long = "exit-after-sub", help_heading = "Subscription")]
    exit_after_sub: bool,
    /// Unsubscribe from this filter (repeatable); with -c and -i, clears a stored subscription.
    #[arg(short = 'U', long = "unsubscribe", help_heading = "Subscription")]
    unsubscribe: Vec<String>,
    /// Do not receive our own messages (MQTT 5 no local).
    #[arg(long = "nl", help_heading = "Subscription")]
    no_local: bool,
    /// Keep the retain flag as published (MQTT 5 retain as published).
    #[arg(long = "rap", help_heading = "Subscription")]
    rap: bool,
    /// Retain handling: 0 send retained, 1 only for new subscriptions, 2 never (MQTT 5).
    #[arg(long = "rh", default_value_t = 0, value_parser = clap::value_parser!(u8).range(0..=2), help_heading = "Subscription")]
    retain_handling: u8,
    /// Messages kept while the terminal is slow; the oldest are dropped past this.
    #[arg(long, default_value_t = 100_000, help_heading = "Subscription")]
    buffer: usize,
    #[command(flatten)]
    out: Output,
}

#[derive(Args, Debug, Clone)]
struct Output {
    /// Print "topic payload".
    #[arg(short = 'v', long, help_heading = "Output")]
    verbose: bool,
    /// Output format: %t topic, %p payload, %x payload hex, %l length, %q qos, %r retain,
    /// %I ISO 8601 time, %U unix time (ms), %C content type, %R response topic,
    /// %P user properties, %% percent; \n and \t escapes.
    #[arg(short = 'F', long, help_heading = "Output")]
    format: Option<String>,
    /// One JSON object per message.
    #[arg(long, conflicts_with = "format", help_heading = "Output")]
    json: bool,
    /// No newline after each message.
    #[arg(short = 'N', long = "no-eol", help_heading = "Output")]
    no_eol: bool,
}

#[derive(Args, Debug)]
struct ReqArgs {
    #[command(flatten)]
    conn: Conn,
    /// Request topic.
    #[arg(short = 't', long, help_heading = "Message")]
    topic: Option<String>,
    #[command(flatten)]
    payload: Payload,
    #[command(flatten)]
    props: PubProps,
    /// QoS of the request and the reply subscription.
    #[arg(short = 'q', long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(0..=2), help_heading = "Message")]
    qos: u8,
    /// Seconds to wait for the response (exit code 27 when it does not come).
    #[arg(short = 'W', long, default_value_t = 10, help_heading = "Message")]
    timeout: u64,
    #[command(flatten)]
    out: Output,
}

fn parse_version(s: &str) -> Result<u8, String> {
    match s.to_ascii_lowercase().as_str() {
        "5" | "mqttv5" | "v5" => Ok(5),
        "311" | "mqttv311" | "3.1.1" | "4" => Ok(4),
        "31" | "mqttv31" | "3.1" => Err("MQTT 3.1 is not supported; use 311 or 5".into()),
        _ => Err(format!("unknown MQTT version '{s}' (5 or 311)")),
    }
}

fn parse_prop(s: &str) -> Result<(String, String), String> {
    s.split_once('=').map(|(k, v)| (k.to_string(), v.to_string())).ok_or_else(|| format!("'{s}': use name=value"))
}

fn qos(n: u8) -> QoS {
    QoS::from_u8(n).unwrap_or(QoS::AtMostOnce)
}

/// An error that ends the program, with its exit code.
struct Fail(u8, String);

impl<E: std::fmt::Display> From<E> for Fail {
    fn from(e: E) -> Fail {
        Fail(1, e.to_string())
    }
}

type Res<T> = Result<T, Fail>;

fn main() -> ExitCode {
    // `indimq_pub ...` (symlink or copy) means `indimq pub ...`.
    let mut args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    let prog = args.first().and_then(|a| PathBuf::from(a).file_stem().map(|s| s.to_string_lossy().to_string())).unwrap_or_default();
    for cmd in ["pub", "sub", "req", "rr"] {
        if prog.ends_with(&format!("_{cmd}")) || prog.ends_with(&format!("-{cmd}")) {
            args.insert(1, cmd.into());
            break;
        }
    }
    let cli = Cli::parse_from(args);
    let conn = match &cli.cmd {
        Cmd::Pub(a) => &a.conn,
        Cmd::Sub(a) => &a.conn,
        Cmd::Req(a) => &a.conn,
    };
    let quiet = conn.quiet;
    if conn.debug {
        let _ = tracing_subscriber::fmt().with_writer(std::io::stderr).with_env_filter("indimq_client=debug").try_init();
    }
    let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("indimq: {e}");
            return ExitCode::FAILURE;
        }
    };
    let res = rt.block_on(async move {
        match cli.cmd {
            Cmd::Pub(a) => publish(a).await,
            Cmd::Sub(a) => subscribe(a).await,
            Cmd::Req(a) => request(a).await,
        }
    });
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(Fail(code, msg)) => {
            if !quiet && !msg.is_empty() {
                eprintln!("indimq: {msg}");
            }
            ExitCode::from(code)
        }
    }
}

/// Connection target, credentials and the topic from an `-L` URL.
#[derive(Debug, PartialEq)]
struct Target {
    url: String,
    user: Option<String>,
    pass: Option<String>,
    topic: Option<String>,
}

fn target(c: &Conn) -> Res<Target> {
    let Some(url) = &c.url else {
        let scheme = if c.tls { "mqtts" } else { "mqtt" };
        let host = if c.host.contains(':') && !c.host.starts_with('[') { format!("[{}]", c.host) } else { c.host.clone() };
        let port = c.port.unwrap_or(if c.tls { 8883 } else { 1883 });
        return Ok(Target { url: format!("{scheme}://{host}:{port}"), user: None, pass: None, topic: None });
    };
    if c.port.is_some() || c.tls {
        return Err(Fail(1, "-L carries the scheme and port: leave out -p and --tls".into()));
    }
    let Some((scheme, rest)) = url.split_once("://") else { return Err(Fail(1, format!("-L {url}: expected scheme://host[:port][/topic]"))) };
    let scheme = scheme.to_ascii_lowercase();
    if scheme == "unix" {
        return Ok(Target { url: url.clone(), user: None, pass: None, topic: None });
    }
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };
    let (user, pass) = match userinfo {
        Some(u) => match u.split_once(':') {
            Some((u, p)) => (Some(pct_decode(u)), Some(pct_decode(p))),
            None => (Some(pct_decode(u)), None),
        },
        None => (None, None),
    };
    let is_ws = scheme == "ws" || scheme == "wss";
    let topic = if is_ws || path.len() <= 1 { None } else { Some(pct_decode(&path[1..])) };
    let url = if is_ws { format!("{scheme}://{hostport}{path}") } else { format!("{scheme}://{hostport}") };
    Ok(Target { url, user, pass, topic })
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Some(v) = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn random_id(prefix: &str) -> String {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos());
    h.write_u32(std::process::id());
    format!("{prefix}{:012x}", h.finish() & 0xffff_ffff_ffff)
}

/// Build and connect the client.
async fn connect(c: &Conn, t: &Target, reconnect: bool) -> Res<Client> {
    let id = match (&c.id, &c.id_prefix) {
        (Some(id), _) => id.clone(),
        (None, Some(p)) => random_id(p),
        (None, None) => random_id("indimq-"),
    };
    if c.no_clean && c.id.is_none() {
        return Err(Fail(1, "-c (keep the session) needs a fixed client ID: add -i".into()));
    }
    let mut b: ClientBuilder = Client::builder(&t.url)
        .client_id(id)
        .protocol(c.version)
        .keep_alive(Duration::from_secs(c.keepalive.into()))
        .clean_start(!c.no_clean)
        .connect_timeout(Duration::from_secs(c.connect_timeout.max(1)))
        .reconnect(if reconnect { Reconnect::backoff(Duration::from_millis(500), Duration::from_secs(30)) } else { Reconnect::never() });
    if let Some(x) = c.session_expiry {
        b = b.session_expiry(Duration::from_secs(x.into()));
    }
    let user = c.username.clone().or(t.user.clone());
    let pass = c.password.clone().or(t.pass.clone());
    match (user, pass) {
        (Some(u), p) => b = b.credentials(u, p.unwrap_or_default().into_bytes()),
        (None, Some(_)) => return Err(Fail(1, "a password needs a username (-u)".into())),
        (None, None) => {}
    }
    if let Some(topic) = &c.will_topic {
        let mut w = Will::new(topic.clone(), c.will_payload.clone().into_bytes()).qos(qos(c.will_qos)).retain(c.will_retain);
        if let Some(d) = c.will_delay {
            w = w.delay(Duration::from_secs(d.into()));
        }
        b = b.will(w);
    }
    let secure = ["mqtts://", "ssl://", "tls://", "wss://", "quic://"].iter().any(|s| t.url.to_ascii_lowercase().starts_with(s));
    if secure {
        b = b.tls(tls_options(c)?);
    } else if c.cafile.is_some() || c.cert.is_some() || c.insecure {
        return Err(Fail(1, "TLS options given, but the connection is not TLS: add --tls or use an mqtts://, wss:// or quic:// URL".into()));
    }
    let client = b.connect().await.map_err(|e| Fail(1, format!("cannot connect to {}: {e}", t.url)))?;
    if c.debug {
        let mut ev = client.events();
        tokio::spawn(async move {
            while let Ok(e) = ev.recv().await {
                eprintln!("[event] {e:?}");
            }
        });
        eprintln!("[event] connected to {} as {}", t.url, client.client_id());
    }
    Ok(client)
}

fn tls_options(c: &Conn) -> Res<TlsOptions> {
    let mut o = TlsOptions::new();
    #[cfg(feature = "pq")]
    {
        use indimq_client::KeyExchange;
        o = o.key_exchange(match c.key_exchange.as_str() {
            "classic" => KeyExchange::Classic,
            "hybrid" => KeyExchange::Hybrid,
            "pq-only" | "pq_only" => KeyExchange::PqOnly,
            other => return Err(Fail(1, format!("--key-exchange {other}: classic, hybrid or pq-only"))),
        });
    }
    if let Some(n) = &c.server_name {
        o = o.server_name(n.clone());
    }
    if c.insecure {
        if !c.quiet {
            eprintln!("indimq: warning: --insecure: the server certificate is not checked");
        }
        return Ok(o.config(tls::insecure_config(c.cert.as_deref().zip(c.key.as_deref()))?));
    }
    if let Some(ca) = &c.cafile {
        o = o.ca_file(ca).map_err(|e| Fail(1, format!("--cafile {}: {e}", ca.display())))?;
    }
    if let (Some(cert), Some(key)) = (&c.cert, &c.key) {
        o = o.client_cert_files(cert, key).map_err(|e| Fail(1, format!("--cert/--key: {e}")))?;
    }
    Ok(o)
}

/// The payloads to send: one, or a stream of stdin lines.
enum Source {
    One(Vec<u8>),
    Lines,
}

fn source(p: &Payload, allow_lines: bool) -> Res<Source> {
    if p.stdin_line {
        return if allow_lines { Ok(Source::Lines) } else { Err(Fail(1, "-l is not available here".into())) };
    }
    if let Some(m) = &p.message {
        return Ok(Source::One(m.clone().into_bytes()));
    }
    if let Some(f) = &p.file {
        return std::fs::read(f).map(Source::One).map_err(|e| Fail(1, format!("{}: {e}", f.display())));
    }
    if p.stdin_file {
        let mut buf = Vec::new();
        std::io::stdin().read_to_end(&mut buf)?;
        return Ok(Source::One(buf));
    }
    if p.null {
        return Ok(Source::One(Vec::new()));
    }
    Err(Fail(1, "no payload: give one of -m, -f, -s, -l or -n".into()))
}

fn topic_of(t: Option<&String>, target: &Target) -> Res<String> {
    match t.cloned().or(target.topic.clone()) {
        Some(t) if !t.is_empty() => Ok(t),
        _ => Err(Fail(1, "no topic: give -t".into())),
    }
}

fn props_of(p: &PubProps) -> Option<Properties> {
    if p.content_type.is_none() && p.props.is_empty() && p.message_expiry.is_none() {
        return None;
    }
    let mut props = Properties::default();
    props.content_type = p.content_type.as_deref().map(Into::into);
    props.message_expiry_interval = p.message_expiry;
    props.user_properties = p.props.iter().map(|(k, v)| (k.as_str().into(), v.as_str().into())).collect();
    Some(props)
}

async fn publish(a: PubArgs) -> Res<()> {
    let t = target(&a.conn)?;
    let topic = topic_of(a.topic.as_ref(), &t)?;
    let src = source(&a.payload, true)?;
    if a.repeat == 0 {
        return Err(Fail(1, "--repeat must be at least 1".into()));
    }
    let lines = matches!(src, Source::Lines);
    let client = connect(&a.conn, &t, a.conn.reconnect && lines).await?;
    let send = |payload: Vec<u8>| {
        let mut p = client.publish(topic.clone(), payload).qos(qos(a.qos)).retain(a.retain);
        if let Some(props) = props_of(&a.props) {
            p = p.properties(props);
        }
        if let Some(r) = &a.response_topic {
            p = p.response_topic(r.clone());
        }
        if let Some(c) = &a.correlation {
            p = p.correlation_data(c.clone().into_bytes());
        }
        p.send()
    };
    match src {
        Source::One(payload) => {
            for i in 0..a.repeat {
                if i > 0 && a.repeat_delay > 0.0 {
                    tokio::time::sleep(Duration::from_secs_f64(a.repeat_delay)).await;
                }
                send(payload.clone()).await.map_err(|e| Fail(1, format!("publish to {topic}: {e}")))?;
            }
        }
        Source::Lines => {
            let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
            while let Some(line) = lines.next_line().await? {
                send(line.into_bytes()).await.map_err(|e| Fail(1, format!("publish to {topic}: {e}")))?;
            }
        }
    }
    client.disconnect().await.ok();
    Ok(())
}

async fn subscribe(a: SubArgs) -> Res<()> {
    let t = target(&a.conn)?;
    let mut topics = a.topics.clone();
    if topics.is_empty() {
        topics.extend(t.topic.clone());
    }
    if topics.is_empty() && a.unsubscribe.is_empty() {
        return Err(Fail(1, "no topic: give -t (or -U to unsubscribe)".into()));
    }
    let client = connect(&a.conn, &t, a.conn.reconnect).await?;
    if !a.unsubscribe.is_empty() {
        let u: Vec<&str> = a.unsubscribe.iter().map(String::as_str).collect();
        client.unsubscribe(&u).await.map_err(|e| Fail(1, format!("unsubscribe: {e}")))?;
        if topics.is_empty() {
            client.disconnect().await.ok();
            return Ok(());
        }
    }
    let opts = SubOptions { qos: qos(a.qos), no_local: a.no_local, retain_as_published: a.rap, retain_handling: a.retain_handling };
    let filters: Vec<(&str, SubOptions)> = topics.iter().map(|f| (f.as_str(), opts)).collect();
    let mut sub = client.subscribe_limited(&filters, Limit::drop_oldest(a.buffer.max(1))).await.map_err(|e| Fail(1, format!("subscribe: {e}")))?;
    for (f, code) in topics.iter().zip(sub.granted()) {
        if *code >= 0x80 {
            return Err(Fail(1, format!("subscription to '{f}' refused (reason 0x{code:02x})")));
        }
    }
    if a.exit_after_sub {
        client.disconnect().await.ok();
        return Ok(());
    }
    let fmt = format::Printer::new(&a.out)?;
    let deadline = a.timeout.map(|s| tokio::time::Instant::now() + Duration::from_secs(s));
    let mut seen = 0u64;
    let mut out = std::io::stdout().lock();
    let interactive = std::io::stdout().is_terminal();
    let mut events = client.events();
    loop {
        let msg = tokio::select! {
            m = sub.recv() => m,
            _ = sleep_until(deadline) => {
                client.disconnect().await.ok();
                return match (a.count, a.retained_only) {
                    (Some(_), _) => Err(Fail(EXIT_TIMEOUT, String::new())),
                    _ => Ok(()),
                };
            }
            e = events.recv(), if !a.conn.reconnect => match e {
                Ok(Event::Disconnected { reason }) => return Err(Fail(1, format!("disconnected: {reason}"))),
                Ok(Event::Closed) => return Err(Fail(1, "connection closed".into())),
                _ => continue,
            },
            _ = tokio::signal::ctrl_c() => {
                client.disconnect().await.ok();
                return Ok(());
            }
        };
        let Some(m) = msg else { return Err(Fail(1, "connection closed".into())) };
        if a.retained_only && !m.retain() {
            client.disconnect().await.ok();
            return Ok(());
        }
        if a.remove_retained && m.retain() && !m.payload().is_empty() {
            client.publish(m.topic().to_string(), Vec::new()).retain(true).queue().ok();
        }
        if (a.no_retained && m.retain()) || a.filter_out.iter().any(|f| format::matches(f, m.topic())) {
            continue;
        }
        fmt.print(&mut out, &m)?;
        if interactive || a.count.is_some() {
            out.flush()?;
        }
        seen += 1;
        if a.count.is_some_and(|c| seen >= c) {
            out.flush()?;
            client.disconnect().await.ok();
            return Ok(());
        }
    }
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

async fn request(a: ReqArgs) -> Res<()> {
    let t = target(&a.conn)?;
    if a.conn.version != 5 {
        return Err(Fail(1, "request/response needs MQTT 5".into()));
    }
    let topic = topic_of(a.topic.as_ref(), &t)?;
    let Source::One(payload) = source(&a.payload, false)? else { unreachable!() };
    let client = connect(&a.conn, &t, false).await?;
    let mut r = client.request(topic.clone(), payload).qos(qos(a.qos)).timeout(Duration::from_secs(a.timeout.max(1)));
    if let Some(ct) = &a.props.content_type {
        r = r.content_type(ct.clone());
    }
    for (k, v) in &a.props.props {
        r = r.user_property(k.clone(), v.clone());
    }
    let res = r.send().await;
    client.disconnect().await.ok();
    let m: Message = match res {
        Ok(m) => m,
        Err(indimq_client::Error::Timeout) => return Err(Fail(EXIT_TIMEOUT, format!("no response on {topic} within {} s", a.timeout))),
        Err(e) => return Err(Fail(1, format!("request to {topic}: {e}"))),
    };
    let mut out = std::io::stdout().lock();
    format::Printer::new(&a.out)?.print(&mut out, &m)?;
    out.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn(args: &[&str]) -> Conn {
        let mut v = vec!["indimq", "pub", "-t", "x", "-n"];
        v.extend_from_slice(args);
        match Cli::parse_from(v).cmd {
            Cmd::Pub(a) => a.conn,
            _ => unreachable!(),
        }
    }

    #[test]
    fn targets() {
        assert_eq!(target(&conn(&[])).ok().unwrap().url, "mqtt://localhost:1883");
        assert_eq!(target(&conn(&["-h", "b", "-p", "1999"])).ok().unwrap().url, "mqtt://b:1999");
        assert_eq!(target(&conn(&["--tls", "-h", "::1"])).ok().unwrap().url, "mqtts://[::1]:8883");
        let t = target(&conn(&["-L", "mqtts://al%40ice:p%3Ass@h:8884/plant/line%201"])).ok().unwrap();
        assert_eq!(t, Target { url: "mqtts://h:8884".into(), user: Some("al@ice".into()), pass: Some("p:ss".into()), topic: Some("plant/line 1".into()) });
        let t = target(&conn(&["-L", "wss://u@h/mqtt"])).ok().unwrap();
        assert_eq!((t.url.as_str(), t.user.as_deref(), t.topic), ("wss://h/mqtt", Some("u"), None));
        assert!(target(&conn(&["-L", "mqtt://h", "-p", "1"])).is_err());
        assert!(target(&conn(&["-L", "h"])).is_err());
        assert_eq!(target(&conn(&["-L", "unix:///run/m.sock"])).ok().unwrap().url, "unix:///run/m.sock");
    }

    #[test]
    fn versions_and_props() {
        assert_eq!(conn(&["-V", "mqttv311"]).version, 4);
        assert_eq!(conn(&["-V", "5"]).version, 5);
        assert!(parse_version("3.1").is_err());
        assert_eq!(parse_prop("a=b=c").unwrap(), ("a".into(), "b=c".into()));
        assert!(parse_prop("ab").is_err());
        assert!(pct_decode("%zz%2").contains("%zz"));
    }

    #[test]
    fn payload_sources_are_exclusive() {
        assert!(Cli::try_parse_from(["indimq", "pub", "-t", "x", "-m", "a", "-n"]).is_err());
        assert!(Cli::try_parse_from(["indimq", "sub", "-t", "x", "--json", "-F", "%p"]).is_err());
    }
}
