<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/indimq-mark-dark.svg">
    <img src="assets/brand/indimq-mark.svg" alt="" height="90">
  </picture>
</p>

<h1 align="center">IndiMQ</h1>

<h3 align="center">Small enough for the edge. Fast enough for the cloud.</h3>

<p align="center">
  <a href="https://github.com/kovaiedge/indiMQ/actions/workflows/ci.yml"><img src="https://github.com/kovaiedge/indiMQ/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue" alt="License: MIT OR Apache-2.0"></a>
  <a href="https://discord.gg/EHHBqJJtPa"><img src="https://img.shields.io/badge/chat-Discord-5865F2" alt="Discord"></a>
</p>

<p align="center">
  <a href="https://kovaiedge.io/indiMQ/">Website</a> ·
  <a href="https://kovaiedge.io/indiMQ/demo/">Dashboard demo</a> ·
  <a href="docs/configuration.md">Configuration</a> ·
  <a href="examples">Examples</a> ·
  <a href="docs/benchmarks.md">Benchmarks</a>
</p>

IndiMQ is an open-source MQTT 3.1.1 and 5 broker written in Rust. One 13 MB binary holds the broker,
clustering, on-disk persistence, a SQL rule engine, Sparkplug B, an MQTT-SN gateway, QUIC, a web dashboard
and an MCP server. There is no JVM, no external database and no need for an internet connection.

On a 2-vCPU VM it delivers 1 million QoS 1 messages a second (250 k published, each to 4 subscribers) with
persistence on: [method and raw results](docs/benchmarks.md).

<a href="https://kovaiedge.io/indiMQ/demo/">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/dashboard-dark.png">
    <img src="assets/dashboard.png" alt="IndiMQ dashboard overview, showing the built-in demo with sample data">
  </picture>
</a>

## Quick start

With [Rust](https://rustup.rs) 1.90 or newer and a C compiler:

```sh
git clone https://github.com/kovaiedge/indiMQ && cd indiMQ
cargo build --release -p indimqd -p indimq-cli
./target/release/indimqd                            # listens on 127.0.0.1:1883
```

In two more terminals:

```sh
./target/release/indimq sub -t 'demo/#' -v
./target/release/indimq pub -t demo/hello -m 'hi from IndiMQ'
```

Any MQTT client works, `mosquitto_pub` and `mosquitto_sub` included. Next steps: the numbered
[examples](examples), or `indimq.example.toml` for a full config.

## Is it a good fit?

**Good fit:** gateways and plant-floor machines, Sparkplug B and Unified Namespace setups, a single
server that needs a dashboard and rules without extra services, and Rust programs that embed a broker.

**Not yet:** IndiMQ is new (0.1), so test it with your own workload before production. A client that
reconnects to another cluster node starts a new session there. There is no Prometheus endpoint, no
JWT or LDAP login and no Kafka connector so far. [ROADMAP.md](ROADMAP.md) has the full list; tell us in
[Discussions](https://github.com/kovaiedge/indiMQ/discussions) which gap blocks you.

IndiMQ is built library-first: the `indimqd` daemon is a thin wrapper around the embeddable `indimq`
crate, and every plugin (auth, rule engine, Sparkplug B, connectors) uses
the same public `Hook` API that embedders do.

## Features

| Area | What you get |
| --- | --- |
| **Protocol** | MQTT 3.1, 3.1.1 and **5.0**. QoS 0/1/2, retained messages, last will, keep-alive, persistent sessions with offline queueing, in-flight resend with DUP, client takeover, `$share/<group>/` shared subscriptions, `$SYS` stats. Delayed publish (`$delayed/<secs>/<topic>`), topic rewrite rules and auto-subscribe. |
| **MQTT 5** | All properties are forwarded (user properties, content type, response topic, correlation data, payload format). Also supported: session and message expiry, topic aliases in both directions, subscription identifiers, no-local, retain-as-published, retain handling, Receive Maximum and Maximum Packet Size, will delay, reason codes on every ack, server DISCONNECT with reason, assigned client ids, Server Keep Alive, Response Information, and server redirection (Server Reference, at CONNECT or to drain connected clients). 3.x and 5 clients interoperate, and properties are stripped for 3.x subscribers. |
| **Listeners** | Any number of `tcp`, `tls`, `ws`, `wss`, `unix` (domain socket) and `quic` (MQTT over QUIC) listeners, each with a name (visible to plugins) and an optional connection cap. TCP-based listeners accept the PROXY protocol v1/v2 behind a load balancer. |
| **Persistence** | Retained messages, persistent sessions (subscriptions, offline queue, unacknowledged in-flight messages) and delayed messages are kept in an embedded redb database with group commit, and survive restarts and crashes. |
| **Protection** | Bans by client id, username or IP (API, MCP and automatic). Flapping clients and IPs with repeated failed logins are banned automatically. Slow subscribers are warned about, disconnected or banned, and a client that stops reading hits a write timeout. |
| **MQTT-SN** | A UDP gateway (MQTT-SN v1.2) for constrained sensors: QoS -1 to 2, REGISTER both ways, predefined and short topic ids, wills, sleeping clients, SEARCHGW/ADVERTISE. |
| **TLS** | rustls, with optional or required client certificates (mutual TLS). Optional **post-quantum key exchange**: `[tls] key_exchange = "hybrid"` adds ML-KEM-768 (X25519MLKEM768) for TLS and QUIC listeners, cluster links, the dashboard and MCP, and classic clients still connect; `"pq_only"` refuses clients without ML-KEM. See [docs/post-quantum.md](docs/post-quantum.md). |
| **Cluster linking** | Nodes form a full mesh with authenticated links. Each node shares its subscription routes, and a message is forwarded only to nodes with a matching subscriber. Retained messages are copied to every node. Each peer gets a store-and-forward queue for short outages, and links reconnect automatically. |
| **Sparkplug B** | Protobuf decoding (typed values, arrays, DataSets, Templates), node and device state from BIRTH/DEATH, `seq` and `bdSeq` validation, alias resolution, rate-limited Rebirth NCMD, a JSON mirror, Unified Namespace metric topics, and payload validation. |
| **Enhanced auth** | MQTT 5 AUTH packets, both at CONNECT and for re-authentication. SCRAM-SHA-256 is built in, and passwords are stored as PBKDF2-based SCRAM credentials. Other methods can be added through the `Hook` trait (`supports_auth_method` / `auth_exchange`). |
| **Dashboard** | A web console served by the broker: live rates and connections, clients, subscriptions, retained messages, a message tester, bans, ACL rules, listeners, cluster and Sparkplug. Admin and viewer roles, HTTPS, API tokens, no external assets. |
| **MCP** | A Model Context Protocol server (Streamable HTTP, optionally HTTPS with client certificates) for AI agents. Read-only tools: stats, clients, retained messages, live samples, cluster status, Sparkplug state. Opt-in tools: publish (limited to an allow-list of topics) and admin (kick clients, change ACLs). Requests need a bearer token and an allowed Origin, and it binds to localhost by default. |
| **Hardening** | Limits on topic depth, retained messages, sessions, subscriptions and half-open sockets. Clients cannot publish to `$` topics. Persistent sessions are bound to their user. See [SECURITY.md](SECURITY.md). |
| **Dynamic ACL** | Users and rules change at runtime through an MQTT `$admin` API, a hot-reloaded ACL file, SIGHUP or the Rust API. Changes are persisted, and live subscriptions are revoked when access is removed. Rules can be scoped per client, per user or per listener. |
| **Rule engine** | SQL-like rules with `republish` and connector actions. Sparkplug payloads are decoded automatically, and MQTT 5 user properties are available in SQL. |
| **Connectors** | MQTT bridge (3.1.1 or 5, store-and-forward), HTTP and HTTPS webhooks (private CA, client certificates), file sink and log sink. |
| **Client library** | `indimq-client`, an async Rust MQTT 3.1.1/5 client for any broker: `mqtt`/`mqtts`/`ws`/`wss`/`quic`/`unix` URLs, auto-reconnect with re-subscribe and resend, an offline queue (optionally on disk), request/response, post-quantum TLS, Sparkplug B edge nodes and an MQTT-SN client. See [docs/client.md](docs/client.md). |
| **Embedding** | `Broker::builder()`, the `Hook` trait, an in-process `LocalClient` with MQTT 5 options, and `BrokerHandle` for publish, kick, client listing, revalidation and cluster status. |

Feature-by-feature spec coverage is in [CONFORMANCE.md](CONFORMANCE.md), and
measured capacity is in the benchmark and sizing report.

Ready-to-run scenarios are in [examples/](examples) (TLS, ACLs, clustering,
edge-to-cloud, Sparkplug, MQTT-SN, load balancers, QUIC, dashboard, Docker,
Kubernetes, embedding in Rust), and the project site is in [website/](website).

**Not yet:** WASM plugins, Raft-based clustering (shared sessions across
nodes), per-IP rate limits, and using the client certificate CN as the
username. See [ROADMAP.md](ROADMAP.md).

## Layout

```
crates/
  indimq-codec        no_std, zero-copy MQTT 3.1.1/5 codec
  indimq              broker: router, sessions, listeners (tcp/tls/ws/wss/unix/quic), cluster,
                      hooks, persistence (redb), protection, delayed publish, rewrite
  indimq-auth         auth + dynamic ACL plugin ($admin API, hot reload, persistence)
  indimq-sparkplug    Sparkplug B plugin
  indimq-rules        rule engine plugin
  indimq-client       async MQTT 3.1.1/5 client library (reconnect, offline queue, Sparkplug B, MQTT-SN)
  indimq-cli          `indimq` command-line client: pub, sub, req (like mosquitto_pub/sub/rr)
  indimq-connectors   egress connectors + a minimal internal MQTT client
  indimq-mcp          MCP server plugin (+ stdio bridge)
  indimq-mqttsn       MQTT-SN v1.2 gateway (UDP)
  indimq-http         small HTTP/1.1 server and client with TLS (MCP, dashboard, webhooks)
  indimq-dashboard    web dashboard plugin (REST API + embedded UI)
examples/             runnable scenarios, each config checked in CI; examples/rust: embedding
website/              project website and configuration reference (GitHub Pages)
docs/                 configuration reference (generated)
schemas/              JSON Schema of the config file (generated)
assets/brand/         logo (SVG, PNG), favicon
  indimqd             daemon (+ examples/loadtest.rs, examples/bench.rs)
```

## Run

```sh
cargo build --release
./target/release/indimqd -c indimq.example.toml --check
./target/release/indimqd -c indimq.example.toml
```

With no `-c` (or no `[[listeners]]`), indimqd listens on `127.0.0.1:1883`
only. On a 2-core gateway, set `workers = 1`. Send SIGHUP to reload the ACL
file.

**Configuration reference:** every key, its type, default and meaning is in
[`docs/configuration.md`](docs/configuration.md) (also on the website),
generated from the code. Unknown keys are rejected, so `--check` catches
typos. Editors with TOML schema support (Taplo / Even Better TOML) complete
and check keys using [`schemas/indimq.schema.json`](schemas/indimq.schema.json)
(`.taplo.toml` wires it up in this repo; `indimqd --print-schema` prints it).

**TCP socket options** per listener (for `tcp`, `tls`, `ws` and `wss`):

```toml
[[listeners]]
name = "plant"
bind = "0.0.0.0:1883"
[listeners.tcp]
nodelay = true               # default
keepalive_idle_secs = 60     # TCP keepalive is on by default: 60 s idle, 15 s interval, 4 probes
backlog = 4096               # default 1024
# send_buffer, recv_buffer, reuse_port, linger_secs, user_timeout_ms (Linux)
```

**Environment variables** override single keys, for containers and Kubernetes:

```sh
INDIMQ_CONFIG=/etc/indimq/indimq.toml              # instead of -c
INDIMQ__BROKER__MAX_CONNECTIONS=50000
INDIMQ__LISTENERS__MQTTS__BIND=0.0.0.0:8883        # [[listeners]] name = "mqtts" (or __0__ by index)
INDIMQ__CLUSTER__SECRET__FILE=/run/secrets/secret  # __FILE reads the value from a file
```

Precedence: defaults, the file, `INDIMQ__*`, `runtime.json` (dashboard edits). Only the overridden
key names are logged.

### Choosing features at build time

Every component is a cargo feature of `indimqd`, all on by default. Build a smaller broker with
`--no-default-features` and the features you need:

```sh
cargo build --release -p indimqd --no-default-features --features tls,persist,api
```

| Feature | Adds |
| --- | --- |
| `tls` | TLS and WSS listeners, TLS cluster links, HTTPS |
| `ws` | WebSocket listeners |
| `persist` | `[persistence]`: sessions and retained messages on disk |
| `quic` | QUIC listeners |
| `pq` | post-quantum TLS key exchange (needs a C compiler) |
| `api` | `[api]`: the REST API on its own port |
| `dashboard` | `[dashboard]`: web console and Swagger UI (includes `api`) |
| `rules` | rule engine and connectors |
| `sparkplug` | `[sparkplug]` state and Sparkplug decoding in rules |
| `mcp` | `[mcp]` server for AI agents |
| `mqttsn` | `[mqttsn]` gateway |
| `mimalloc` | faster allocator |

Users, passwords and ACLs (`[auth]`, the ACL file, the `$admin` MQTT API) and clustering are always
built in. A config section for a feature the binary lacks fails `--check` with the feature to add, and
`indimqd -V` lists the compiled features. Sizes are in [docs/footprint.md](docs/footprint.md).

## Cluster linking

```toml
[cluster]
node_name = "cbe-1"
bind = "0.0.0.0:7883"
peers = ["10.0.0.12:7883", "10.0.0.13:7883"]   # every other node
secret = "same-on-all-nodes"
```

Each pair of nodes keeps two links, one dialed from each side. A node sends
its publishes over the link it dialed and receives the peer's route updates
on the same link. A message that arrives from a peer is delivered locally
and never forwarded again, so there are no loops or duplicate hops.

Each link authenticates with a SHA-256 challenge-response on the shared
secret. Links are not encrypted, so run them on a private network or a VPN.

Sessions are node-local. A client that reconnects to a different node
starts a fresh session there, and shared subscriptions balance per node.

## Dynamic ACL: the `$admin` API

A superuser publishes JSON to `$admin/auth/<op>`. The reply goes to the
MQTT 5 Response Topic, with its Correlation Data, or to
`$admin/response/<client id>`.

| Op | Body |
| --- | --- |
| `list` | `{}` |
| `user/add` | `{"username","password","superuser"?}` |
| `user/remove` | `{"username"}` (also disconnects that user's clients) |
| `acl/add` | `{"rule": {"id"?,"permission","action","topic","username"?,"clientid"?,"listener"?}, "position"?}` |
| `acl/remove` | `{"id"}` |
| `acl/replace` | `{"rules": [...]}` |
| `acl/default` | `{"permission": "allow" \| "deny"}` |
| `reload` | `{}` |
| `clients` | `{}` |
| `kick` | `{"client_id"}` |

```sh
mosquitto_rr -V 5 -u admin -P change-me -t '$admin/auth/acl/add' -e 'admin/replies' \
  -m '{"rule":{"id":"ro","permission":"allow","action":"subscribe","topic":"uns/#"}}'
```

## Sparkplug B

```toml
[sparkplug]
json_prefix = "spJSON"      # spJSON/<group>/<TYPE>/<edge>[/<device>], aliases resolved
metric_prefix = "uns"       # uns/<group>/<edge>[/<device>]/<metric>, retained
rebirth_on_error = true
```

- **State:** each node and device has retained state under
  `$sparkplug/state/<group>/<edge>[/<device>]`.
- **Events:** problems are reported on `$sparkplug/events`. The events are
  `seq_gap`, `unknown_alias`, `message_before_birth`,
  `device_data_before_birth`, `stale_death_ignored`, `decode_error`,
  `birth_seq_not_zero` and `missing_seq`.
- **Stale deaths:** an NDEATH whose `bdSeq` does not match the current
  NBIRTH is ignored, so a late will from an old connection can't mark a
  live node offline.
- **Rules:** `payload` is decoded from protobuf automatically on
  `spBv1.0/...` topics, and `sp_metric(payload, 'Name')` returns one
  metric's value.

## Client library

`indimq-client` is the project's Rust client. It works with IndiMQ or any other MQTT broker:

```rust
use indimq_client::{Client, QoS};

let client = Client::builder("mqtts://broker.example.com").client_id("sensor-1").connect().await?;
let mut sub = client.subscribe("cmd/sensor-1/#", QoS::AtLeastOnce).await?;
client.publish("plant/line1/temperature", "21.5").qos(QoS::AtLeastOnce).send().await?;
let reply = client.request("svc/clock/now", "").send().await?;      // MQTT 5 request/response
```

- **Reconnect:** the client reconnects with backoff, subscribes again and resends unacknowledged messages.
- **Offline queue:** messages published while disconnected wait in a queue. With the `persist` feature,
  the queue is also kept on disk.
- **Sparkplug B:** `sparkplug::EdgeNode` handles bdSeq, seq, the NDEATH will and rebirths.
- **MQTT-SN:** `mqttsn::SnClient` talks to a gateway over UDP.
- **Post-quantum TLS:** the `pq` feature adds ML-KEM key exchange.

See [docs/client.md](docs/client.md).

**Other languages.** Each of these lives in its own repository and has the same core features:
reconnect, an offline queue, request/response, Sparkplug B edge nodes and an MQTT-SN client.

| Language | Repository | Notes |
| --- | --- | --- |
| Python | [indimq-python](https://github.com/kovaiedge/indimq-python) | Pure asyncio with no dependencies. The offline queue can be kept in SQLite. Subscription limits. |
| C | [indimq-c](https://github.com/kovaiedge/indimq-c) | C11. Runs on Linux and macOS, and on Zephyr, FreeRTOS or bare metal through a platform layer. The core is 22 KB of code. Fixed-size buffers. |
| C++ | [indimq-cpp](https://github.com/kovaiedge/indimq-cpp) | C++17 on top of indimq-c: futures, RAII subscriptions, subscription limits, exceptions. |

### Command-line client

`indimq` ships with the packages and the container image (or `cargo install indimq-cli`). It uses the
options of `mosquitto_pub`, `mosquitto_sub` and `mosquitto_rr` where they exist, and works with any broker:

```sh
indimq sub -t 'plant/#' -v                          # topic and payload
indimq sub -t 'plant/#' --json | jq .               # one JSON object per message
indimq pub -t plant/line1/temp -m 21.5 -q 1 -r
tail -F app.log | indimq pub -t logs/app -l         # one message per line
indimq sub -t 'old/#' --remove-retained -W 2        # clear retained messages
indimq req -t svc/time -m now                       # MQTT 5 request/response
indimq pub -L mqtts://user:pass@broker:8883/plant/x -m 1 --cafile ca.pem
```

All transports (`mqtt`, `mqtts`, `ws`, `wss`, `quic`, `unix`), MQTT 5 properties, `-F` output formats, and
exit code 27 when `-W` runs out. See [crates/indimq-cli/README.md](crates/indimq-cli/README.md).

## Footprint

The core broker builds to **0.83 MB** with `--no-default-features --profile min-size`: plain-TCP MQTT 5
with sessions, QoS 0 to 2 and retained messages. It uses 2.7 MB of RAM when idle, plus about 7 KB per
client. The full `indimqd` is 8 MB with the `min-size` profile; with only the features you need it
starts at 2.3 MB (plain TCP, auth, cluster) or 3.9 MB (`tls,persist`).

It needs Linux (or macOS or Windows); it does not run on Zephyr or other microcontroller RTOSes. The MQTT
codec is `no_std`, and microcontrollers can talk to the MQTT-SN gateway. See
[docs/footprint.md](docs/footprint.md).

## MCP (AI agents)

```toml
[mcp]
bind = "127.0.0.1:8765"
token = "a-long-random-token"   # sent as Authorization: Bearer ...
allow_publish = true            # off by default
publish_allow = ["cmd/#"]
read_allow = ["plant/#", "uns/#"]
allow_admin = false             # kick_client, acl_* tools
```

```sh
# Claude Code (HTTP transport)
claude mcp add --transport http indimq http://127.0.0.1:8765/mcp --header "Authorization: Bearer $TOKEN"
# stdio-only clients (e.g. Claude Desktop): command `indimqd mcp-stdio --url http://127.0.0.1:8765/mcp`
# with env INDIMQ_MCP_TOKEN set
```

Tools are `broker_stats`, `list_clients`, `get_retained`, `sample_messages`,
`cluster_status` and `sparkplug_state`. When enabled, `publish`,
`kick_client`, `acl_list`, `acl_add_rule` and `acl_remove_rule` are also
available. The resources are `indimq://stats` and `indimq://clients`.

## Enhanced authentication (SCRAM-SHA-256)

Set the CONNECT property Authentication Method to `SCRAM-SHA-256`, with the
client-first message as Authentication Data. The broker answers with AUTH
0x18 containing server-first. The client sends client-final in AUTH 0x18, and
CONNACK returns server-final, so the client can verify the server too. To
re-authenticate on a live connection, send AUTH 0x19.

`indimq_auth::scram::Client` is a ready-made client implementation.
Usernames and passwords in CONNECT still work for the same users.

## Rule engine

```sql
SELECT clientid, payload.temp AS t, user_properties.line AS line
FROM "plant/+/temp" WHERE payload.temp > 30
```

- **Variables:** `payload`, `payload_raw`, `topic`, `clientid`,
  `username`, `peerhost`, `qos`, `retain`, `timestamp`, `user_properties`,
  `content_type`, `response_topic`.
- **Event sources:** `$events/client_connected` and
  `$events/client_disconnected`.
- **Functions:** `lower upper concat len abs round floor ceil sqrt min max
  str num coalesce contains starts_with ends_with split substr replace
  json_encode json_decode now_ms is_null sp_metric`.
- **Binary data:** `SELECT *` forwards the original bytes, so binary
  payloads pass through unchanged.

## Persistence, protection and protocol extras

```toml
[persistence]
path = "/var/lib/indimq/indimq.redb"   # retained, sessions, offline queues, delayed messages

[protection.flapping]                   # ban a client id reconnecting > 15 times a minute
[protection.auth_failures]              # ban an IP after 10 failed logins a minute
[protection.slow_subscriber]
action = "disconnect"                   # or "warn" / "ban"

[[listeners]]
type = "quic"                           # also "unix" (socket = "...") and proxy_protocol = true
bind = "0.0.0.0:14567"
cert = "/etc/indimq/server.pem"
key = "/etc/indimq/server.key"

[[rewrite]]
source = "legacy/+/temp"
dest = "plant/{1}/temperature"

[[auto_subscribe]]
topic = "devices/{client_id}/cmd"
qos = 1

[mqttsn]
bind = "0.0.0.0:1884"
```

- **Persistence** commits in batches (`flush_interval_ms`, default 20 ms): a
  crash loses at most that window. Messages already handed to a connected
  client's send pipeline are not redelivered after a crash.
- **Delayed publish:** publish to `$delayed/30/alarms/test` and subscribers of
  `alarms/test` get it 30 s later. ACLs are checked against the real topic.
- **Redirect:** `[redirect] server_reference = "node-b:1883"` refuses new
  MQTT 5 connections with Server Reference; `BrokerHandle::set_redirect(…, true)`
  also moves connected clients (drain before maintenance).
- **Bans** from Rust (`handle.ban/unban/bans`) or MCP (`ban`, `unban`, `list_bans`).

## Dashboard

```toml
[dashboard]
bind = "127.0.0.1:18083"
[[dashboard.users]]
username = "admin"
password_hash = "..."     # indimqd --password-hash '<password>'
role = "admin"
```

Without the console (or on a build with only the `api` feature), serve the REST API alone on its own port:

```toml
[api]
bind = "127.0.0.1:18084"
[[api.tokens]]
name = "ansible"
token_sha256 = "..."      # indimqd --new-token
role = "admin"
```

`curl -H "Authorization: Bearer <token>" http://127.0.0.1:18084/api/overview`, or `curl -u ansible:<token>`.
It is the same API as the dashboard's (users and ACL at `/api/auth/users` and `/api/acl`), without logins or
the console-only `/api/dashboard/users`.

Open `http://127.0.0.1:18083/` (add `cert`/`key` for HTTPS). Append `#demo`
to the URL to see the UI with sample data. The same REST API serves scripts
with `Authorization: Bearer <api token>`.

- **Layout**: menu groups (Monitoring, Access control,
  Integration, Management, Diagnose, System), live overview cards with
  sparklines, node topology, client detail pages and a **Flows** view of
  topics → rules → republish/connectors.
- **Overview charts** for connections, messages in/out, drops, bandwidth,
  subscriptions and retained, over 1 hour to 30 days. Hover for values (all
  charts share the crosshair), click legend items to hide series, drag to
  zoom, double-click to reset, download CSV. History is kept per sample for
  1 day, per minute for 7 days and per 5 minutes for `metrics_days` (30), in
  `metrics.redb` next to the persistence database (`metrics_path`).
- **Clients**: IP, keepalive, expiry, inflight, queue, messages and
  bytes in/out, drops, connected at; a detail panel with live rates, queue
  meters and subscriptions with QoS and options.
- **Authentication**: add, re-password, promote and delete MQTT users (needs
  `[auth]`; `persist = true` writes changes to `acl_file`).
- **Dropped messages** by reason (`queue_full`, `offline`,
  `expired`, `too_large`, `not_authorized`, ...), with what each means and
  what to do. Messages published to topics with no subscribers are counted
  separately (`no_subscribers`) and are not treated as dropped.
- **Rule engine**: create and edit rules and connectors, enable or disable
  them, and dry-run SQL on a sample message, all while the broker runs.
- **MQTT settings**: packet size, client id length, max QoS,
  retain/wildcard/shared switches, idle timeout, keepalive multiplier, queue
  limits in messages and bytes, retained limits, `$SYS` interval, delayed
  publish, and enable switches for flapping detection, failed-login bans and
  slow-subscriber protection. Changes apply to new connections at once.
- **Logs**: change the log level or per-module filter at runtime, search the
  last 5,000 lines, download them; `log_file` adds a rotated file.
- **Dashboard users**: add logins, change roles and passwords, and change
  your own password.
- **Backup and restore**: one JSON file with settings, listeners, cluster,
  rules, connectors, MQTT users and ACL, dashboard logins, bans and retained
  messages; restore shows what the file holds and lets you pick sections.
  The file holds password hashes and secrets, so store it like one.
- **REST API docs**: Swagger UI at `/api/docs`, OpenAPI 3.1 at
  `/api/openapi.json`.
- **Theme**: light, dark or follow the system.
- **Listeners and cluster** are editable while the broker runs; listeners can
  also be disabled without deleting them. Listener
  changes and new peers apply at once; cluster settings apply at the next
  start. Changes go to `runtime.json` (`[broker] runtime_file`, default next
  to the persistence database), which then overrides `[[listeners]]` and
  `[cluster]` in the config file.

## Benchmarks

Measured on a 2-vCPU cloud VM (KVM, Intel Xeon @ 2.10 GHz, 7.8 GiB RAM, Ubuntu
24.04), with the load generator on the same VM over loopback, persistence on and
64-byte payloads. Full environment, method and raw results:
[docs/benchmarks.md](docs/benchmarks.md). Repeat them with `bench/run.sh`.

| Scenario | Result |
| --- | --- |
| QoS 0, 4 pub → 4 sub, peak | 3.47 M deliveries/s |
| QoS 0, 4 pub → 1 sub, peak | 1.82 M deliveries/s |
| QoS 1, 4 pub → 4 sub, sustained | 1.00 M deliveries/s, p99 15 ms |
| QoS 1, 2 → 2, 1 KB, sustained | 200 k deliveries/s (≈ 205 MB/s), p99 7 ms |

- **Memory:** 37 MB at start, plus 8.6 KB per idle connection.
- **Binary:** 12.8 MB with every feature, the dashboard, the API docs and post-quantum TLS (10.1 MB without the `pq` feature).

## Tests

`cargo test --workspace` runs 174 tests. On top of the suites below, new
suites cover enhanced auth (5), MCP (2), security regressions (9), cluster
mutual TLS, and fuzzing of every parser (see SECURITY.md).

- **Codec:** v3 and v5 round-trips, property overrides and malformed input.
- **Units:** router, filter sets, SQL, auth, persistence and Sparkplug
  decoding.
- **End to end, over real sockets:**
  - core MQTT: 15 tests
  - MQTT 5: 16 tests
  - transports: 3 tests (4 listeners on one broker, mutual TLS, path and
    connection limits)
  - cluster: 5 tests (selective forwarding with no duplicates, retained
    and property copying, shared subscriptions, wrong secret, peer restart)
  - Sparkplug: full lifecycle
  - dynamic ACL: live grant and revoke, user removal, file hot reload,
    replies over v3 and v5.
  - client library: 12 tests (QoS flows on v3 and v5, request/response, subscription limits,
    broker restart with offline queue, disk store, six transports,
    post-quantum TLS, Sparkplug B edge node, MQTT-SN client)
- **Regression guard:** a test checks that each connection's task stays
  small.

## Install

Packages and images are published with each tagged release ([RELEASING.md](RELEASING.md)). If the
[releases page](https://github.com/kovaiedge/indiMQ/releases) is still empty, build from source as in
[Quick start](#quick-start).

```bash
# Debian / Ubuntu / Raspberry Pi OS
sudo install -d -m 0755 /etc/apt/keyrings
curl -fsSL https://kovaiedge.io/indiMQ/apt/indimq.gpg | sudo tee /etc/apt/keyrings/indimq.gpg >/dev/null
echo "deb [signed-by=/etc/apt/keyrings/indimq.gpg] https://kovaiedge.io/indiMQ/apt stable main" | sudo tee /etc/apt/sources.list.d/indimq.list
sudo apt update && sudo apt install indimq && sudo systemctl start indimq

# RHEL / Rocky / Alma / Fedora
sudo curl -fsSL -o /etc/yum.repos.d/indimq.repo https://kovaiedge.io/indiMQ/rpm/indimq.repo
sudo dnf install indimq && sudo systemctl enable --now indimq

# Docker (amd64 + arm64)
docker run -d -p 1883:1883 -p 8083:8083 --ulimit nofile=1048576:1048576 ghcr.io/kovaiedge/indimq:latest
```

The packaged config listens on `127.0.0.1:1883` with anonymous access; edit `/etc/indimq/indimq.toml`
(see `indimq.example.toml`) before exposing it. The Docker image listens on all interfaces and is a
development default: mount your own config for production.

## Building packages

```bash
packaging/build.sh            # native .deb + .rpm into target/pkg/
packaging/build.sh aarch64    # cross-build with cargo-zigbuild (glibc 2.31 baseline)
packaging/build.sh musl       # static binaries
packaging/build.sh docker     # multi-arch image with buildx
```

| Path | What |
|---|---|
| `crates/indimqd/Cargo.toml` | `[package.metadata.deb]`, `[package.metadata.generate-rpm]` |
| `packaging/systemd/indimq.service` | Hardened unit (non-root, `ProtectSystem=strict`, no capabilities) |
| `packaging/debian/`, `packaging/rpm/` | Maintainer scripts: `indimq` user, state and log directories |
| `packaging/repo/` | Build signed APT (reprepro) and YUM (createrepo_c) repositories |
| `Dockerfile` | cargo-zigbuild cross-build (no QEMU) on distroless `cc-debian12:nonroot` |

## CI/CD

| Workflow | Runs on | Does |
|---|---|---|
| `ci.yml` | push, PR | fmt, clippy `-D warnings`, tests on x86_64 + arm64, no_std / feature builds, MSRV 1.90, rustdoc, cargo-deny, coverage, `.deb`/`.rpm` builds, install tests on Debian/Ubuntu/Rocky/Fedora, multi-arch image build |
| `codeql.yml` | push, PR, weekly | CodeQL for Rust and for the workflows, dependency review on PRs |
| `release.yml` | tag `v*.*.*` | tarballs (gnu + musl), packages, SHA256SUMS, SBOM, third-party licences, cosign + provenance, GitHub Release, signed APT/YUM repos on GitHub Pages, GHCR/Docker Hub images |
| `crates.yml` | by hand | publishes the crates to crates.io |

Dependabot keeps cargo, Actions and the Docker base image up to date. Planned work is in `ROADMAP.md`.

## Community and support

- **Questions:** [GitHub Discussions](https://github.com/kovaiedge/IndiMQ/discussions/categories/q-a), searchable, so each answer helps the next person.
- **Chat:** [Discord](https://discord.gg/EHHBqJJtPa), with `#help`, `#edge-iot`, `#sparkplug` and `#clients`.
- **Bugs and feature requests:** [issues](https://github.com/kovaiedge/IndiMQ/issues/new/choose).
- **Security:** security@kovaiedge.io or a private advisory, never a public issue.
- **Contact:** hello@kovaiedge.io; code of conduct reports: conduct@kovaiedge.io.

See [SUPPORT.md](SUPPORT.md) and the [code of conduct](CODE_OF_CONDUCT.md).

## Sponsors

IndiMQ is free and open source. Sponsorship pays for maintenance, CI hardware and release work.
Sponsor through [GitHub Sponsors](https://github.com/sponsors/kovaiedge) or [Open Collective](https://opencollective.com/indimq)
(invoices for companies). Write to sponsors@kovaiedge.io for anything else. Paid support, SLAs and long-term-support
releases: hello@kovaiedge.io.

<!-- sponsors:start -->
Become the first sponsor.
<!-- sponsors:end -->

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you,
as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
