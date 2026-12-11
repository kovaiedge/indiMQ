# IndiMQ client library (Rust)

`indimq-client` is an async MQTT 3.1.1 and 5 client for Tokio. It is part of the IndiMQ project, but it
works with any MQTT broker. It does not depend on the broker crate: it shares only the zero-copy
`indimq-codec`.

Clients for other languages live in their own repositories:

- [indimq-python](https://github.com/kovaiedge/indimq-python): asyncio, no dependencies.
- [indimq-c](https://github.com/kovaiedge/indimq-c): C11, portable to RTOSes.
- [indimq-cpp](https://github.com/kovaiedge/indimq-cpp): C++17.

```toml
[dependencies]
indimq-client = "0.1"                                          # mqtt:// and mqtts://
# indimq-client = { version = "0.1", features = ["full"] }   # everything
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

| Feature | Adds | Default |
| --- | --- | --- |
| `tls` | `mqtts://` with rustls (ring backend), Mozilla roots, custom CA, client certificates | yes |
| `pq` | Post-quantum key exchange (ML-KEM) via aws-lc-rs; hybrid becomes the default | no |
| `ws` | `ws://` and `wss://` (WebSocket, subprotocol `mqtt`) | no |
| `quic` | `quic://` (TLS 1.3, ALPN `mqtt`, one bidirectional stream) | no |
| `persist` | Offline queue and unacknowledged messages on disk (redb) | no |
| `sparkplug` | Sparkplug B edge nodes (`indimq_client::sparkplug`) | no |
| `mqttsn` | MQTT-SN v1.2 client over UDP (`indimq_client::mqttsn`) | no |
| `full` | All of the above | no |

## Connect, publish, subscribe

```rust
use indimq_client::{Client, QoS};

let client = Client::builder("mqtt://localhost:1883").client_id("sensor-1").connect().await?;

let mut sub = client.subscribe("plant/+/temperature", QoS::AtLeastOnce).await?;
client.publish("plant/line1/temperature", "21.5").qos(QoS::AtLeastOnce).send().await?;

while let Some(msg) = sub.recv().await {
    println!("{} = {}", msg.topic(), msg.payload_str().unwrap_or("?"));
}
```

The URL picks the transport:

| URL | Transport | Default port |
| --- | --- | --- |
| `mqtt://host` or `host:port` | TCP | 1883 |
| `mqtts://host` | TLS | 8883 |
| `ws://host/mqtt` | WebSocket | 8083 |
| `wss://host/mqtt` | WebSocket over TLS | 8084 |
| `quic://host` | MQTT over QUIC | 14567 |
| `unix:///run/indimq.sock` | Unix domain socket | |

`Client` is cheap to clone, and every clone drives the same connection. The connection closes when the
last clone and the last `Subscription` are dropped, or when you call `disconnect()`.

- **`send().await`** waits for the outcome. QoS 0 waits until the message is written, QoS 1 until PUBACK,
  and QoS 2 until PUBCOMP. An MQTT 5 reason code of 0x80 or higher becomes `Error::Rejected(code)`.
- **`queue()`** hands the message over and returns at once. Use it for high-rate telemetry.
- **Each subscribe call returns its own `Subscription`.** It receives every message matching its filters,
  including `$share/<group>/` filters. Dropping it unsubscribes, unless another subscription uses the
  same filter.
- **`subscribe_with`** takes several filters with full MQTT 5 options: no-local, retain-as-published and
  retain handling.
- **MQTT 5 properties** are set on the publish builder: message expiry, content type, response topic,
  correlation data and user properties. On received messages, read them with `msg.properties()`,
  `msg.user_property("name")` and similar.

## Reconnect and the offline queue

The client reconnects on its own. The wait between attempts doubles from 0.5 s up to 30 s, with random
jitter so that a fleet of devices does not reconnect in lockstep. Change this with
`.reconnect(Reconnect::backoff(min, max))`, or turn it off with `Reconnect::never()`.

After a reconnect, what happens next depends on whether the server kept the session:

- **The server kept the session** (`clean_start(false)` with a session expiry): the client resends
  unacknowledged QoS 1 and 2 messages with DUP set, and finishes QoS 2 flows with PUBREL.
- **The server lost the session:** the client subscribes to every filter again and sends unacknowledged
  messages again as new messages.

Messages published while disconnected wait in the offline queue and go out in order after reconnecting.
The queue holds 10 000 messages by default:

- **`.offline_queue(n)`** changes the size. Past the limit, `send()` fails with `Error::QueueFull`.
- **`.offline_queue(0)`** turns the queue off, and publishing while offline fails with
  `Error::NotConnected`.
- **`.queue_qos0(false)`** keeps QoS 0 messages out of the queue.

Watch connection changes with `client.events()`, which yields `Connected { session_present }`,
`Disconnected { reason }`, `Reconnecting { attempt, delay }` and `Closed`.

`connect()` fails if the first attempt fails, which catches a wrong URL or bad credentials at startup.
`start()` returns at once and connects in the background. Messages published before the connection is up
wait in the queue.

### Surviving a restart (`persist`)

```rust
let client = Client::builder("mqtts://broker.example.com")
    .client_id("logger-7")
    .store("/var/lib/myapp/outbox.redb")
    .start()?;
```

With a store, three kinds of message are also kept on disk until the server acknowledges them:

- messages queued while offline;
- QoS 1 and 2 messages in flight;
- QoS 1 and 2 messages waiting for room in the in-flight window.

After a crash or restart, they are sent first. Each saved message costs one durable write, so keep the
store for the messages that matter.

## Subscription limits

Each `Subscription` has its own queue. By default the queue has no limit, so a subscription that nobody
reads keeps growing in memory. Set a limit for every subscription on the builder, or for one subscription
with `subscribe_limited`:

```rust
use indimq_client::{Client, Limit, QoS, SubOptions};

let client = Client::builder(url).subscription_limit(Limit::drop_oldest(1_000)).connect().await?;

// Only the latest values matter: keep the newest 100.
let mut live = client.subscribe_limited(&[("plant/+/temperature", SubOptions::qos(QoS::AtMostOnce))], Limit::drop_oldest(100)).await?;
// Nothing may be lost: pause instead.
let mut orders = client.subscribe_limited(&[("orders/#", SubOptions::qos(QoS::AtLeastOnce))], Limit::block(1_000)).await?;
println!("{} waiting, {} dropped", live.len(), live.dropped());
```

| Limit | When the queue is full |
| --- | --- |
| `Limit::unbounded()` | Nothing happens; the queue keeps growing. The default. |
| `Limit::drop_oldest(n)` | The oldest queued message is discarded. |
| `Limit::drop_newest(n)` | The new message is discarded. |
| `Limit::block(n)` | The client stops reading from the network until the reader catches up. Nothing is lost. |

Discarded messages are counted in `Subscription::dropped()`.

With `block`:

- **Keep-alive continues:** pings and outgoing QoS 0 messages still go out, so the connection stays up.
- **The whole client waits:** every subscription of the client, and the acknowledgements for your QoS 1
  and 2 publishes, wait until there is room.
- **The broker holds the rest:** it queues messages for the client according to its own limits.
- **The queue can go slightly over `n`:** by at most one network read. For QoS 1 and 2 messages that is
  no more than the client's receive maximum (64 by default).

Use a separate client for a consumer that may block, so that it does not hold up the others.

The MQTT-SN client takes the same setting (`SnOptions::subscription_limit`). UDP has no backpressure, so
there `block` acts like `drop_newest`.

## Request / response (MQTT 5)

```rust
// Caller
let reply = client.request("svc/clock/now", "").timeout(Duration::from_secs(5)).send().await?;

// Service
let mut calls = service.subscribe("svc/clock/now", QoS::AtLeastOnce).await?;
while let Some(req) = calls.recv().await {
    service.respond(&req, "12:00").send().await?;
}
```

On the first request, the client subscribes to its own reply topic:

- the topic is `<response information>/<client id>/<random>`;
- when the server sends no response information, the prefix is `reply`;
- this works with ACL rules such as `reply/%c/#`.

Each request carries a unique correlation id. Concurrent requests are matched to their own replies. A
request that gets no reply in time fails with `Error::Timeout`.

## TLS and post-quantum key exchange

```rust
use indimq_client::{Client, KeyExchange, TlsOptions};

let tls = TlsOptions::new()
    .ca_file("ca.pem")?                              // default: the Mozilla root store
    .client_cert_files("device.pem", "device.key")?  // mutual TLS
    .key_exchange(KeyExchange::Hybrid);              // needs the `pq` feature
let client = Client::builder("mqtts://broker.example.com").tls(tls).connect().await?;
```

| `KeyExchange` | Behaviour |
| --- | --- |
| `Classic` | X25519, P-256 and P-384. The default without `pq`. |
| `Hybrid` | Offers X25519MLKEM768 first and falls back to the classic groups. Works with any server. The default with `pq`. |
| `PqOnly` | ML-KEM groups and TLS 1.3 only. Fails against servers without ML-KEM. |

The same options apply to `wss://` and `quic://`. For full control, pass your own
`rustls::ClientConfig` with `TlsOptions::config`. See [post-quantum.md](post-quantum.md) for the broker side.

## Sparkplug B edge nodes (`sparkplug`)

```rust
use indimq_client::sparkplug::{metric, EdgeNode};

let (node, mut commands) = EdgeNode::builder("mqtt://localhost:1883", "plant1", "gateway-7")
    .client(|b| b.credentials("gw7", "secret"))
    .connect()
    .await?;
node.birth(vec![metric("Temperature", 21.5_f64), metric("Running", true)])?;
node.device_birth("pump-1", vec![metric("Speed", 1450_i32)])?;
node.data(vec![metric("Temperature", 21.7_f64)])?;
node.device_data("pump-1", vec![metric("Speed", 1500_i32)])?;

while let Some(cmd) = commands.recv().await { /* NCMD (device = None) or DCMD */ }
```

The node follows these Sparkplug B 3.0 rules for you:

- NDEATH is registered as the MQTT will (QoS 1). Its `bdSeq` goes up on every connection.
- NBIRTH carries `bdSeq` and `Node Control/Rebirth`, and is sent after the subscriptions to NCMD and DCMD.
- `seq` is 0 on NBIRTH and then counts 1 to 255, wrapping, across NDATA, DBIRTH, DDATA and DDEATH.
- After a reconnect, and when a host sends `Node Control/Rebirth = true`, the node sends NBIRTH again,
  followed by every device's DBIRTH.
- Data is never queued while offline: `data()` fails with `NotConnected`, so stale values never go out
  with a new sequence number.
- `disconnect()` publishes NDEATH before closing.

`metric(name, value)` infers the Sparkplug data type from the Rust type: `i8` to `i64`, `u8` to `u64`,
`f32`, `f64`, `bool`, `&str`, `String` or `Vec<u8>`. `metric_alias` is for DATA messages that use aliases.

## MQTT-SN (`mqttsn`)

```rust
use indimq_client::mqttsn::{SnClient, SnOptions};

let sn = SnClient::connect("10.0.0.1:1884", SnOptions::new("sensor-9")
    .predefined("plant/line1/temperature", 100)
    .will("plant/status/sensor-9", "offline", 1, false)).await?;
sn.publish("plant/line1/pressure", "1.2", 1).await?;   // REGISTERed on first use
let mut cmds = sn.subscribe("cmd/sensor-9/#", 1).await?;

sn.sleep(Duration::from_secs(300)).await?;             // the gateway buffers
sn.wake().await?;                                      // collect buffered messages
sn.reconnect().await?;                                 // active again
```

- **Topics:** topic names are registered with the gateway on first use. Predefined ids and two-character
  short topics need no registration. Topic names that the gateway sends with REGISTER are resolved
  automatically.
- **QoS:** QoS 0, 1 and 2 are supported, with retransmission (`retry`, `retries`). `publish_qos_neg1`
  sends a QoS -1 datagram with no connection.
- **Keep-alive:** the client pings the gateway. If the gateway stops answering, the client reconnects
  and subscribes again.

## Limits

- **No enhanced authentication:** MQTT 5 AUTH (SCRAM and similar) is not supported yet. Use a username
  and password, or client certificates.
- **No outgoing topic aliases.** Incoming aliases are never used, because the client does not advertise
  a topic alias maximum.

## Examples

```sh
cargo run -p indimq-client --example client_pubsub -- mqtt://localhost:1883
cargo run -p indimq-client --example client_request
cargo run -p indimq-client --features sparkplug --example client_sparkplug
cargo run -p indimq-client --features mqttsn --example client_mqttsn -- 127.0.0.1:1884
```

The client is tested against the broker in `crates/indimqd/tests/client.rs`. The tests cover:

- every QoS level on MQTT 3.1.1 and 5;
- request/response;
- broker restarts with the offline queue, and persistent sessions;
- the disk store;
- all six transports;
- post-quantum TLS;
- Sparkplug B births, deaths and rebirths;
- the MQTT-SN client.
