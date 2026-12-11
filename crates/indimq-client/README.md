# indimq-client

An async MQTT 3.1.1 and 5 client for Rust and Tokio, from the [IndiMQ](https://github.com/kovaiedge/IndiMQ)
project. It works with any MQTT broker.

- **Transports:** one URL picks the transport: `mqtt://`, `mqtts://`, `ws://`, `wss://`, `quic://` or
  `unix://`.
- **Reconnect:** the client reconnects with backoff and jitter, and subscribes again when the server lost
  the session. Unacknowledged QoS 1 and 2 messages are resent.
- **Offline queue:** messages published while offline are sent after reconnecting. They can also be kept
  on disk across restarts.
- **Request/response:** MQTT 5 request/response with response topics and correlation data.
- **TLS:** optional post-quantum key exchange (ML-KEM), with hybrid or ML-KEM-only modes.
- **Sparkplug B edge nodes:** bdSeq, seq, NDEATH will and rebirth are handled for you.
- **MQTT-SN client over UDP:** topic registration, QoS -1 to 2, and sleeping clients.

```rust
use indimq_client::{Client, QoS};

#[tokio::main]
async fn main() -> indimq_client::Result<()> {
    let client = Client::builder("mqtt://localhost:1883").client_id("sensor-1").connect().await?;
    let mut sub = client.subscribe("plant/#", QoS::AtLeastOnce).await?;
    client.publish("plant/line1/temperature", "21.5").qos(QoS::AtLeastOnce).send().await?;
    while let Some(msg) = sub.recv().await {
        println!("{} = {}", msg.topic(), msg.payload_str().unwrap_or("?"));
    }
    Ok(())
}
```

The guide covers cargo features, reconnect, the disk store, TLS, Sparkplug B and MQTT-SN:
[docs/client.md](https://github.com/kovaiedge/IndiMQ/blob/main/docs/client.md).

License: MIT OR Apache-2.0.
