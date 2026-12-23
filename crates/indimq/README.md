# indimq

Embeddable, lightweight, high-throughput MQTT 3.1.1/5 broker.

The broker library of [IndiMQ](https://github.com/kovaiedge/indiMQ). Run it inside your own program, and extend it
with the same `Hook` trait that IndiMQ's own plugins use.

```rust
use indimq::{Broker, Config, ListenerConfig, QoS};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = ListenerConfig::tcp("mqtt", "127.0.0.1:1883".parse().unwrap());
    let running = Broker::builder()
        .config(Config { listeners: vec![listener], ..Default::default() })
        .build()
        .start()
        .await?;

    // In-process client: no TCP, no serialization.
    let mut app = running.handle.local_client("app");
    app.subscribe("sensors/#", QoS::AtLeastOnce);
    while let Some(msg) = app.recv().await {
        println!("{} {:?}", msg.topic, msg.payload);
    }
    Ok(())
}
```

More [embedding examples](https://github.com/kovaiedge/indiMQ/tree/main/examples/rust). To run a ready-made broker
instead, use [`indimqd`](https://crates.io/crates/indimqd) or the packages on the
[website](https://kovaiedge.io/indiMQ/).
