//! Publish and subscribe, with reconnect and an offline queue.
//!
//! ```sh
//! cargo run -p indimq-client --example client_pubsub -- mqtt://localhost:1883
//! ```

use std::time::Duration;

use indimq_client::{Client, Event, QoS, Reconnect, Will};

#[tokio::main]
async fn main() -> indimq_client::Result<()> {
    let url = std::env::args().nth(1).unwrap_or_else(|| "mqtt://localhost:1883".into());
    let client = Client::builder(&url)
        .client_id("example-sensor")
        .keep_alive(Duration::from_secs(30))
        .will(Will::new("example/status", "offline").retain(true))
        .reconnect(Reconnect::backoff(Duration::from_millis(500), Duration::from_secs(30)))
        .connect()
        .await?;

    let mut events = client.events();
    tokio::spawn(async move {
        while let Ok(e) = events.recv().await {
            if let Event::Disconnected { reason } = &e {
                eprintln!("disconnected: {reason}");
            } else {
                eprintln!("{e:?}");
            }
        }
    });

    client.publish("example/status", "online").retain(true).qos(QoS::AtLeastOnce).send().await?;
    let mut sub = client.subscribe("example/temperature", QoS::AtLeastOnce).await?;

    let c = client.clone();
    tokio::spawn(async move {
        let mut t = 20.0_f64;
        loop {
            t += 0.1;
            // Waits for PUBACK; while offline it waits in the queue instead.
            if let Err(e) = c.publish("example/temperature", format!("{t:.1}")).qos(QoS::AtLeastOnce).send().await {
                eprintln!("publish failed: {e}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });

    while let Some(msg) = sub.recv().await {
        println!("{} = {}", msg.topic(), msg.payload_str().unwrap_or("<binary>"));
    }
    Ok(())
}
