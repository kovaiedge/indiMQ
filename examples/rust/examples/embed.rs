//! Run a broker inside your program, with an in-process client that skips
//! the network entirely.
//!
//!   cargo run -p indimq-examples --example embed
//!   mosquitto_pub -p 1883 -t sensors/a -m 21.5    # from another terminal

use indimq::{Broker, Config, ListenerConfig, QoS};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let running = Broker::builder()
        .config(Config { listeners: vec![ListenerConfig::tcp("tcp", "127.0.0.1:1883".parse().unwrap())], ..Default::default() })
        .build()
        .start()
        .await?;
    println!("broker on {:?}", running.local_addrs);

    // In-process client: same routing, ACLs and plugins, no socket or codec.
    let mut app = running.handle.local_client("my-app");
    app.subscribe("sensors/#", QoS::AtLeastOnce);
    running.handle.publish("sensors/boot", "embedded broker is up", QoS::AtMostOnce, false);
    while let Some(m) = app.recv().await {
        println!("{} = {}", m.topic, String::from_utf8_lossy(&m.payload));
    }
    Ok(())
}
