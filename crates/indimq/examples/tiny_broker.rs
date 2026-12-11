//! The smallest useful IndiMQ: a plain-TCP MQTT broker in a few lines.
//! Used to measure the footprint of the broker core:
//!
//! ```sh
//! cargo build -p indimq --example tiny_broker --no-default-features --profile min-size
//! ```

use indimq::{Broker, Config, ListenerConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let addr = std::env::args().nth(1).unwrap_or_else(|| "127.0.0.1:1883".into());
    let cfg = Config { listeners: vec![ListenerConfig::tcp("tcp", addr.parse().expect("address"))], ..Default::default() };
    let running = Broker::builder().config(cfg).build().start().await?;
    eprintln!("listening on {:?}", running.local_addrs);
    tokio::signal::ctrl_c().await?;
    Ok(())
}
