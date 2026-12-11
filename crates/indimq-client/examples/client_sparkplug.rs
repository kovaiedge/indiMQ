//! A Sparkplug B edge node with one device.
//!
//! ```sh
//! cargo run -p indimq-client --features sparkplug --example client_sparkplug -- mqtt://localhost:1883
//! ```

use std::time::Duration;

use indimq_client::sparkplug::{metric, EdgeNode};

#[tokio::main]
async fn main() -> indimq_client::Result<()> {
    let url = std::env::args().nth(1).unwrap_or_else(|| "mqtt://localhost:1883".into());
    let (node, mut commands) = EdgeNode::builder(&url, "plant1", "example-gateway").connect().await?;
    node.birth(vec![metric("Temperature", 21.5_f64), metric("Firmware", "1.4.2")])?;
    node.device_birth("pump-1", vec![metric("Speed", 1450_i32), metric("Running", true)])?;

    tokio::spawn(async move {
        while let Some(cmd) = commands.recv().await {
            println!("command for {:?}: {:?}", cmd.device, cmd.payload.metrics);
        }
    });

    let mut t = 21.5_f64;
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        t += 0.2;
        // Fails with NotConnected while offline; the node births again after reconnecting.
        if let Err(e) = node.data(vec![metric("Temperature", t)]) {
            eprintln!("not sent: {e}");
        }
    }
}
