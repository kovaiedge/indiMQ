//! An MQTT-SN sensor talking to a gateway over UDP.
//!
//! ```sh
//! cargo run -p indimq-client --features mqttsn --example client_mqttsn -- 127.0.0.1:1884
//! ```

use std::time::Duration;

use indimq_client::mqttsn::{SnClient, SnOptions};

#[tokio::main]
async fn main() -> indimq_client::Result<()> {
    let gw = std::env::args().nth(1).unwrap_or_else(|| "127.0.0.1:1884".into());
    let sn = SnClient::connect(gw.as_str(), SnOptions::new("example-sn-sensor").will("example/sn/status", "offline", 1, false)).await?;
    let mut cmds = sn.subscribe("example/sn/cmd/#", 1).await?;
    tokio::spawn(async move {
        while let Some(m) = cmds.recv().await {
            println!("{} -> {:?}", m.topic, m.payload);
        }
    });
    let mut v = 0u32;
    loop {
        v += 1;
        sn.publish("example/sn/counter", v.to_string(), 1).await?;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}
