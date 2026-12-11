//! MQTT 5 request/response: a small service and a caller in one process.
//!
//! ```sh
//! cargo run -p indimq-client --example client_request -- mqtt://localhost:1883
//! ```

use std::time::Duration;

use indimq_client::{Client, QoS};

#[tokio::main]
async fn main() -> indimq_client::Result<()> {
    let url = std::env::args().nth(1).unwrap_or_else(|| "mqtt://localhost:1883".into());

    // The service answers on whatever response topic the caller gives.
    let service = Client::connect(&url, "example-clock-service").await?;
    let mut requests = service.subscribe("example/clock/now", QoS::AtLeastOnce).await?;
    let s = service.clone();
    tokio::spawn(async move {
        while let Some(req) = requests.recv().await {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
            let _ = s.respond(&req, now.to_string()).send().await;
        }
    });

    let caller = Client::connect(&url, "example-caller").await?;
    for _ in 0..3 {
        let reply = caller.request("example/clock/now", "").timeout(Duration::from_secs(5)).send().await?;
        println!("server time: {}", reply.payload_str().unwrap_or("?"));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Ok(())
}
