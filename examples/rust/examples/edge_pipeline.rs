//! An edge pipeline in one process: devices publish raw readings, an
//! in-process worker converts and republishes them, persistence keeps
//! retained state across restarts.
//!
//!   cargo run -p indimq-examples --example edge_pipeline
//!   mosquitto_pub -t raw/boiler -m 1834          # tenths of a degree
//!   mosquitto_sub -t 'celsius/#' -v

use indimq::{Broker, Config, ListenerConfig, QoS, StoreConfig};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let running = Broker::builder()
        .config(Config {
            listeners: vec![ListenerConfig::tcp("tcp", "127.0.0.1:1883".parse().unwrap())],
            persistence: Some(StoreConfig::new("data/edge.redb")),
            ..Default::default()
        })
        .build()
        .start()
        .await?;
    let mut worker = running.handle.local_client("converter");
    worker.subscribe("raw/+", QoS::AtLeastOnce);
    println!("converting raw/<sensor> (tenths of a degree) to celsius/<sensor>");
    while let Some(m) = worker.recv().await {
        let sensor = m.topic.trim_start_matches("raw/");
        let Ok(tenths) = std::str::from_utf8(&m.payload).unwrap_or("").trim().parse::<f64>() else { continue };
        worker.publish(&format!("celsius/{sensor}"), format!("{:.1}", tenths / 10.0), QoS::AtLeastOnce, true);
    }
    Ok(())
}
