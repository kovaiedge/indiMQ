//! # IndiMQ client
//!
//! An async MQTT 3.1.1 / 5 client for Tokio, from the IndiMQ project. It works
//! with any MQTT broker, not only IndiMQ.
//!
//! * One URL picks the transport: `mqtt://`, `mqtts://`, `ws://`, `wss://`,
//!   `quic://` or `unix://` (TLS, WebSocket and QUIC are cargo features).
//! * Reconnects on its own with backoff and jitter; re-subscribes when the
//!   server lost the session; resends unacknowledged QoS 1/2 messages.
//! * Offline queue: messages published while disconnected are sent after
//!   reconnecting, optionally kept on disk across restarts (`persist`).
//! * Request/response over MQTT 5 response topics and correlation data.
//! * Optional size limit per subscription: drop oldest, drop newest, or
//!   backpressure ([`Limit`]).
//! * Optional post-quantum TLS key exchange (`pq`).
//! * Sparkplug B edge nodes (module `sparkplug`, feature `sparkplug`) and an
//!   MQTT-SN client over UDP (module `mqttsn`, feature `mqttsn`).
//!
//! ```no_run
//! use indimq_client::{Client, QoS};
//!
//! # async fn demo() -> indimq_client::Result<()> {
//! let client = Client::builder("mqtt://localhost:1883").client_id("sensor-1").connect().await?;
//!
//! let mut sub = client.subscribe("plant/+/temperature", QoS::AtLeastOnce).await?;
//! client.publish("plant/line1/temperature", "21.5").qos(QoS::AtLeastOnce).send().await?;
//!
//! while let Some(msg) = sub.recv().await {
//!     println!("{} = {}", msg.topic(), msg.payload_str().unwrap_or("?"));
//! }
//! # Ok(()) }
//! ```

#![warn(missing_debug_implementations)]

mod client;
mod error;
mod options;
mod queue;
mod store;
mod transport;

#[cfg(feature = "mqttsn")]
pub mod mqttsn;
#[cfg(feature = "sparkplug")]
pub mod sparkplug;

pub use client::{Client, ClientBuilder, Event, Message, PublishBuilder, RequestBuilder, ServerInfo, Subscription};
pub use error::{Error, Result};
pub use indimq_codec::{Properties, QoS, SubOptions};
pub use options::{KeyExchange, Reconnect, TlsOptions, Will};
pub use queue::{Limit, Overflow};

/// The underlying MQTT codec, for MQTT 5 properties and reason codes.
pub use indimq_codec as codec;

/// Whether this build can use post-quantum key exchange.
pub const PQ_AVAILABLE: bool = cfg!(feature = "pq");
