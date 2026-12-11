//! Plugin API.
//!
//! A plugin is any type implementing [`Hook`]. Hooks run in registration
//! order. Hot-path hooks (`authorize`, `on_publish`) are synchronous and must
//! not block: hand slow work (HTTP calls, disk) to a task you own through a
//! channel, as the rule engine and connectors do.

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Instant, SystemTime},
};

use bytes::Bytes;
use indimq_codec::{Properties, QoS, Str};

use crate::BrokerHandle;

/// Who a client is, as seen by hooks.
#[derive(Debug, Clone)]
pub struct ClientInfo {
    pub client_id: Arc<str>,
    pub username: Option<Arc<str>>,
    /// `None` for in-process clients.
    pub peer: Option<SocketAddr>,
    /// Protocol level: 3, 4 (3.1.1) or 5.
    pub protocol: u8,
    /// Name of the listener the client came in on (`$internal` for the
    /// broker and plugins, `$local` for in-process clients).
    pub listener: Arc<str>,
}

impl ClientInfo {
    pub fn internal(id: &str) -> ClientInfo {
        ClientInfo { client_id: id.into(), username: None, peer: None, protocol: 5, listener: "$internal".into() }
    }
}

/// Credentials presented in CONNECT.
pub struct ConnectInfo<'a> {
    pub client_id: &'a str,
    pub username: Option<&'a str>,
    pub password: Option<&'a [u8]>,
    pub peer: Option<SocketAddr>,
    pub clean_session: bool,
    pub protocol: u8,
    pub listener: &'a str,
}

/// An application message moving through the broker.
#[derive(Debug, Clone)]
pub struct Message {
    pub topic: Str,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    /// Client id of the publisher.
    pub from: Arc<str>,
    pub timestamp: SystemTime,
    /// When the broker received it (for MQTT 5 message expiry).
    pub received: Instant,
    /// MQTT 5 properties (user properties, content type, response topic,
    /// correlation data, payload format, message expiry). Forwarded to
    /// MQTT 5 subscribers, dropped for 3.x subscribers.
    pub props: Option<Arc<Properties>>,
    /// Cluster node the message came from (`None` = this node).
    pub origin_node: Option<Arc<str>>,
}

impl Message {
    pub fn new(topic: impl Into<Str>, payload: impl Into<Bytes>, qos: QoS, retain: bool, from: Arc<str>) -> Message {
        Message {
            topic: topic.into(),
            payload: payload.into(),
            qos,
            retain,
            from,
            timestamp: SystemTime::now(),
            received: Instant::now(),
            props: None,
            origin_node: None,
        }
    }

    pub fn with_props(mut self, props: Properties) -> Message {
        self.props = if props.is_empty() { None } else { Some(Arc::new(props)) };
        self
    }

    /// Seconds left before expiry: `None` = never expires, `Some(0)` = expired.
    #[inline]
    pub fn remaining_expiry(&self) -> Option<u32> {
        let e = self.props.as_ref()?.message_expiry_interval?;
        let el = self.received.elapsed().as_secs();
        Some((e as u64).saturating_sub(el) as u32)
    }

    pub fn user_property(&self, key: &str) -> Option<&str> {
        self.props.as_ref()?.user_properties.iter().find(|(k, _)| &**k == key).map(|(_, v)| &**v)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// No opinion; ask the next hook (or fall back to the default).
    Continue,
    Allow,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Publish,
    Subscribe,
}

/// What `on_publish` wants done with a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    /// Drop the message silently (acks are still sent).
    Drop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DisconnectReason {
    /// Client sent DISCONNECT.
    Normal,
    /// Socket closed or errored without DISCONNECT.
    ConnectionLost,
    KeepAliveTimeout,
    ProtocolError,
    /// Another connection took over the client id.
    TakenOver,
    Shutdown,
    /// An administrator or plugin kicked the client.
    Kicked,
    /// Disconnected by slow-subscriber protection or a write timeout.
    SlowConsumer,
    /// Disconnected because a ban now matches it.
    Banned,
    /// Disconnected to move it to another server (MQTT 5 Server Reference).
    Redirected,
}

/// One step of an MQTT 5 enhanced authentication exchange (AUTH packets).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthStep {
    /// Send AUTH "Continue Authentication" (0x18) with this data and wait
    /// for the client's next AUTH packet.
    Continue(Option<Bytes>),
    /// Authenticated. `data` is sent to the client (CONNACK or AUTH 0x00);
    /// `username` (if set) becomes the client's identity for ACLs.
    Success { data: Option<Bytes>, username: Option<String> },
    /// Refuse with an MQTT 5 reason code (e.g. 0x87 Not authorized).
    Fail(u8),
}

/// Per-connection state a hook keeps between AUTH steps.
pub type AuthState = Option<Box<dyn std::any::Any + Send>>;

pub trait Hook: Send + Sync + 'static {
    fn name(&self) -> &str;

    /// Called once when the broker starts. Keep `broker.downgrade()` if you
    /// need to publish later; holding a strong handle keeps the broker alive.
    fn on_start(&self, _broker: &BrokerHandle) {}

    fn authenticate(&self, _conn: &ConnectInfo<'_>) -> Decision {
        Decision::Continue
    }

    /// Does this hook implement MQTT 5 enhanced authentication `method`
    /// (e.g. "SCRAM-SHA-256")?
    fn supports_auth_method(&self, _method: &str) -> bool {
        false
    }

    /// One step of an enhanced authentication exchange. Called first with
    /// the CONNECT's Authentication Data (state is `None`), then with each
    /// AUTH packet's data. Also used for re-authentication (AUTH 0x19)
    /// after the connection is up, with fresh state.
    fn auth_exchange(&self, _conn: &ConnectInfo<'_>, _method: &str, _data: Option<&[u8]>, _state: &mut AuthState) -> AuthStep {
        AuthStep::Fail(indimq_codec::reason::BAD_AUTHENTICATION_METHOD)
    }

    /// Hot path for publishes: keep it fast, cache if needed.
    fn authorize(&self, _client: &ClientInfo, _action: Action, _topic: &str) -> Decision {
        Decision::Continue
    }

    fn on_connected(&self, _client: &ClientInfo) {}

    fn on_disconnected(&self, _client: &ClientInfo, _reason: DisconnectReason) {}

    /// Return `false` to reject the subscription (SUBACK 0x80).
    fn on_subscribe(&self, _client: &ClientInfo, _filter: &str, _qos: QoS) -> bool {
        true
    }

    fn on_unsubscribe(&self, _client: &ClientInfo, _filter: &str) {}

    /// Hot path: may rewrite the message in place or drop it.
    fn on_publish(&self, _client: &ClientInfo, _msg: &mut Message) -> Flow {
        Flow::Continue
    }

    /// A persistent session expired and was removed.
    fn on_session_expired(&self, _client_id: &str) {}

    fn on_shutdown(&self) {}
}

#[derive(Default, Clone)]
pub(crate) struct Hooks {
    list: Arc<[Arc<dyn Hook>]>,
}

impl Hooks {
    pub(crate) fn new(list: Vec<Arc<dyn Hook>>) -> Hooks {
        Hooks { list: list.into() }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Arc<dyn Hook>> {
        self.list.iter()
    }

    /// First hook implementing an enhanced auth method.
    pub(crate) fn auth_provider(&self, method: &str) -> Option<Arc<dyn Hook>> {
        self.list.iter().find(|h| h.supports_auth_method(method)).cloned()
    }

    pub(crate) fn authenticate(&self, c: &ConnectInfo<'_>, allow_anonymous: bool) -> bool {
        for h in self.list.iter() {
            match h.authenticate(c) {
                Decision::Continue => continue,
                Decision::Allow => return true,
                Decision::Deny => return false,
            }
        }
        allow_anonymous || c.username.is_some()
    }

    #[inline]
    pub(crate) fn authorize(&self, c: &ClientInfo, a: Action, topic: &str) -> bool {
        for h in self.list.iter() {
            match h.authorize(c, a, topic) {
                Decision::Continue => continue,
                Decision::Allow => return true,
                Decision::Deny => return false,
            }
        }
        true
    }

    #[inline]
    pub(crate) fn on_publish(&self, c: &ClientInfo, m: &mut Message) -> Flow {
        for h in self.list.iter() {
            if h.on_publish(c, m) == Flow::Drop {
                return Flow::Drop;
            }
        }
        Flow::Continue
    }

    pub(crate) fn on_subscribe(&self, c: &ClientInfo, f: &str, q: QoS) -> bool {
        self.list.iter().all(|h| h.on_subscribe(c, f, q))
    }
}
