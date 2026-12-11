//! MQTT settings that can be changed while the broker runs (dashboard
//! "MQTT settings"), like EMQX's MQTT, session, retainer, system topic and
//! overload protection settings.
//!
//! New connections and sessions use the new values; connected clients keep
//! the ones they connected with.

use std::time::Duration;

use indimq::{AuthFailureConfig, Config, DelayedConfig, FlappingConfig, QoS, SlowAction, SlowSubscriberConfig};
use serde::{Deserialize, Serialize};

/// Every live MQTT setting. Durations are whole seconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MqttSettings {
    // ----------------------------------------------------------- general
    /// Largest MQTT packet accepted, in bytes.
    pub max_packet_size: usize,
    /// Longest client id accepted (at least 23).
    pub max_client_id_len: usize,
    /// Most levels in a topic name or filter.
    pub max_topic_levels: usize,
    /// Highest QoS accepted for publishes and granted to subscriptions (0-2).
    pub max_qos: u8,
    /// Topic aliases accepted from MQTT 5 clients (0 = none).
    pub topic_alias_maximum: u16,
    /// Retained messages are supported.
    pub retain_available: bool,
    /// Wildcard (`+`, `#`) subscriptions are allowed.
    pub wildcard_subscription: bool,
    /// Shared subscriptions (`$share/<group>/...`) are allowed.
    pub shared_subscription: bool,
    /// Clients may publish to `$` topics.
    pub allow_dollar_publish: bool,
    // ----------------------------------------------------------- connections
    /// Clients may connect without a username.
    pub allow_anonymous: bool,
    /// Connections accepted at once, over all listeners.
    pub max_connections: usize,
    /// Seconds a new connection may take to send CONNECT (and finish TLS).
    pub idle_timeout_secs: u64,
    /// A client is disconnected after keepalive × this without a packet.
    pub keep_alive_multiplier: f32,
    /// Cap on the keepalive clients may ask for, in seconds (0 = accept any).
    pub max_keep_alive: u16,
    // ----------------------------------------------------------- sessions
    /// Unacknowledged outbound QoS 1/2 messages per client (inflight window).
    pub max_inflight: u16,
    /// Inbound QoS 2 messages awaiting PUBREL per client (MQTT 5 Receive Maximum).
    pub receive_maximum: u16,
    /// Messages queued per session (like EMQX's max mailbox size / max_mqueue_len).
    pub max_queued: usize,
    /// Payload bytes queued per session, 0 = no limit (like EMQX's max heap size).
    pub max_queued_bytes: usize,
    /// Queue QoS 0 messages for offline persistent sessions too.
    pub queue_qos0: bool,
    /// Session lifetime for MQTT 3.1.1 clients with clean_session = false, in seconds.
    pub session_expiry_secs: u64,
    /// Upper bound for the MQTT 5 Session Expiry Interval, in seconds.
    pub max_session_expiry_secs: u64,
    /// Subscriptions per client.
    pub max_subscriptions_per_client: usize,
    /// Sessions (connected and persisted).
    pub max_sessions: usize,
    // ----------------------------------------------------------- retainer
    /// Retained messages stored.
    pub max_retained: usize,
    /// Retained messages with a larger payload are delivered but not stored (0 = no limit).
    pub max_retained_payload: usize,
    // ----------------------------------------------------------- system topics
    /// Seconds between `$SYS/broker/...` updates (0 = off).
    pub sys_interval_secs: u64,
    // ----------------------------------------------------------- delayed publish
    /// Accept `$delayed/<seconds>/<topic>`.
    pub delayed_enabled: bool,
    /// Longest delay, in seconds.
    pub delayed_max_secs: u64,
    /// Delayed messages waiting at once.
    pub delayed_max_messages: usize,
    // ----------------------------------------------------------- protection
    /// Disconnect a client whose socket accepts no data for this many seconds (0 = never).
    pub write_timeout_secs: u64,
    /// Flapping detection: ban a client id that reconnects too often.
    pub flapping: Flapping,
    /// Ban a source IP after repeated failed logins.
    pub auth_failures: AuthFailures,
    /// Act on subscribers that cannot keep up.
    pub slow_subscriber: SlowSubscriber,
}

/// Flapping detection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Flapping {
    /// Detect flapping clients.
    pub enabled: bool,
    /// Counting window, seconds.
    pub window_secs: u64,
    /// Connections allowed in the window.
    pub max_connects: u32,
    /// Ban length, seconds.
    pub ban_secs: u64,
}

/// Failed-login protection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AuthFailures {
    /// Ban IPs after repeated failed logins.
    pub enabled: bool,
    /// Counting window, seconds.
    pub window_secs: u64,
    /// Failed logins allowed in the window.
    pub max_failures: u32,
    /// Ban length, seconds.
    pub ban_secs: u64,
}

/// Slow-subscriber protection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SlowSubscriber {
    /// Detect slow subscribers.
    pub enabled: bool,
    /// Queued messages above which a client counts as slow.
    pub max_backlog: usize,
    /// In-flight messages unacknowledged this long count as slow, seconds.
    pub ack_timeout_secs: u64,
    /// How long a client must stay slow before acting, seconds.
    pub grace_secs: u64,
    /// `warn`, `disconnect` or `ban`.
    pub action: String,
    /// Ban length for `action = "ban"`, seconds.
    pub ban_secs: u64,
}

impl Default for MqttSettings {
    fn default() -> Self {
        MqttSettings::from_config(&Config::default())
    }
}

fn secs(d: Duration) -> u64 {
    d.as_secs()
}

impl MqttSettings {
    /// The settings a broker config has.
    pub fn from_config(c: &Config) -> MqttSettings {
        let p = &c.protection;
        let fd = FlappingConfig::default();
        let ad = AuthFailureConfig::default();
        let sd = SlowSubscriberConfig::default();
        let dd = DelayedConfig::default();
        let (action, ban) = match p.slow_subscriber.as_ref().map(|s| s.action) {
            Some(SlowAction::Warn) => ("warn", 300),
            Some(SlowAction::Ban(d)) => ("ban", d.as_secs()),
            _ => ("disconnect", 300),
        };
        MqttSettings {
            max_packet_size: c.max_packet_size,
            max_client_id_len: c.max_client_id_len,
            max_topic_levels: c.max_topic_levels,
            max_qos: c.max_qos as u8,
            topic_alias_maximum: c.topic_alias_maximum,
            retain_available: c.retain_available,
            wildcard_subscription: c.wildcard_subscription,
            shared_subscription: c.shared_subscription,
            allow_dollar_publish: c.allow_dollar_publish,
            allow_anonymous: c.allow_anonymous,
            max_connections: c.max_connections,
            idle_timeout_secs: secs(c.connect_timeout),
            keep_alive_multiplier: c.keep_alive_multiplier,
            max_keep_alive: c.max_keep_alive,
            max_inflight: c.max_inflight,
            receive_maximum: c.receive_maximum,
            max_queued: c.max_queued,
            max_queued_bytes: c.max_queued_bytes,
            queue_qos0: c.queue_qos0,
            session_expiry_secs: secs(c.session_expiry),
            max_session_expiry_secs: secs(c.max_session_expiry),
            max_subscriptions_per_client: c.max_subscriptions_per_client,
            max_sessions: c.max_sessions,
            max_retained: c.max_retained,
            max_retained_payload: c.max_retained_payload,
            sys_interval_secs: c.sys_interval.map(secs).unwrap_or(0),
            delayed_enabled: c.delayed.is_some(),
            delayed_max_secs: secs(c.delayed.as_ref().unwrap_or(&dd).max_delay),
            delayed_max_messages: c.delayed.as_ref().unwrap_or(&dd).max_messages,
            write_timeout_secs: p.write_timeout.map(secs).unwrap_or(0),
            flapping: {
                let f = p.flapping.as_ref().unwrap_or(&fd);
                Flapping { enabled: p.flapping.is_some(), window_secs: secs(f.window), max_connects: f.max_connects, ban_secs: secs(f.ban) }
            },
            auth_failures: {
                let a = p.auth_failures.as_ref().unwrap_or(&ad);
                AuthFailures { enabled: p.auth_failures.is_some(), window_secs: secs(a.window), max_failures: a.max_failures, ban_secs: secs(a.ban) }
            },
            slow_subscriber: {
                let s = p.slow_subscriber.as_ref().unwrap_or(&sd);
                SlowSubscriber {
                    enabled: p.slow_subscriber.is_some(),
                    max_backlog: s.max_backlog,
                    ack_timeout_secs: secs(s.ack_timeout),
                    grace_secs: secs(s.grace),
                    action: action.into(),
                    ban_secs: ban,
                }
            },
        }
    }

    /// Check the values; the error names the setting.
    pub fn validate(&self) -> Result<(), String> {
        let bad = |k: &str, why: &str| Err(format!("{k}: {why}"));
        if !(64..=268_435_455).contains(&self.max_packet_size) {
            return bad("max_packet_size", "must be between 64 bytes and 256 MB");
        }
        if self.max_client_id_len < 23 {
            return bad("max_client_id_len", "MQTT requires at least 23");
        }
        if self.max_topic_levels == 0 {
            return bad("max_topic_levels", "must be at least 1");
        }
        if self.max_qos > 2 {
            return bad("max_qos", "must be 0, 1 or 2");
        }
        if !(1.0..=10.0).contains(&self.keep_alive_multiplier) {
            return bad("keep_alive_multiplier", "must be between 1 and 10");
        }
        if self.idle_timeout_secs == 0 {
            return bad("idle_timeout_secs", "must be at least 1");
        }
        if self.max_inflight == 0 || self.receive_maximum == 0 {
            return bad("max_inflight / receive_maximum", "must be at least 1");
        }
        if self.max_queued == 0 {
            return bad("max_queued", "must be at least 1");
        }
        if self.max_session_expiry_secs < self.session_expiry_secs {
            return bad("max_session_expiry_secs", "must be at least session_expiry_secs");
        }
        if !["warn", "disconnect", "ban"].contains(&self.slow_subscriber.action.as_str()) {
            return bad("slow_subscriber.action", "must be warn, disconnect or ban");
        }
        if self.flapping.enabled && (self.flapping.window_secs == 0 || self.flapping.max_connects == 0) {
            return bad("flapping", "window and max connects must be at least 1");
        }
        if self.auth_failures.enabled && (self.auth_failures.window_secs == 0 || self.auth_failures.max_failures == 0) {
            return bad("auth_failures", "window and max failures must be at least 1");
        }
        Ok(())
    }

    /// Write these settings into a broker config.
    pub fn apply(&self, c: &mut Config) -> Result<(), String> {
        self.validate()?;
        c.max_packet_size = self.max_packet_size;
        c.max_client_id_len = self.max_client_id_len;
        c.max_topic_levels = self.max_topic_levels;
        c.max_qos = QoS::from_u8(self.max_qos).map_err(|_| "max_qos must be 0, 1 or 2".to_string())?;
        c.topic_alias_maximum = self.topic_alias_maximum;
        c.retain_available = self.retain_available;
        c.wildcard_subscription = self.wildcard_subscription;
        c.shared_subscription = self.shared_subscription;
        c.allow_dollar_publish = self.allow_dollar_publish;
        c.allow_anonymous = self.allow_anonymous;
        c.max_connections = self.max_connections;
        c.connect_timeout = Duration::from_secs(self.idle_timeout_secs);
        c.keep_alive_multiplier = self.keep_alive_multiplier;
        c.max_keep_alive = self.max_keep_alive;
        c.max_inflight = self.max_inflight;
        c.receive_maximum = self.receive_maximum;
        c.max_queued = self.max_queued;
        c.max_queued_bytes = self.max_queued_bytes;
        c.queue_qos0 = self.queue_qos0;
        c.session_expiry = Duration::from_secs(self.session_expiry_secs);
        c.max_session_expiry = Duration::from_secs(self.max_session_expiry_secs);
        c.max_subscriptions_per_client = self.max_subscriptions_per_client;
        c.max_sessions = self.max_sessions;
        c.max_retained = self.max_retained;
        c.max_retained_payload = self.max_retained_payload;
        c.sys_interval = (self.sys_interval_secs > 0).then(|| Duration::from_secs(self.sys_interval_secs));
        c.delayed =
            self.delayed_enabled.then(|| DelayedConfig { max_delay: Duration::from_secs(self.delayed_max_secs), max_messages: self.delayed_max_messages });
        let p = &mut c.protection;
        p.write_timeout = (self.write_timeout_secs > 0).then(|| Duration::from_secs(self.write_timeout_secs));
        let f = &self.flapping;
        p.flapping = f.enabled.then(|| FlappingConfig {
            window: Duration::from_secs(f.window_secs),
            max_connects: f.max_connects,
            ban: Duration::from_secs(f.ban_secs),
        });
        let a = &self.auth_failures;
        p.auth_failures = a.enabled.then(|| AuthFailureConfig {
            window: Duration::from_secs(a.window_secs),
            max_failures: a.max_failures,
            ban: Duration::from_secs(a.ban_secs),
        });
        let s = &self.slow_subscriber;
        p.slow_subscriber = s.enabled.then(|| SlowSubscriberConfig {
            max_backlog: s.max_backlog,
            ack_timeout: Duration::from_secs(s.ack_timeout_secs.max(1)),
            grace: Duration::from_secs(s.grace_secs),
            action: match s.action.as_str() {
                "warn" => SlowAction::Warn,
                "ban" => SlowAction::Ban(Duration::from_secs(s.ban_secs.max(1))),
                _ => SlowAction::Disconnect,
            },
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_validation() {
        let mut s = MqttSettings::default();
        assert_eq!(s.max_qos, 2);
        assert!(!s.flapping.enabled);
        s.flapping.enabled = true;
        s.max_qos = 1;
        s.slow_subscriber = SlowSubscriber { enabled: true, action: "ban".into(), ban_secs: 60, ..s.slow_subscriber };
        let mut c = Config::default();
        s.apply(&mut c).unwrap();
        assert_eq!(c.max_qos, QoS::AtLeastOnce);
        assert!(c.protection.flapping.is_some());
        assert_eq!(MqttSettings::from_config(&c), s);
        s.max_client_id_len = 5;
        assert!(s.apply(&mut c).unwrap_err().contains("max_client_id_len"));
    }
}
