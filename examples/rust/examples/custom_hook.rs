//! A plugin: authenticate against your own user store, restrict topics per
//! user, and enrich messages on the way through.
//!
//!   cargo run -p indimq-examples --example custom_hook
//!   mosquitto_pub -u alice -P wonderland -t users/alice/temp -m 20

use indimq::{Action, Broker, ClientInfo, Config, ConnectInfo, Decision, Flow, Hook, ListenerConfig, Message};

struct MyAuth;

impl Hook for MyAuth {
    fn name(&self) -> &str {
        "my-auth"
    }

    fn authenticate(&self, c: &ConnectInfo<'_>) -> Decision {
        // Replace with a database or LDAP lookup (cache it: this is called per CONNECT).
        match (c.username, c.password) {
            (Some("alice"), Some(b"wonderland")) => Decision::Allow,
            _ => Decision::Deny,
        }
    }

    fn authorize(&self, client: &ClientInfo, _action: Action, topic: &str) -> Decision {
        // Hot path: keep it allocation-free. Users only touch users/<name>/...
        let Some(user) = client.username.as_deref() else { return Decision::Deny };
        let own = topic.strip_prefix("users/").and_then(|t| t.strip_prefix(user)).is_some_and(|t| t.is_empty() || t.starts_with('/'));
        if own {
            Decision::Allow
        } else {
            Decision::Deny
        }
    }

    fn on_publish(&self, client: &ClientInfo, msg: &mut Message) -> Flow {
        // Drop empty payloads, tag everything else with who sent it.
        if msg.payload.is_empty() && !msg.retain {
            return Flow::Drop;
        }
        let mut p = msg.props.as_deref().cloned().unwrap_or_default();
        p.user_properties.push(("sender".into(), client.client_id.to_string().into()));
        msg.props = Some(std::sync::Arc::new(p));
        Flow::Continue
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let running = Broker::builder()
        .config(Config { listeners: vec![ListenerConfig::tcp("tcp", "127.0.0.1:1883".parse().unwrap())], allow_anonymous: false, ..Default::default() })
        .hook(MyAuth)
        .build()
        .start()
        .await?;
    println!("broker with a custom auth hook on {:?}", running.local_addrs);
    running.join.await.ok();
    Ok(())
}
