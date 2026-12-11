#![allow(dead_code)]

use std::time::Duration;

use indimq::{Broker, BrokerBuilder, Config, ListenerConfig, Running};
use indimq_codec::{Properties, Publish};
use indimq_connectors::client::{Client, ConnectOptions};
use tokio::time::timeout;

pub const T: Duration = Duration::from_secs(5);

pub fn cfg() -> Config {
    Config { listeners: vec![ListenerConfig::tcp("tcp", "127.0.0.1:0".parse().unwrap())], sys_interval: None, ..Default::default() }
}

pub async fn start(b: BrokerBuilder) -> (Running, String) {
    let r = b.build().start().await.unwrap();
    let a = r.local_addrs[0].to_string();
    (r, a)
}

pub async fn plain() -> (Running, String) {
    start(Broker::builder().config(cfg())).await
}

pub fn opts(id: &str) -> ConnectOptions {
    ConnectOptions { client_id: id.into(), ..Default::default() }
}

pub fn opts5(id: &str) -> ConnectOptions {
    ConnectOptions { client_id: id.into(), protocol: 5, ..Default::default() }
}

pub fn opts5p(id: &str, props: Properties) -> ConnectOptions {
    ConnectOptions { client_id: id.into(), protocol: 5, props, ..Default::default() }
}

pub async fn connect(addr: &str, id: &str) -> Client {
    Client::connect(addr, opts(id)).await.unwrap()
}

pub async fn connect5(addr: &str, id: &str) -> Client {
    Client::connect(addr, opts5(id)).await.unwrap()
}

pub async fn next(c: &mut Client) -> Publish {
    timeout(T, c.next_publish()).await.expect("timed out waiting for publish").unwrap()
}

pub async fn none(c: &mut Client) {
    assert!(timeout(Duration::from_millis(300), c.next_publish()).await.is_err(), "unexpected publish");
}

pub fn props() -> Properties {
    Properties::default()
}
