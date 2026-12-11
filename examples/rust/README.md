# Embedding IndiMQ in Rust

```bash
cargo run -p indimq-examples --example embed           # broker + in-process client
cargo run -p indimq-examples --example custom_hook     # your own auth, ACL and message hook
cargo run -p indimq-examples --example edge_pipeline   # convert and republish, with persistence
```

`indimq` is a library first: `Broker::builder()` takes the same `Config` the
daemon builds from TOML, `Hook` is the plugin interface (authenticate,
authorize, on_publish, on_subscribe, enhanced auth, session events), and
`BrokerHandle` gives you publish, `local_client`, `clients`, `kick`, `ban`,
`retained`, `listeners`, `stats` and more. See the crate docs:
`cargo doc -p indimq --open`.
