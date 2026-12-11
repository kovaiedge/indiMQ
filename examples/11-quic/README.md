# 11 - MQTT over QUIC

```bash
../gen-certs.sh certs
indimqd -c indimq.toml
```

QUIC suits phones and vehicles: no head-of-line blocking from TCP, faster
reconnects on changing networks, TLS 1.3 built in. Clients open one
bidirectional stream with ALPN `mqtt` and speak normal MQTT on it, which is
what EMQX and NanoMQ QUIC clients do (e.g. NanoSDK, `emqtt` with QUIC).
QUIC and TCP clients share topics, sessions and ACLs (listener name
`mobile` is visible to ACL rules).

Open UDP 14567 in firewalls. The test suite has a Rust client example
(`crates/indimqd/tests/transports.rs`, `mqtt_over_quic`) using `quinn`.
