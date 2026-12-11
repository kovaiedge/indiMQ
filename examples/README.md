# IndiMQ examples

Each folder is a self-contained scenario: an `indimq.toml`, a README with
commands to try it, and scripts or compose files where needed. Every config
is checked in CI (`cargo test -p indimqd --test examples`), so they stay valid.

| Folder | Scenario |
|---|---|
| [01-quickstart](01-quickstart) | Smallest useful broker: one local listener, anonymous clients |
| [02-tls-mtls](02-tls-mtls) | TLS, mutual TLS with client certificates, secure WebSocket |
| [03-auth-acl](03-auth-acl) | Users, per-client ACLs with `%c` / `%u`, the `$admin` API, SCRAM |
| [04-persistence-protection](04-persistence-protection) | Survive restarts; bans, flapping and slow-subscriber protection |
| [05-cluster](05-cluster) | Three nodes in a full mesh with Docker Compose, mutual TLS links |
| [06-edge-to-cloud](06-edge-to-cloud) | Edge broker that bridges to a cloud broker with store-and-forward |
| [07-rule-engine](07-rule-engine) | SQL rules: alerts, republish, HTTPS webhook, file audit log |
| [08-sparkplug-uns](08-sparkplug-uns) | Sparkplug B decoding, state tracking and a Unified Namespace |
| [09-mqtt-sn](09-mqtt-sn) | UDP gateway for constrained sensors, with a Python test client |
| [10-load-balancer](10-load-balancer) | Two brokers behind HAProxy with the PROXY protocol |
| [11-quic](11-quic) | MQTT over QUIC for mobile and lossy links |
| [12-dashboard-mcp](12-dashboard-mcp) | Web dashboard over HTTPS and an MCP server for AI agents |
| [13-edge-gateway](13-edge-gateway) | Small ARM gateway (Raspberry Pi, Yocto): tight limits, one worker |
| [14-docker](14-docker) | Container with mounted config and a data volume |
| [15-kubernetes](15-kubernetes) | StatefulSet with persistent storage and a headless service |
| [16-protocol-features](16-protocol-features) | Delayed publish, topic rewrite, auto-subscribe, redirect, response info |
| [rust](rust) | Embedding the broker in your own Rust program |

## Certificates

Scenarios that use TLS read `certs/ca.pem`, `certs/server.pem`,
`certs/server.key`, `certs/client.pem` and `certs/client.key`. Create a
throwaway set (for testing only) with:

```bash
./gen-certs.sh            # writes ./certs (server cert for localhost and 127.0.0.1)
```

## Test clients

The READMEs use the Mosquitto command-line clients (`mosquitto_pub`,
`mosquitto_sub`, from the `mosquitto-clients` package). Any MQTT client works.
