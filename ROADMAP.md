# IndiMQ roadmap


Last reviewed: 10 December 2026.

Candidate features and improvements, grouped by theme and roughly ordered by value within each group.
Effort: **S** = days, **M** = 1–3 weeks, **L** = a month or more.

## 1. Durability and clustering

| Item | Why | Effort |
|---|---|---|
| Per-client overrides of the queue limits and an offline-queue TTL | Different limits for different device classes | S |
| Raft-based cluster metadata (openraft) with shared session takeover | A client can reconnect to any node and resume its session; today links share routes only | L |
| Shared-subscription load balancing across nodes (not just local) | Horizontal scaling for `$share` consumers | M |
| Cluster auto-discovery (DNS SRV, Kubernetes API, static seeds) | Easier scaling in k8s/k3s | S |
| Rolling upgrade guarantees (versioned cluster protocol) | Zero-downtime upgrades | M |

## 2. Operations and observability

| Item | Why | Effort |
|---|---|---|
| Prometheus `/metrics` endpoint (connections, msg/s, bytes, queue depth, drops, per-listener) | First thing operators look for | S |
| OpenTelemetry traces for publish → route → deliver, and rule/connector spans | Debugging latency in pipelines | M |
| Grafana dashboard JSON + alert rules | Ready-made monitoring | S |
| ◐ Hot reload: listeners, MQTT settings, log level, rules and connectors change at runtime from the dashboard/API; still missing: TLS certificate reload (SIGHUP or file watch) | Rotate certs without restart | S (remaining) |
| ◐ Message tracing: live subscribe-by-filter in the dashboard's message tester and runtime log filters; still missing: time-boxed trace of one client ID, written to a file | Field debugging of a single device | S (remaining) |

## 3. Security

| Item | Why | Effort |
|---|---|---|
| ML-DSA (post-quantum) certificates, once rustls and MQTT client libraries support them | Quantum-safe authentication, not just key exchange | M |
| Per-IP / per-client rate limiting (connect rate, msg/s, bytes/s) | DoS resistance on public listeners | S |
| JWT authentication (HS/RS/ES, JWKS URL refresh) and claims-based ACL | Cloud/IdP integration | M |
| HTTP auth/ACL backend (delegate decisions to a REST service, with caching) | Integrate existing user databases | S |
| LDAP / Active Directory and PostgreSQL/Redis auth backends | Enterprise deployments | M |
| Client certificate CN/SAN → username mapping, CRL/OCSP checking | Device identity with mTLS | S |
| ◐ Secrets from environment / files: `INDIMQ__*` overrides with `__FILE`, hashed API tokens are shipped; still missing: Vault | Safer packaging | S (remaining) |
| Audit log (auth failures, admin actions, ACL changes) with a dashboard page | Compliance | S |
| Continuous fuzzing (cargo-fuzz targets in CI, OSS-Fuzz onboarding) | Catch parser bugs early | S |

## 4. Protocol and transport

| Item | Why | Effort |
|---|---|---|
| indimq-c: WebSocket transport, a disk-backed outbox, ready-made Zephyr and FreeRTOS platform files | Fewer porting steps on devices | M |
| `indimq-micro`: a `no_std` broker for microcontrollers (Embassy / `zephyr-lang-rust`): a few clients, QoS 0/1, retained messages in RAM | A local broker on a Cortex-M class controller | L |
| Sparkplug B primary host application in the client (STATE, rebirth requests, metric tracking) | Write SCADA hosts in Rust | M |

## 5. Data integration (rules and connectors)

| Item | Why | Effort |
|---|---|---|
| Kafka, NATS / JetStream, Redis Streams sinks and sources | Common streaming backbones | M |
| Time-series sinks: InfluxDB, TimescaleDB/PostgreSQL, QuestDB, TDengine | IIoT historian use cases | M |
| ◐ HTTPS webhooks: shipped with keep-alive and one retry; still missing: retries with backoff, batching and a dead-letter queue | Reliable delivery to cloud APIs | S (remaining) |
| Payload schema validation (JSON Schema, Protobuf, Avro) in the rule engine | Reject bad data at the edge | M |
| Rule engine functions: JSON path, math, time windows, aggregation, dedup | Edge analytics without extra services | M |
| Modbus TCP/RTU and OPC UA ingestion plugins (poll → publish) | Bring PLC data straight into MQTT | L |
| ◐ Sparkplug B: decoding, node/device state tracking, sequence checks, rebirth requests and a UNS mirror are shipped; still missing: primary host application mode and Sparkplug 3.0 TCK compliance | Full SCADA interoperability | M (remaining) |
| ◐ Bridge: store-and-forward with a bounded in-memory buffer and reconnect backoff are shipped; still missing: buffering on disk, multiple upstreams with failover, topic mapping | Edge-to-cloud links that survive outages | M (remaining) |

## 6. Extensibility

| Item | Why | Effort |
|---|---|---|
| WASM plugin runtime (wasmtime, sandboxed hooks) | Third-party plugins without recompiling or risking the broker | L |
| Python plugin host (PyO3) for rules/connectors | Fast prototyping for data teams | M |
| Stable plugin ABI and a plugin registry/manifest | Ecosystem growth | M |
| More MCP tools: rule authoring, connector setup, traffic summaries | AI-assisted operations | S |

## 7. Packaging and platforms

| Item | Why | Effort |
|---|---|---|
| Helm chart and a Kubernetes operator (CRDs for listeners, ACL, rules) | Cloud-native deployments | M |
| Yocto / OpenEmbedded `meta-indimq` layer, Buildroot package | Embedded Linux gateways | S |
| armv7 (32-bit) and RISC-V builds | Older and newer gateway hardware | S |
| Windows service and macOS (Homebrew) builds | Developer machines and Windows-based SCADA | S |
| Snap / Flatpak or OpenWrt package | Wider distribution | S |

## 8. Performance

| Item | Why | Effort |
|---|---|---|
| io_uring transport (tokio-uring / monoio) behind a feature flag | Lower CPU per message at very high fan-out | L |
| Zero-copy fan-out with shared `Bytes` for retained/QoS 0 at scale | Less memory bandwidth | M |
| Subscription trie compaction and per-shard routing | Millions of subscriptions | M |
| ◐ Benchmarks: reproducible runs with a documented test machine (`bench/run.sh`, `docs/benchmarks.md`); still missing: running them in CI as a regression gate | Keep performance from drifting | S (remaining) |

## Follow-ups from v0.2

| Item | Why | Effort |
|---|---|---|
| Store message bodies once for offline fan-out (refcounted) | Today each offline subscriber's queue holds its own copy on disk | M |
| Persist bans across restarts | Bans are memory-only | S |
| MQTT-SN: sessions with clean = false across gateway restarts, forwarder encapsulation | Full MQTT-SN 1.2 coverage | M |
| Redeliver messages in a connected client's live pipeline after a crash | Closes the last durability gap (bounded by the inflight window) | M |
| Fix `examples/bench.rs` at QoS 0 (it waits for every message, so it hangs or errors when QoS 0 messages are dropped under overload; `examples/loadtest.rs` is used for the published numbers) | Benchmark tool bug | S |

## Suggested next three

1. **Prometheus `/metrics` + per-IP rate limiting** (S each): the two gaps operators hit first in production; the
   dashboard already has the counters, so the endpoint is mostly formatting.
2. **Connectors for the IIoT edge: Kafka, InfluxDB/TimescaleDB, Modbus and OPC UA ingestion** (M–L): plays to the
   plant-floor use case, and the rule engine and Flows view are ready for more targets.
3. **Raft cluster metadata with shared session takeover** (L): the next durability step after single-node persistence.
