# Benchmarks

Measured on 10 December 2026 with IndiMQ 0.1.0. The raw output of every run is in
[`bench/results-2026-12-10.jsonl`](../bench/results-2026-12-10.jsonl), and
[`bench/run.sh`](../bench/run.sh) repeats the runs.

## Environment

| | |
| --- | --- |
| Machine | Cloud virtual machine (KVM), 2 vCPU Intel Xeon @ 2.10 GHz, 7.8 GiB RAM |
| OS | Ubuntu 24.04.5 LTS, Linux 6.18 |
| Build | `indimqd` 0.1.0, release profile (fat LTO, 1 codegen unit), rustc 1.97.0 |
| Broker config | [`bench/indimq-bench.toml`](../bench/indimq-bench.toml): one plain TCP listener, persistence **on**, every other setting at its default (no TLS, no authentication, dashboard off) |
| Load generator | `crates/indimqd/examples/loadtest.rs`, on the **same VM**, over loopback (127.0.0.1) |
| Runs | 10 seconds each, 64-byte payloads and MQTT 3.1.1 unless noted, all publishers on one topic tree |

The broker and the load generator share the two vCPUs, so the broker never had a
whole machine to itself (it used 0.6–1.25 cores). On dedicated hardware with more
cores, expect higher numbers; run `bench/run.sh` on your own machine before sizing.

## Results

**Peak throughput, QoS 0** (publishers send as fast as they can):

| Scenario | Delivered per second | Not delivered | Broker CPU |
| --- | --- | --- | --- |
| 4 publishers → 1 subscriber | 1.82 M | 1.7 % | 1.24 cores |
| 4 publishers → 4 subscribers (fan-out) | 3.47 M | 2.2 % | 1.01 cores |
| Same, MQTT 5 | 3.14 M | 0.6 % | 0.95 cores |

At this load the subscribers cannot keep up, so a small share of QoS 0 messages is
dropped (queue full) as designed.

**Sustained throughput, QoS 1** (fixed publish rate, every message acknowledged,
nothing lost, no backlog):

| Scenario | Published per second | Delivered per second | Latency p50 / p99 |
| --- | --- | --- | --- |
| 4 publishers → 1 subscriber | 400 k | 400 k | 1.7 ms / 30 ms |
| 4 publishers → 4 subscribers | 250 k | 1.00 M | 0.9 ms / 15 ms |
| 2 → 2, 1 KB payloads | 100 k | 200 k (≈ 205 MB/s) | 0.8 ms / 7 ms |

Light load, QoS 1, 4 → 4 at 20 k published per second: latency p50 0.24 ms, p99 6.2 ms,
broker CPU 0.16 cores.

**Memory and connections:**

- 37 MB resident at start (persistence on, no clients).
- 10,000 idle connections: 8.6 KB each; 2,000 connections per second accepted,
  connect latency p50 0.3 ms.
- Binary: 10.1 MB when measured, with every feature, the dashboard and the API docs. Post-quantum TLS (the `pq`
  feature, added afterwards) brings it to 12.8 MB; the throughput runs used plain TCP and are unaffected.

**Durability:** with persistence on, sessions, offline queues and retained messages are
written with group commit; a broker killed with SIGKILL and restarted comes back with
the persistent session, its queued messages in order and its retained messages.
