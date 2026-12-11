# Footprint: how small IndiMQ gets

Every number below was measured on x86_64 Linux with rustc 1.97. Binaries are stripped and use the
`min-size` profile:

- release settings plus `opt-level = "z"`;
- fat LTO;
- `panic = "abort"`.

Build any of them with `--profile min-size`.

| Build | What is in it | Binary |
| --- | --- | --- |
| `indimqd`, default features, `--release` (`opt-level = 3`) | Everything, including QUIC and post-quantum TLS | 12.8 MB |
| `indimqd`, default features, `min-size` | Same, optimised for size | 8.0 MB |
| `indimqd`, `min-size`, everything except QUIC, post-quantum TLS and mimalloc | TLS, WebSocket, persistence, cluster, dashboard, rules, MCP, MQTT-SN, Sparkplug | 6.2 MB |
| Broker library, `tiny_broker` example, `min-size`, no features | MQTT 3.1.1/5 over plain TCP: sessions, QoS 0/1/2, retained messages, shared subscriptions, will, topic aliases | **0.83 MB** |
| Same, with `persist` (redb) | Plus retained messages and sessions on disk | 1.4 MB |

```sh
cargo build -p indimq --example tiny_broker --no-default-features --profile min-size
```

### indimqd by feature set

`indimqd` keeps users, ACLs, the `$admin` MQTT API, clustering, config files and environment overrides in
every build. Everything else is a cargo feature. Sizes with `--no-default-features --profile min-size`,
stripped:

| `--features` | Binary |
| --- | --- |
| *(none)*: plain TCP MQTT, auth and ACL, cluster | 2.3 MB |
| `tls` | 3.3 MB |
| `tls,persist` | 3.9 MB |
| `tls,ws,persist,api` (REST API, no console) | 4.6 MB |
| `tls,ws,persist,rules,sparkplug` (edge gateway with rules) | 4.6 MB |
| `tls,ws,persist,api,rules,sparkplug,mqttsn,mcp` | 5.4 MB |
| `tls,ws,persist,dashboard,rules,sparkplug,mqttsn,mcp` | 6.2 MB |

```sh
cargo build -p indimqd --no-default-features --features tls,persist,api --profile min-size
```

Memory of the `tiny_broker` build (resident set size, on one thread):

| State | RSS |
| --- | --- |
| Idle | 2.7 MB |
| 1 000 connected clients, one subscription each | 9.8 MB, about 7 KB per client |

These numbers fit a small Linux gateway or a Raspberry Pi-class board easily. For comparison, the full
`indimqd` starts at 37 MB with the dashboard, rule engine and metrics history running.

## Microcontrollers and Zephyr RTOS

**The broker does not run on Zephyr or other microcontroller RTOSes.** Several things in its core need a
full operating system:

- the Tokio runtime, which needs `std` and the OS's socket readiness API (epoll or kqueue);
- OS threads;
- a filesystem for persistence.

Rust on Zephyr, through the official `zephyr-lang-rust` module, is `no_std` with `alloc`. It supports a
limited set of boards and runs async code on Zephyr threads or an Embassy executor. Porting the broker
would mean a different broker core, not a configuration change.

What already works on microcontrollers:

- **`indimq-codec` is `no_std` + `alloc`.** It is the same MQTT 3.1.1/5 packet codec the broker uses, so a
  Zephyr, Embassy or bare-metal device can encode and decode MQTT with it. Build it with
  `default-features = false`.
- **[indimq-c](https://github.com/kovaiedge/indimq-c) runs on microcontrollers.** It is a C11 MQTT 5 client
  with a platform layer for Zephyr, FreeRTOS or bare metal. The core is 22 KB of code and needs about 9 KB
  of RAM with small buffers. It includes Sparkplug B and MQTT-SN.
- **Microcontrollers can be MQTT-SN clients.** IndiMQ's gateway speaks MQTT-SN over UDP. Sleeping
  devices, predefined topic ids and QoS -1 keep the device code tiny, and Zephyr ships its own MQTT-SN
  library.
- **The Linux options fit small hardware.** A 0.8 MB `tiny_broker` using 3 MB of RAM fits on an
  embedded Linux module such as an i.MX, an STM32MP1 or a Raspberry Pi Zero.

A broker that does run on a microcontroller would be a separate `no_std` crate with fixed limits: a
handful of clients, QoS 0/1, retained messages in RAM, running on Embassy or `zephyr-lang-rust`. That is on
the [roadmap](../ROADMAP.md). Its size is an estimate until it is built: roughly 60 to 150 KB of flash and
32 to 64 KB of RAM on a Cortex-M4, depending on client and buffer limits.
