# Post-quantum TLS

IndiMQ can agree TLS session keys with **ML-KEM-768** (FIPS 203), the post-quantum key exchange that browsers,
OpenSSL 3.5 and Go 1.24 already use by default. It protects against "harvest now, decrypt later": someone who
records encrypted MQTT traffic today and decrypts it once a large quantum computer exists.

## Turn it on

```toml
[tls]
key_exchange = "hybrid"   # "classic" (default), "hybrid" or "pq_only"
```

| Mode | Key exchange offered | Who can connect |
| --- | --- | --- |
| `classic` | X25519, P-256, P-384 | every TLS client |
| `hybrid` | **X25519MLKEM768** first, then X25519, P-256, P-384 | every TLS client; those with ML-KEM get it |
| `pq_only` | X25519MLKEM768, SecP256r1MLKEM768, ML-KEM-768; TLS 1.3 only | only clients with ML-KEM |

The setting applies to TLS and secure WebSocket listeners, QUIC listeners, cluster links, the dashboard and the
MCP server. Outgoing webhooks use `hybrid` at most, so a cloud API without ML-KEM keeps working even in
`pq_only`. The dashboard shows the mode on the Listeners page and in the overview's health list.

**Recommendation:** use `hybrid` for new deployments. It costs about 1 KB more in each handshake and nothing per
message, and no client is locked out. Use `pq_only` only when you control every client.

## Clients that use ML-KEM

- Anything linked to **OpenSSL 3.5 or newer** (for example `mosquitto_pub`/`mosquitto_sub`, Paho C, Python
  `ssl`), which offers X25519MLKEM768 by default.
- **Go 1.24 or newer** (`crypto/tls`, so Paho Go and most Go MQTT clients), on by default.
- **Rust** clients on rustls 0.23 with its default aws-lc-rs backend.

Older clients connect with X25519 under `hybrid`, and are refused under `pq_only`.

## Check it

With OpenSSL 3.5 or newer, offer only the hybrid group:

```bash
openssl s_client -connect broker.example.com:8883 -groups X25519MLKEM768 </dev/null 2>/dev/null | grep -i "group"
# Negotiated TLS1.3 group: X25519MLKEM768
```

## What it does not cover

Certificates still carry RSA or ECDSA signatures. A quantum computer could forge those only during a live
connection, not decrypt old traffic, and ML-DSA certificates are not yet supported by MQTT client libraries.
Keep certificate lifetimes short and rotate them.

## Build

The post-quantum modes use the aws-lc-rs crypto backend (Cargo feature `pq`, on by default in `indimqd`), which
needs a C compiler at build time; cross builds for aarch64 work with the usual cross toolchain. Build with
`--no-default-features --features mimalloc,quic` for a `ring`-only binary; it then rejects `hybrid` and
`pq_only` at start with a clear message.
