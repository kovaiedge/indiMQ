# 02 - TLS and mutual TLS

```bash
../gen-certs.sh certs
indimqd -c indimq.toml
```

| Port | What |
|---|---|
| 8883 | MQTT over TLS, server certificate only |
| 8884 | Mutual TLS: the client must present a certificate signed by `certs/ca.pem` |
| 8085 | Secure WebSocket (`wss://localhost:8085/mqtt`) for browsers |

```bash
# Server-authenticated TLS
mosquitto_sub -h localhost -p 8883 --cafile certs/ca.pem -t 'secure/#' -v
mosquitto_pub -h localhost -p 8883 --cafile certs/ca.pem -t secure/a -m ok

# Mutual TLS: works with the client certificate...
mosquitto_pub -h localhost -p 8884 --cafile certs/ca.pem --cert certs/client.pem --key certs/client.key -t secure/b -m ok
# ...and is refused without it.
mosquitto_pub -h localhost -p 8884 --cafile certs/ca.pem -t secure/b -m nope
```

Listener names are visible to ACL rules, so you can allow sensitive topics
only on the `mtls` listener (see `listener = "mtls"` in 03-auth-acl).
TLS uses rustls with the ring backend: no OpenSSL, easy cross-compiling.
