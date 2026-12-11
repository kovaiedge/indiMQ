# 01 - Quick start

```bash
indimqd -c indimq.toml
```

In two more terminals:

```bash
mosquitto_sub -h 127.0.0.1 -t 'demo/#' -v
mosquitto_pub -h 127.0.0.1 -t demo/hello -m 'hi from IndiMQ'
```

Broker statistics are published under `$SYS/broker/#`:

```bash
mosquitto_sub -h 127.0.0.1 -t '$SYS/broker/#' -v
```

Without `-c`, `indimqd` starts with the same defaults (127.0.0.1:1883).
