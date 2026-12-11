# 16 - Protocol features

```bash
indimqd -c indimq.toml
```

**Delayed publish**: published 10 s later to `alarms/test`:

```bash
mosquitto_sub -t 'alarms/#' -v &
mosquitto_pub -t '$delayed/10/alarms/test' -m 'ten seconds later'
```

**Topic rewrite**:

```bash
mosquitto_sub -t 'plant/#' -v &
mosquitto_pub -t legacy/line3/temp -m 22.1        # arrives as plant/line3/temperature
mosquitto_sub -i dev-9 -t my/cmd -v &              # really subscribes devices/dev-9/cmd
mosquitto_pub -t devices/dev-9/cmd -m reboot
```

**Auto-subscribe**: any client, without subscribing, receives `broadcast/#`.

**Response Information** (MQTT 5): a client that sets Request Response
Information = 1 gets `responses/<its client id>` in CONNACK, a ready-made
response topic for request/response.

**Redirect** (MQTT 5): with `[redirect]` set, new MQTT 5 clients get CONNACK
0x9C/0x9D with a Server Reference. From Rust, `BrokerHandle::set_redirect`
can also move connected clients, e.g. to drain a node before an upgrade.
