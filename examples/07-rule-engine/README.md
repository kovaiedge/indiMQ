# 07 - Rule engine

```bash
mkdir -p data && indimqd -c indimq.toml
mosquitto_sub -t 'alerts/#' -v &
mosquitto_pub -t plant/line2/temperature -m '{"temp": 91.5}'   # -> alerts/line2/overheat
mosquitto_pub -t plant/line2/temperature -m '{"temp": 40}'     # no alert
tail -f data/audit.jsonl                                        # connect/disconnect events
```

* `overheat` reads JSON fields (`payload.temp`), filters with `WHERE`, builds
  a topic from the data (`${line}`), republishes and posts to a webhook.
* The webhook connector speaks `https://`, keeps the connection open, and
  can use a private CA and a client certificate.
* `connections` turns broker events into an audit log.

Sparkplug payloads are decoded automatically, and MQTT 5 user properties
are available as `user_properties.<name>` (see 08-sparkplug-uns).
