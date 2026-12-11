# 06 - Edge to cloud bridge

Devices publish to the local broker; a rule forwards `plant/#` and
`alarms/#` to the cloud broker through the `cloud` MQTT bridge. If the
uplink drops, messages wait in the bridge's buffer (up to `buffer`) and are
sent when it reconnects. Local consumers are not affected by the outage.

Set `address`, credentials and `topic_prefix` for your cloud broker (any
MQTT 3.1.1/5 broker: IndiMQ, EMQX, HiveMQ, AWS IoT with a username/password
front end, ...), then:

```bash
indimqd -c indimq.toml
mosquitto_pub -t plant/line1/temp -m 21.4
# arrives in the cloud as sites/cbe-01/plant/line1/temp
```

To try it locally, run a second broker as the "cloud" on another port
(`indimqd` with 01-quickstart's config edited to port 2883) and set
`address = "127.0.0.1:2883"`.
