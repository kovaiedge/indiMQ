# 04 - Persistence and protection

```bash
indimqd -c indimq.toml
```

## Survive a restart

```bash
# A persistent subscriber (clean session off) goes offline...
mosquitto_sub -i field-dev -c -q 1 -t 'alarms/#' -v    # Ctrl-C after it connects
# ...messages arrive while it is away...
for i in 1 2 3; do mosquitto_pub -q 1 -t alarms/$i -m "alarm $i"; done
mosquitto_pub -r -t cfg/site -m site-42
# ...the broker is killed hard and restarted.
pkill -9 indimqd; indimqd -c indimq.toml &
# The session, its queue and the retained message are back.
mosquitto_sub -i field-dev -c -q 1 -t 'alarms/#' -v
mosquitto_sub -t 'cfg/#' -v -C 1
```

## Protection

* Reconnect the same client id more than 10 times in a minute and it is
  banned for 5 minutes (MQTT 5 clients see CONNACK 0x8A "Banned").
* Five failed logins from one IP ban the address for 15 minutes.
* A subscriber that falls 2000 messages behind, or leaves QoS 1/2 messages
  unacknowledged for 30 s, is disconnected after 10 s; its persistent
  session keeps the queue.

Watch it under `$SYS/broker/protection/#`, in the dashboard (12-dashboard-mcp)
or with the MCP `list_bans` tool.
