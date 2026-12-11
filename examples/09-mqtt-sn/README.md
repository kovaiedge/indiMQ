# 09 - MQTT-SN gateway

The gateway bridges each MQTT-SN client into the broker, so ACLs, rules,
retained messages and clustering all apply.

```bash
indimqd -c indimq.toml
mosquitto_sub -t 'plant/#' -v &
python3 sn_client.py            # CONNECT, REGISTER, PUBLISH QoS 1, SUBSCRIBE
mosquitto_pub -t cmd/field/valve -m open     # delivered to the MQTT-SN client
python3 sn_client.py --qos-1    # QoS -1: no connection needed
```

Supported: QoS -1/0/1/2, REGISTER in both directions, predefined and
2-character short topic ids, wills, sleeping clients (DISCONNECT with a
duration buffers messages until the next PINGREQ), SEARCHGW/GWINFO and
ADVERTISE, retransmission. Real devices: Paho MQTT-SN embedded C, RIOT,
Zephyr's MQTT-SN client, or a Zigbee/LoRa gateway speaking MQTT-SN.
