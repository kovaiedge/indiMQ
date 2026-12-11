# 03 - Authentication and ACLs

```bash
mkdir -p data && indimqd -c indimq.toml
```

```bash
# A device may publish its own telemetry...
mosquitto_pub -u device -P device-change-me -i pump-7 -t telemetry/pump-7/flow -m 12.4
# ...but not someone else's (the publish is dropped; MQTT 5 clients get 0x87).
mosquitto_pub -u device -P device-change-me -i pump-7 -t telemetry/pump-8/flow -m 0 -V mqttv5 -q 1

# Operators read all telemetry.
mosquitto_sub -u operator -P operator-change-me -t 'telemetry/#' -v
```

## Change rules at runtime: the `$admin` API

Superusers publish JSON requests to `$admin/acl/...` and get replies on the
response topic (MQTT 5) or `$admin/reply/<client id>`:

```bash
mosquitto_sub -u admin -P admin-change-me -i ops -t '$admin/reply/ops' -v &
mosquitto_pub -u admin -P admin-change-me -i ops -t '$admin/acl/add' \
  -m '{"id":"maint","permission":"allow","action":"subscribe","topic":"maintenance/#","username":"operator"}'
mosquitto_pub -u admin -P admin-change-me -i ops -t '$admin/acl/list' -m '{}'
```

Changes are saved to `data/acl.toml` and existing subscriptions are
re-checked: removing access drops live subscriptions at once.

## Passwords

`indimqd --password-hash '<password>'` prints a PBKDF2 (SCRAM-SHA-256)
credential to use as `password_hash` instead of a plain `password`.
