# 13 - Edge gateway

A configuration for small Linux boards. Static musl binaries and aarch64
`.deb` packages come from the release pipeline; for Yocto, add the binary to
your image (a `meta-indimq` layer is on the roadmap).

```bash
sudo mkdir -p /run/indimq && indimqd -c indimq.toml
```

* `workers = 1` runs the broker on one thread; idle connections cost a few
  kilobytes each.
* Local applications use the Unix socket (no TCP stack, file permissions
  for access control): `mosquitto_sub --unix /run/indimq/mqtt.sock -t 'field/#'`.
* `flush_interval_ms = 200` batches disk writes to spare SD cards.
* Field data goes upstream through a store-and-forward bridge, so a lost
  uplink does not lose data (up to `buffer` messages).
