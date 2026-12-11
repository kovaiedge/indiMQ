# indimq-cli

`indimq`: a command-line MQTT 3.1.1/5 client from the [IndiMQ](https://github.com/kovaiedge/IndiMQ) project,
in the spirit of `mosquitto_pub`, `mosquitto_sub` and `mosquitto_rr`, with the same short options where
they exist. It works with any MQTT broker.

```sh
cargo install indimq-cli            # or: it ships in the indimq .deb/.rpm and container image

indimq sub -t 'plant/#' -v                          # print topic and payload
indimq pub -t plant/line1/temp -m 21.5 -q 1 -r      # QoS 1, retained
indimq req -t svc/time -m now                       # MQTT 5 request/response
```

## Connecting

| Option | |
| --- | --- |
| `-h`, `-p` | host and port (1883, or 8883 with `--tls`) |
| `-L URL` | `mqtt://`, `mqtts://`, `ws://`, `wss://`, `quic://` or `unix:///path`; `user:pass@` sets the credentials, and for `mqtt(s)` and `quic` the path is the topic |
| `-u`, `-P` | username and password (or `INDIMQ_USERNAME`, `INDIMQ_PASSWORD`) |
| `-i`, `-I` | client ID, or a prefix for a random one |
| `-V 5` / `-V 311` | MQTT version (default 5) |
| `-k` | keep-alive seconds (default 60) |
| `-c`, `-x` | keep the session (needs `-i`), session expiry seconds |
| `--reconnect` | reconnect with backoff when the connection drops |
| `--tls`, `--cafile`, `--cert`, `--key`, `--tls-server-name`, `--insecure` | TLS; `--insecure` skips the certificate check (testing only) |
| `--will-topic`, `--will-payload`, `--will-qos`, `--will-retain`, `--will-delay` | last will |
| `-d` | print connection events and client logs |

## Publishing (`indimq pub`)

Payload from `-m text`, `-f file`, `-s` (all of stdin), `-l` (one message per stdin line) or `-n` (empty).
`-q`, `-r`, `--repeat N --repeat-delay 0.5`, and MQTT 5 `--content-type`, `-D name=value` (user property,
repeatable), `--message-expiry`, `--response-topic`, `--correlation-data`.

```sh
tail -F /var/log/plant.log | indimq pub -t logs/plant -l --reconnect
indimq pub -t plant/config -f config.json --content-type application/json -r
indimq pub -t plant/old -r -n                       # delete a retained message
```

## Subscribing (`indimq sub`)

`-t` (repeatable), `-q`, `-C count`, `-W seconds`, `-T filter` (skip matching topics), `-R` (skip retained),
`--retained-only`, `--remove-retained`, `-E` (exit once subscribed), `-U filter` (unsubscribe), and the MQTT 5
options `--nl`, `--rap`, `--rh 0|1|2`.

Output: payload only (default), `-v` for `topic payload`, `--json` for one JSON object per line, or
`-F` with `%t` topic, `%p` payload, `%x` payload hex, `%l` length, `%q` QoS, `%r` retain, `%I` ISO 8601 time,
`%U` unix ms, `%C` content type, `%R` response topic, `%P` user properties; `-N` drops the newline.

```sh
indimq sub -t 'plant/+/temp' -F '%I %t %p'
indimq sub -t 'plant/#' --json | jq 'select(.payload.temp > 30)'
indimq sub -t 'old/#' --remove-retained -W 2       # clear retained messages under old/
```

## Request/response (`indimq req`)

Publishes with a response topic and correlation data, waits for the reply (`-W`, default 10 s) and prints it.

## Exit codes

`0` success, `1` error (connection, refused subscription, bad options), `27` `-W` ran out before `-C`
messages or a response arrived (as `mosquitto_sub`).

Copied or symlinked as `indimq_pub`, `indimq_sub` or `indimq_req`, the binary runs that command directly.
