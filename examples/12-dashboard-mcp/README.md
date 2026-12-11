# 12 - Dashboard and MCP

```bash
../gen-certs.sh certs
indimqd -c indimq.toml
```

## Dashboard

Open `https://localhost:18083/` (trust `certs/ca.pem` or accept the warning)
and log in as `admin`. Pages: overview with interactive charts (1 hour to
30 days: drag to zoom, hover for values), clients with EMQX-style metrics and
a live detail panel, subscriptions, retained messages, a message tester
(live subscribe and publish), bans, authentication (MQTT users), ACL rules,
listeners and cluster (both editable while the broker runs; saved to
`data/runtime.json`) and Sparkplug.

* Store `password_hash` (from `indimqd --password-hash`) instead of `password`.
* `viewer` users cannot change anything.
* The UI loads nothing from the internet, so it works on isolated networks.
* API docs (Swagger UI): `https://localhost:18083/api/docs`.
* REST API for scripts: `curl --cacert certs/ca.pem -H 'Authorization: Bearer <token>' https://localhost:18083/api/overview`

Append `#demo` to the URL to see the UI with sample data.

## MCP for AI agents

```bash
claude mcp add --transport http indimq https://localhost:8765/mcp \
  --header "Authorization: Bearer replace-with-a-long-random-mcp-token"
```

Stdio-only clients: `indimqd mcp-stdio --url https://localhost:8765/mcp` with
`INDIMQ_MCP_TOKEN` set and, for a private CA, `INDIMQ_MCP_CA=certs/ca.pem`.
The agent can read stats, clients, retained messages and live samples, and
publish only under `cmd/test/#`.
