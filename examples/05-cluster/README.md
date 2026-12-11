# 05 - Three-node cluster

Full mesh: every node links to every other over mutual TLS. Each node tells
its peers which topic filters it has subscribers for, and a message crosses
a link only if the other side needs it. Retained messages are copied to all
nodes. Each link has a store-and-forward queue for short outages.

```bash
../gen-certs.sh certs
docker compose up -d
```

```bash
mosquitto_sub -p 1885 -t 'factory/#' -v &     # on node-c
mosquitto_pub -p 1883 -t factory/line1 -m hi   # on node-a
```

Stop a node (`docker compose stop node-b`) and keep publishing: the other
nodes queue messages for it and deliver them when it is back.

Link status: `$SYS/broker/cluster/#`, the dashboard Cluster page, or the
MCP `cluster_status` tool. Without containers, run the three configs on
three hosts and replace `node-a`/`node-b`/`node-c` with their addresses.

Sessions are per node: a client that reconnects to another node starts a
new session there (shared session takeover is on the roadmap).
