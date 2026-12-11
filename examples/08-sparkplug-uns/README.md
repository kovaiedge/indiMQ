# 08 - Sparkplug B and a Unified Namespace

Point Sparkplug edge nodes (Ignition Edge, Node-RED, Kepware, your own) at
port 1883. The plugin:

* decodes every `spBv1.0/...` payload (typed values, arrays, DataSets,
  Templates) and tracks node and device state from BIRTH/DEATH,
* validates `seq` and `bdSeq` and requests a rebirth after a gap,
* publishes each metric, aliases resolved, as plain JSON under
  `uns/<group>/<edge>/<device>/<metric>` (retained),
* mirrors whole messages as JSON under `spJSON/...`.

```bash
indimqd -c indimq.toml
mosquitto_sub -t 'uns/#' -v                 # readable values for dashboards and historians
mosquitto_sub -t '$sparkplug/state/#' -v    # which nodes are online
mosquitto_sub -t '$sparkplug/events' -v     # seq gaps and rebirth requests
```

Node and device state is also on the dashboard's Sparkplug page and via the
MCP `sparkplug_state` tool.
