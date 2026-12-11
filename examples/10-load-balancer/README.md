# 10 - Behind a load balancer (PROXY protocol)

```bash
docker compose up -d
mosquitto_pub -h 127.0.0.1 -t lb/test -m hello
```

HAProxy spreads connections over two brokers and prepends a PROXY v2 header,
so each broker logs, ACL-checks and bans the real client address. AWS NLB
(proxy protocol v2 target attribute), nginx `stream` with `proxy_protocol on`
and Traefik TCP routers work the same way.

`proxy_protocol = true` trusts whatever address the header claims: make sure
only the load balancer can reach that port. To share subscriptions across
the two brokers, cluster them (05-cluster).
