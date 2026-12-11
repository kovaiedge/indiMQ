# 15 - Kubernetes (k3s, k8s)

```bash
kubectl create configmap indimq-config --from-file=indimq.toml
kubectl apply -f indimq.yaml
kubectl port-forward svc/indimq 1883 18083
```

A StatefulSet keeps the broker's identity and its persistence volume across
restarts and rescheduling. For more replicas, give each pod a `[cluster]`
section listing its peers as `indimq-N.indimq-headless:7883` (a Helm chart
and operator are on the roadmap). Expose MQTT with a `LoadBalancer` service,
or put an L4 proxy with PROXY protocol in front (10-load-balancer).
