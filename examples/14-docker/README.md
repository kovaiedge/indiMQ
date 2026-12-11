# 14 - Docker

```bash
docker compose up -d
docker compose logs -f indimq
```

or without Compose:

```bash
docker run -d --name indimq -p 1883:1883 -p 8083:8083 \
  -v $PWD/indimq.toml:/etc/indimq/indimq.toml:ro \
  -v indimq-data:/var/lib/indimq \
  --ulimit nofile=1048576:1048576 \
  ghcr.io/kovaiedge/indimq:latest
```

The image is distroless (no shell), runs as a non-root user and is
multi-arch (amd64, arm64). Raise `nofile` for more than a few thousand
clients. Validate a config before mounting it:
`docker run --rm -v $PWD/indimq.toml:/c.toml ghcr.io/kovaiedge/indimq -c /c.toml --check`.
