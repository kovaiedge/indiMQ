# syntax=docker/dockerfile:1.7
# Multi-arch image (linux/amd64, linux/arm64) without QEMU: the build stage
# runs on the build host and cross-compiles with cargo-zigbuild.
#
#   docker buildx build --platform linux/amd64,linux/arm64 -t indimq:dev .

ARG RUST_VERSION=1.90

FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
WORKDIR /src
# The rust image has python3 but not pip.
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip && rm -rf /var/lib/apt/lists/* \
 && pip3 install --break-system-packages --no-cache-dir ziglang==0.13.0 \
 && cargo install --locked cargo-zigbuild@0.19.8
RUN case "$TARGETARCH" in \
      amd64) echo x86_64-unknown-linux-gnu  > /target ;; \
      arm64) echo aarch64-unknown-linux-gnu > /target ;; \
      *) echo "unsupported TARGETARCH $TARGETARCH" && exit 1 ;; \
    esac && rustup target add "$(cat /target)"
COPY . .
# glibc 2.36 = Debian 12 (the runtime image below).
# Both architectures build at once on the build host: lock the shared
# registry cache and keep a target cache per architecture.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,id=target-$TARGETARCH \
    cargo zigbuild --release --locked -p indimqd -p indimq-cli --target "$(cat /target)".2.36 \
 && cp "target/$(cat /target)/release/indimqd" "target/$(cat /target)/release/indimq" / \
 && mkdir -p /state

FROM gcr.io/distroless/cc-debian12:nonroot
ARG VERSION=dev
LABEL org.opencontainers.image.title="IndiMQ" \
      org.opencontainers.image.description="Lightweight, high-throughput MQTT 3.1.1/5.0 broker" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.source="https://github.com/kovaiedge/IndiMQ" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=build /indimqd /indimq /usr/bin/
COPY packaging/docker/indimq.toml /etc/indimq/indimq.toml
COPY LICENSE-MIT LICENSE-APACHE NOTICE /usr/share/doc/indimq/
# Persistence (retained messages, sessions); distroless "nonroot" is uid 65532.
COPY --from=build --chown=65532:65532 /state /var/lib/indimq
VOLUME ["/var/lib/indimq"]
USER nonroot:nonroot
EXPOSE 1883 8083 8883 8084 7883
ENTRYPOINT ["/usr/bin/indimqd"]
CMD ["-c", "/etc/indimq/indimq.toml"]
