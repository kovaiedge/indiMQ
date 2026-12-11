#!/usr/bin/env bash
# Local packaging helper. Builds release binaries and .deb/.rpm packages.
#   packaging/build.sh                 # native target
#   packaging/build.sh aarch64         # cross (needs cargo-zigbuild + zig)
#   packaging/build.sh docker          # multi-arch image (needs docker buildx)
# Output: target/pkg/
set -euo pipefail
cd "$(dirname "$0")/.."
need() { command -v "$1" >/dev/null || { echo "missing: $1 ($2)"; exit 1; }; }
out=target/pkg; mkdir -p "$out"
case "${1:-native}" in
  native)
    need cargo-deb "cargo install cargo-deb"
    need cargo-generate-rpm "cargo install cargo-generate-rpm"
    cargo build --release --locked -p indimqd -p indimq-cli
    cargo deb -p indimqd --no-build --output "$out/"
    cargo generate-rpm -p crates/indimqd --output "$out/" ;;
  x86_64|aarch64)
    need cargo-zigbuild "cargo install cargo-zigbuild && pip install ziglang"
    t="$1-unknown-linux-gnu"
    rustup target add "$t"
    cargo zigbuild --release --locked -p indimqd -p indimq-cli --target "$t.2.31"
    cargo deb -p indimqd --no-build --target "$t" --output "$out/"
    cargo generate-rpm -p crates/indimqd --target "$t" --output "$out/" ;;
  musl)
    need cargo-zigbuild "cargo install cargo-zigbuild && pip install ziglang"
    for a in x86_64 aarch64; do
      rustup target add "$a-unknown-linux-musl"
      cargo zigbuild --release --locked -p indimqd -p indimq-cli --target "$a-unknown-linux-musl"
      cp "target/$a-unknown-linux-musl/release/indimqd" "$out/indimqd-$a-linux-musl"
      cp "target/$a-unknown-linux-musl/release/indimq" "$out/indimq-$a-linux-musl"
    done ;;
  docker)
    docker buildx build --platform linux/amd64,linux/arm64 -t indimq:dev . ;;
  *) echo "usage: $0 [native|x86_64|aarch64|musl|docker]"; exit 2 ;;
esac
ls -l "$out"
