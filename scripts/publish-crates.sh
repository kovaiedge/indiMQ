#!/usr/bin/env bash
# Publish every crate to crates.io, in dependency order. Safe to run again:
# versions that are already there are skipped. crates.io limits how fast new
# crates can be created, so a refused upload is tried again after a wait.
# Env: CARGO_REGISTRY_TOKEN (required), RETRY_SECS (default 610), MAX_TRIES (default 12)
set -euo pipefail
crates="indimq-codec indimq-client indimq indimq-cli indimq-auth indimq-http indimq-connectors
  indimq-sparkplug indimq-rules indimq-config indimq-dashboard indimq-mcp indimq-mqttsn indimqd"
log=$(mktemp)
for c in $crates; do
  try=1
  until cargo publish -p "$c" --locked 2>&1 | tee "$log"; do
    if grep -qE 'already (exists|uploaded)' "$log"; then
      echo "$c: already published"
      break
    fi
    if ! grep -qE '429|Too Many Requests' "$log" || [ "$try" -ge "${MAX_TRIES:-12}" ]; then
      echo "$c: publishing failed" >&2
      exit 1
    fi
    echo "$c: crates.io asked us to slow down, waiting ${RETRY_SECS:-610} s"
    sleep "${RETRY_SECS:-610}"
    try=$((try + 1))
  done
done
