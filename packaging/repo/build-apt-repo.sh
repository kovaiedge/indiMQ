#!/usr/bin/env bash
# Build/refresh a signed APT repository with reprepro.
#   build-apt-repo.sh <repo-dir> <pkg.deb>...
# Env: GPG_KEY_ID (required), GPG_PASSPHRASE (optional), APT_CODENAME (default: stable)
# Result layout (serve <repo-dir> over HTTPS):
#   dists/stable/{InRelease,Release,Release.gpg}  pool/main/i/indimq/*.deb  indimq.gpg
set -euo pipefail
repo=$1; shift
: "${GPG_KEY_ID:?set GPG_KEY_ID to the signing key fingerprint}"
codename=${APT_CODENAME:-stable}
mkdir -p "$repo/conf"
cat > "$repo/conf/distributions" <<CONF
Origin: IndiMQ
Label: IndiMQ
Codename: $codename
Suite: $codename
Architectures: amd64 arm64
Components: main
Description: IndiMQ MQTT broker packages
SignWith: $GPG_KEY_ID
CONF
echo "ask-passphrase" > "$repo/conf/options"
if [ -n "${GPG_PASSPHRASE:-}" ]; then
  # Non-interactive signing in CI.
  mkdir -p ~/.gnupg && chmod 700 ~/.gnupg
  echo "allow-preset-passphrase" >> ~/.gnupg/gpg-agent.conf
  echo "pinentry-mode loopback" >> ~/.gnupg/gpg.conf
  echo "passphrase $GPG_PASSPHRASE" >> ~/.gnupg/gpg.conf
  gpgconf --kill gpg-agent || true
fi
for deb in "$@"; do
  reprepro -b "$repo" --keepunreferencedfiles includedeb "$codename" "$deb"
done
reprepro -b "$repo" export "$codename"
# Public key for clients: /etc/apt/keyrings/indimq.gpg
gpg --export "$GPG_KEY_ID" > "$repo/indimq.gpg"
gpg --armor --export "$GPG_KEY_ID" > "$repo/indimq.asc"
rm -rf "$repo/db" "$repo/conf/options"  # db is rebuilt from pool on next run
echo "APT repo ready in $repo"
