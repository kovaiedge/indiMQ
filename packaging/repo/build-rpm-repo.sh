#!/usr/bin/env bash
# Build/refresh a signed YUM/DNF repository.
#   build-rpm-repo.sh <repo-dir> <pkg.rpm>...
# Env: GPG_KEY_ID (required), GPG_PASSPHRASE (optional), REPO_URL (for the .repo file)
set -euo pipefail
repo=$1; shift
: "${GPG_KEY_ID:?set GPG_KEY_ID to the signing key fingerprint}"
url=${REPO_URL:-https://kovaiedge.io/indiMQ/rpm}
mkdir -p "$repo"
passphrase_args=
if [ -n "${GPG_PASSPHRASE:-}" ]; then
  mkdir -p ~/.gnupg && chmod 700 ~/.gnupg
  (umask 077 && printf '%s\n' "$GPG_PASSPHRASE" > ~/.gnupg/passphrase)
  passphrase_args="--passphrase-file $HOME/.gnupg/passphrase"
fi
# Settings only: the signing command itself differs between rpm 4 and rpm 6.
cat > ~/.rpmmacros <<MACROS
%_signature gpg
%_gpg_name $GPG_KEY_ID
%_gpg_digest_algo sha256
%_gpg_sign_cmd_extra_args --batch --pinentry-mode loopback $passphrase_args
MACROS
for rpm in "$@"; do
  arch=$(rpm -qp --qf '%{ARCH}' "$rpm")
  mkdir -p "$repo/$arch"
  cp "$rpm" "$repo/$arch/"
  rpmsign --addsign "$repo/$arch/$(basename "$rpm")"
done
for d in "$repo"/*/; do
  createrepo_c --update "$d"
  gpg --batch --yes --pinentry-mode loopback ${GPG_PASSPHRASE:+--passphrase "$GPG_PASSPHRASE"} \
      -u "$GPG_KEY_ID" --detach-sign --armor "$d/repodata/repomd.xml"
done
gpg --armor --export "$GPG_KEY_ID" > "$repo/RPM-GPG-KEY-indimq"
cat > "$repo/indimq.repo" <<REPO
[indimq]
name=IndiMQ
baseurl=$url/\$basearch
enabled=1
gpgcheck=1
repo_gpgcheck=1
gpgkey=$url/RPM-GPG-KEY-indimq
REPO
echo "RPM repo ready in $repo"
