#!/usr/bin/env sh
# Throwaway test PKI: a CA, a server certificate (localhost, 127.0.0.1 and an
# optional extra name) and a client certificate. Not for production.
#   ./gen-certs.sh [dir] [extra-dns-name]
set -eu
dir=${1:-certs}
extra=${2:-indimq.local}
mkdir -p "$dir" && cd "$dir"
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=IndiMQ test CA" \
  -keyout ca.key -out ca.pem 2>/dev/null
mk() { # name cn san
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$2" -keyout "$1.key" -out "$1.csr" 2>/dev/null
  printf "subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\n" "$3" > "$1.ext"
  openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 \
    -extfile "$1.ext" -out "$1.pem" 2>/dev/null
  rm -f "$1.csr" "$1.ext"
}
mk server localhost "DNS:localhost,DNS:$extra,DNS:indimq-cluster,IP:127.0.0.1"
mk client device-001 "DNS:device-001"
echo "certificates in $(pwd): ca.pem server.pem server.key client.pem client.key"
