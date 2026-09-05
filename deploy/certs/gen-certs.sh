#!/usr/bin/env bash
# Generates a throwaway demo PKI for the gateway:
#   - a local Certificate Authority (ca.crt / ca.key)
#   - a gateway server certificate with SANs for localhost + compose DNS
#   - a demo client certificate for mTLS testing
#
# The output files land in deploy/certs/ (gitignored). These certificates
# are for LOCAL DEMONSTRATION ONLY — for any real deployment, use certs
# from a CA your clients actually trust.
set -euo pipefail

# Git Bash on Windows rewrites "/CN=..." subjects into Windows paths;
# disable that so openssl receives the intended arguments.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

cd "$(dirname "$0")"

DAYS=825
BITS=2048

echo "==> local CA"
openssl genrsa -out ca.key ${BITS} 2>/dev/null
openssl req -x509 -new -nodes -key ca.key -sha256 -days ${DAYS} \
    -subj "/CN=edge-gateway-demo-ca/O=Edge Gateway Demo" \
    -out ca.crt

echo "==> gateway server certificate"
openssl genrsa -out gateway.key ${BITS} 2>/dev/null
openssl req -new -key gateway.key \
    -subj "/CN=gateway/O=Edge Gateway Demo" \
    -out gateway.csr
cat > gateway-san.cnf <<EOF
subjectAltName = DNS:localhost, DNS:gateway, IP:127.0.0.1
extendedKeyUsage = serverAuth
EOF
openssl x509 -req -in gateway.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -days ${DAYS} -sha256 -extfile gateway-san.cnf -out gateway.crt 2>/dev/null

echo "==> demo client certificate"
openssl genrsa -out client.key ${BITS} 2>/dev/null
openssl req -new -key client.key \
    -subj "/CN=demo-client/O=Edge Gateway Demo" \
    -out client.csr
cat > client-san.cnf <<EOF
extendedKeyUsage = clientAuth
EOF
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -days ${DAYS} -sha256 -extfile client-san.cnf -out client.crt 2>/dev/null

rm -f gateway.csr client.csr gateway-san.cnf client-san.cnf

# The gateway container runs unprivileged and must read its key; demo
# only — keep strict permissions in real deployments.
chmod 644 gateway.key client.key ca.key

echo "==> done. Files in deploy/certs/:"
ls -1 *.crt *.key
echo
echo "Client cert fingerprint (bind a tenant to it via tenants.cert_fingerprint):"
openssl x509 -in client.crt -noout -fingerprint -sha256 | sed 's/sha256 Fingerprint=//;s/://g' | tr 'A-F' 'a-f'
