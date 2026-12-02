#!/usr/bin/env bash
# Generate a self-signed TLS certificate for the tri-server node port and print the
# SHA-256 fingerprint that compute clients pin with TRI_TLS_SERVER_FINGERPRINT.
#
# Usage:
#   bash deploy/gen-tls-cert.sh OUT_DIR [HOSTNAME_OR_IP ...]
#
# Then set on the server:   TRI_TLS_CERT=OUT_DIR/server.crt  TRI_TLS_KEY=OUT_DIR/server.key
# and on every client:      TRI_TLS_SERVER_FINGERPRINT=<printed fingerprint>
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo 'Usage: bash deploy/gen-tls-cert.sh OUT_DIR [HOSTNAME_OR_IP ...]' >&2
  exit 1
fi
out_dir=$1
shift
command -v openssl >/dev/null || { echo 'openssl is required' >&2; exit 1; }

san=''
for raw_name in "$@"; do
  name=${raw_name#[}
  name=${name%]}
  if [[ -z "$name" || "$name" =~ [,[:space:]] ]]; then
    echo "Invalid SAN entry: $raw_name" >&2
    exit 1
  fi
  if [[ "$name" =~ ^[0-9]+(\.[0-9]+){3}$ ]]; then
    san+="IP:$name,"
  elif [[ "$name" == *:* ]]; then
    if [[ "$name" =~ ^[0-9a-fA-F:]+$ ]]; then
      san+="IP:$name,"
    else
      echo "Invalid SAN entry (omit :port): $raw_name" >&2
      exit 1
    fi
  else
    san+="DNS:$name,"
  fi
done
san+="DNS:tri-server"

umask 077
mkdir -p -- "$out_dir"
[[ ! -e "$out_dir/server.key" ]] || {
  echo "$out_dir/server.key already exists; remove it first to rotate the certificate" >&2
  exit 1
}
err_file=$(mktemp)
cleanup() {
  rm -f -- "$err_file"
}
trap cleanup EXIT
if ! openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -days 3650 -subj '/CN=tri-server' -addext "subjectAltName=$san" \
  -keyout "$out_dir/server.key" -out "$out_dir/server.crt" 2>"$err_file"; then
  rm -f -- "$out_dir/server.key" "$out_dir/server.crt"
  cat "$err_file" >&2
  exit 1
fi
chmod 600 "$out_dir/server.key"
chmod 644 "$out_dir/server.crt"
if command -v selinuxenabled >/dev/null && selinuxenabled; then
  restorecon -RF -- "$out_dir" 2>/dev/null || true
fi

fingerprint=$(openssl x509 -in "$out_dir/server.crt" -noout -fingerprint -sha256 \
  | sed 's/^.*=//' | tr 'A-F' 'a-f')
echo "certificate: $out_dir/server.crt"
echo "private key: $out_dir/server.key (keep private; readable only by the tri-server account)"
echo "TRI_TLS_SERVER_FINGERPRINT=$fingerprint"
