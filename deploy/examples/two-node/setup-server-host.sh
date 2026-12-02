#!/usr/bin/env bash
# Two-node example, server host: shares software and data over NFS, runs tri-server
# and a compute client as user-level services, enables TLS, and issues per-node tokens.
#
# Usage (as the account that will own the services, with sudo rights):
#   SERVER_IP=192.0.2.10 PEER_IP=192.0.2.11 bash setup-server-host.sh
#
# Optional variables (defaults in brackets):
#   PORT [7400]  NODE_NAME [node1]  PEER_NAME [node2]
#   SOFT_DIR [$HOME/soft]  DATA_DIR [/DATA]  SCRATCH [$HOME/scratch]
#   NODE_CPUS [nproc]  NODE_MEMORY [1G]  NODE_GPUS [0]  NODE_GPU_DEVICES []
set -euo pipefail

: "${SERVER_IP:?set SERVER_IP to this host's private address}"
: "${PEER_IP:?set PEER_IP to the peer compute host's address}"
PORT=${PORT:-7400}
NODE_NAME=${NODE_NAME:-node1}
PEER_NAME=${PEER_NAME:-node2}
SOFT_DIR=${SOFT_DIR:-$HOME/soft}
DATA_DIR=${DATA_DIR:-/DATA}
SCRATCH=${SCRATCH:-$HOME/scratch}
NODE_CPUS=${NODE_CPUS:-$(nproc)}
NODE_MEMORY=${NODE_MEMORY:-1G}
NODE_GPUS=${NODE_GPUS:-0}
NODE_GPU_DEVICES=${NODE_GPU_DEVICES:-}
account=$(id -un)
config_dir="$HOME/.config/tri"
repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../.." && pwd)

sudo install -d -o "$account" -g "$(id -gn)" "$SOFT_DIR" "$DATA_DIR/tri"

# Both hosts reach the shared data through the same path: ~/DATA -> $DATA_DIR.
if [[ -L "$HOME/DATA" ]]; then
  [[ "$(readlink "$HOME/DATA")" == "$DATA_DIR" ]] || {
    echo "$HOME/DATA must point to $DATA_DIR" >&2
    exit 1
  }
elif [[ -e "$HOME/DATA" ]]; then
  echo "$HOME/DATA already exists; move it aside before creating the shared-data link" >&2
  exit 1
else
  ln -s "$DATA_DIR" "$HOME/DATA"
fi

sudo systemctl enable --now nfs-server.service
for export_line in \
  "$SOFT_DIR $PEER_IP(ro,sync,root_squash)" \
  "$DATA_DIR $PEER_IP(rw,sync,root_squash)"; do
  if ! sudo grep -Fqx "$export_line" /etc/exports 2>/dev/null; then
    printf '%s\n' "$export_line" | sudo tee -a /etc/exports >/dev/null
  fi
done
sudo exportfs -ra

if command -v firewall-cmd >/dev/null && sudo firewall-cmd --state >/dev/null 2>&1; then
  for port in 2049 "$PORT"; do
    sudo firewall-cmd --permanent \
      --add-rich-rule="rule family=\"ipv4\" source address=\"$PEER_IP\" port port=\"$port\" protocol=\"tcp\" accept"
  done
  sudo firewall-cmd --reload
fi
sudo loginctl enable-linger "$account"

umask 077
mkdir -p "$config_dir"

# TLS for the node port (generated once; delete $config_dir/tls to rotate).
if [[ ! -f "$config_dir/tls/server.crt" ]]; then
  bash "$repo_dir/deploy/gen-tls-cert.sh" "$config_dir/tls" "$SERVER_IP" >/dev/null
fi
fingerprint=$(openssl x509 -in "$config_dir/tls/server.crt" -noout -fingerprint -sha256 \
  | sed 's/^.*=//' | tr 'A-F' 'a-f')

# Per-node tokens: each client may only act under its own name.
tokens_file="$config_dir/node-tokens"
touch "$tokens_file"
chmod 600 "$tokens_file"
for name in "$NODE_NAME" "$PEER_NAME"; do
  if ! awk -v n="$name" '$1 == n { found = 1; exit } END { exit !found }' "$tokens_file"; then
    printf '%s %s\n' "$name" "$(openssl rand -hex 32)" >>"$tokens_file"
  fi
done
node_token=$(awk -v n="$NODE_NAME" '$1 == n { print $2; exit }' "$tokens_file")

cat >"$config_dir/server.env" <<EOF
TRI_DATA_DIR=$HOME/DATA/tri
TRI_SERVER_ADDR=$SERVER_IP:$PORT
TRI_NODE_TOKENS_FILE=$tokens_file
TRI_TLS_CERT=$config_dir/tls/server.crt
TRI_TLS_KEY=$config_dir/tls/server.key
EOF
mkdir -p "$HOME/.local/state/tri"

cat >"$config_dir/client-$NODE_NAME.env" <<EOF
TRI_SERVER_ADDR=$SERVER_IP:$PORT
TRI_TLS_SERVER_FINGERPRINT=$fingerprint
TRI_NODE_TOKEN=$node_token
TRI_NODE=$NODE_NAME
TRI_NODE_ADDRESS=$SERVER_IP
TRI_NODE_CPUS=$NODE_CPUS
TRI_NODE_MEMORY=$NODE_MEMORY
TRI_NODE_GPUS=$NODE_GPUS
TRI_NODE_SCRATCH=$SCRATCH
EOF
if [[ -n "$NODE_GPU_DEVICES" ]]; then
  printf 'TRI_NODE_GPU_DEVICES=%s\n' "$NODE_GPU_DEVICES" >>"$config_dir/client-$NODE_NAME.env"
fi

mkdir -p "$HOME/.config/systemd/user" "$SCRATCH"
install -m 644 "$repo_dir/deploy/user/tri-server.service" "$HOME/.config/systemd/user/tri-server.service"
cat >"$HOME/.config/systemd/user/tri-client-$NODE_NAME.service" <<EOF
[Unit]
Description=TriQueue compute client ($NODE_NAME)
After=network-online.target tri-server.service
Wants=network-online.target
Requires=tri-server.service

[Service]
Type=simple
EnvironmentFile=%h/.config/tri/client-$NODE_NAME.env
ExecStart=%h/.cargo/bin/tri-client
Restart=on-failure
RestartSec=2

[Install]
WantedBy=default.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now tri-server.service "tri-client-$NODE_NAME.service"
systemctl --user restart tri-server.service "tri-client-$NODE_NAME.service"

cat <<EOF
$NODE_NAME is ready. Check with: tri node

On $PEER_NAME ($PEER_IP), run setup-peer-host.sh with:
  SERVER_IP=$SERVER_IP PEER_IP=$PEER_IP PEER_NAME=$PEER_NAME \\
  TRI_TLS_SERVER_FINGERPRINT=$fingerprint \\
  TRI_NODE_TOKEN=<the token (second column) for $PEER_NAME in $tokens_file> \\
  bash setup-peer-host.sh
Copy the token over a secure channel (e.g. ssh); it is not printed here.
EOF
