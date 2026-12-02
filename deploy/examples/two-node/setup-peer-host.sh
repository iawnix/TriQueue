#!/usr/bin/env bash
# Two-node example, peer host: mounts the server host's software and data over NFS
# and runs a compute client as a user-level service.
#
# Usage (as the same account name as on the server host, with sudo rights):
#   SERVER_IP=192.0.2.10 PEER_IP=192.0.2.11 \
#   TRI_TLS_SERVER_FINGERPRINT=<printed by setup-server-host.sh> \
#   TRI_NODE_TOKEN=<this node's token (second column) from the server's node-tokens file> \
#   bash setup-peer-host.sh
#
# Optional variables (defaults in brackets):
#   PORT [7400]  PEER_NAME [node2]  SOFT_DIR [$HOME/soft]  DATA_DIR [/DATA]
#   SCRATCH [$HOME/scratch]  NODE_CPUS [nproc]  NODE_MEMORY [1G]  NODE_GPUS [0]
set -euo pipefail

: "${SERVER_IP:?set SERVER_IP to the server host's address}"
: "${PEER_IP:?set PEER_IP to this host's address}"
: "${TRI_TLS_SERVER_FINGERPRINT:?set TRI_TLS_SERVER_FINGERPRINT (printed by setup-server-host.sh)}"
: "${TRI_NODE_TOKEN:?set TRI_NODE_TOKEN to this node's token from the server's node-tokens file}"
PORT=${PORT:-7400}
PEER_NAME=${PEER_NAME:-node2}
SOFT_DIR=${SOFT_DIR:-$HOME/soft}
DATA_DIR=${DATA_DIR:-/DATA}
SCRATCH=${SCRATCH:-$HOME/scratch}
NODE_CPUS=${NODE_CPUS:-$(nproc)}
NODE_MEMORY=${NODE_MEMORY:-1G}
NODE_GPUS=${NODE_GPUS:-0}
account=$(id -un)

for dir in "$SOFT_DIR" "$DATA_DIR" "$SCRATCH"; do
  if ! mountpoint -q "$dir" 2>/dev/null; then
    sudo install -d -o "$account" -g "$(id -gn)" "$dir"
  fi
done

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

for fstab_line in \
  "$SERVER_IP:$SOFT_DIR $SOFT_DIR nfs4 ro,_netdev,x-systemd.automount 0 0" \
  "$SERVER_IP:$DATA_DIR $DATA_DIR nfs4 rw,_netdev,x-systemd.automount 0 0"; do
  if ! sudo grep -Fqx "$fstab_line" /etc/fstab 2>/dev/null; then
    printf '%s\n' "$fstab_line" | sudo tee -a /etc/fstab >/dev/null
  fi
done
sudo systemctl daemon-reload
sudo mount -a
sudo loginctl enable-linger "$account"

umask 077
mkdir -p "$HOME/.config/tri" "$HOME/.config/systemd/user"
cat >"$HOME/.config/tri/client.env" <<EOF
TRI_SERVER_ADDR=$SERVER_IP:$PORT
TRI_TLS_SERVER_FINGERPRINT=$TRI_TLS_SERVER_FINGERPRINT
TRI_NODE_TOKEN=$TRI_NODE_TOKEN
TRI_NODE=$PEER_NAME
TRI_NODE_ADDRESS=$PEER_IP
TRI_NODE_CPUS=$NODE_CPUS
TRI_NODE_MEMORY=$NODE_MEMORY
TRI_NODE_GPUS=$NODE_GPUS
TRI_NODE_SCRATCH=$SCRATCH
EOF
install -m 644 "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../.." && pwd)/deploy/user/tri-client.service" \
  "$HOME/.config/systemd/user/tri-client.service"
systemctl --user daemon-reload
systemctl --user enable --now tri-client.service
systemctl --user restart tri-client.service

echo "$PEER_NAME is ready. Check with 'tri node' on the server host."
