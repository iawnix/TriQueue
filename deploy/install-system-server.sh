#!/usr/bin/env bash
# Install tri-server and tri CLI as a dedicated low-privilege system service (`tri:tri`).
#
# Usage:
#   sudo bash deploy/install-system-server.sh SERVER_ENV_FILE
set -euo pipefail

if [[ $EUID -ne 0 || $# -ne 1 ]]; then
  echo 'Usage: sudo bash deploy/install-system-server.sh SERVER_ENV_FILE' >&2
  exit 1
fi

config_source=$(realpath -- "$1")
repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
server_binary="$repo_dir/target/release/tri-server"
cli_binary="$repo_dir/target/release/tri"

[[ -x "$server_binary" && -x "$cli_binary" ]] || {
  echo 'First run: cargo build --release --locked --bins' >&2
  exit 1
}
[[ -f "$config_source" ]] || { echo 'Server environment file not found.' >&2; exit 1; }

# Create dedicated system group and user `tri` if missing.
if ! getent group tri >/dev/null; then
  groupadd --system tri
fi
if ! id -u tri >/dev/null 2>&1; then
  useradd --system --gid tri --home-dir /var/lib/tri --shell /usr/sbin/nologin --no-create-home tri
fi

install -d -m 755 /usr/local/bin
install -m 755 "$server_binary" /usr/local/bin/tri-server
install -m 755 "$cli_binary" /usr/local/bin/tri

install -d -m 755 -o root -g root /etc/tri
config_tmp=$(mktemp /etc/tri/server.env.XXXXXX)
cleanup() {
  if [[ -n "${config_tmp:-}" && -f "$config_tmp" ]]; then
    rm -f -- "$config_tmp"
  fi
}
trap cleanup EXIT

cp -- "$config_source" "$config_tmp"
chown root:root "$config_tmp"
chmod 600 "$config_tmp"
mv -- "$config_tmp" /etc/tri/server.env
config_tmp=''

install -m 644 "$repo_dir/deploy/system/tri-server.service" /etc/systemd/system/tri-server.service
if command -v selinuxenabled >/dev/null && selinuxenabled; then
  restorecon -F -- /usr/local/bin/tri-server /usr/local/bin/tri /etc/systemd/system/tri-server.service
  restorecon -RF -- /etc/tri
fi

systemctl daemon-reload
systemctl enable --now tri-server.service

echo "System server installed under user 'tri'."
echo "Add local CLI users to group 'tri' (e.g. sudo usermod -aG tri <USER>), then register them with 'sudo tri user add <USER>'."
echo "Users can enable AI agent integration (Codex, Antigravity, Pi, DeepSeek Harness) with: tri skill install"
echo "Check: systemctl status tri-server.service"
