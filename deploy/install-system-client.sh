#!/usr/bin/env bash
# Install a root-owned compute client while running tasks under non-root account(s).
#
# Usage:
#   Single-user mode: sudo bash deploy/install-system-client.sh TASK_USER CLIENT_ENV_FILE
#   Multi-user mode:  sudo bash deploy/install-system-client.sh --multi-user CLIENT_ENV_FILE
set -euo pipefail

usage() {
  echo 'Usage:' >&2
  echo '  Single-user: sudo bash deploy/install-system-client.sh TASK_USER CLIENT_ENV_FILE' >&2
  echo '  Multi-user:  sudo bash deploy/install-system-client.sh --multi-user CLIENT_ENV_FILE' >&2
  exit 1
}

if [[ $EUID -ne 0 || $# -ne 2 ]]; then
  usage
fi

mode='single'
account=''
if [[ "$1" == "--multi-user" ]]; then
  mode='multi'
  config_source=$(realpath -- "$2")
else
  account=$1
  config_source=$(realpath -- "$2")
fi

repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
client_binary="$repo_dir/target/release/tri-client"
[[ -x "$client_binary" ]] || { echo 'First run: cargo build --release --locked --bins' >&2; exit 1; }
[[ -f "$config_source" ]] || { echo 'Client environment file not found.' >&2; exit 1; }
command -v runuser >/dev/null

env_value() {
  local key=$1
  grep -E "^[[:space:]]*${key}=" "$config_source" | tail -n 1 | sed -E "s/^[[:space:]]*${key}=//; s/^[[:space:]]+//; s/[[:space:]]+$//; s/^[\"']//; s/[\"']$//; s/^[[:space:]]+//; s/[[:space:]]+$//" || true
}

# A root-owned client refuses plaintext to a remote server; fail before installing.
server_addr=$(env_value TRI_SERVER_ADDR)
if [[ -n "$server_addr" && ! "$server_addr" =~ ^(127\.[0-9]+\.[0-9]+\.[0-9]+:|\[::1\]:) ]] \
  && [[ -z "$(env_value TRI_TLS_SERVER_FINGERPRINT)$(env_value TRI_TLS_CA)" ]] \
  && [[ ! "$(env_value TRI_ALLOW_INSECURE_TRANSPORT)" =~ ^(1|true|yes)$ ]]; then
  echo "CLIENT_ENV_FILE points at remote server $server_addr without TLS." >&2
  echo 'Set TRI_TLS_SERVER_FINGERPRINT (see deploy/gen-tls-cert.sh) or TRI_TLS_CA,' >&2
  echo 'or TRI_ALLOW_INSECURE_TRANSPORT=1 only if the link is already encrypted (e.g. WireGuard).' >&2
  exit 1
fi

account_uid=''
probe_args=()
if [[ "$mode" == "single" ]]; then
  account_uid=$(id -u -- "$account")
  [[ "$account_uid" != 0 ]] || { echo 'Task account must not be root.' >&2; exit 1; }
  probe_args=(--task-user "$account" --check)
else
  allow_users=$(env_value TRI_ALLOW_USERS)
  allow_group=$(env_value TRI_ALLOW_GROUP)
  check_user=$(env_value TRI_CHECK_USER)
  if [[ -z "$allow_users" && -z "$allow_group" ]]; then
    echo 'Multi-user CLIENT_ENV_FILE must set TRI_ALLOW_USERS and/or TRI_ALLOW_GROUP.' >&2
    exit 1
  fi
  if [[ -n "$allow_users" ]]; then
    probe_args+=(--allow-users "$allow_users")
  fi
  if [[ -n "$allow_group" ]]; then
    probe_args+=(--allow-group "$allow_group")
  fi
  if [[ -n "$check_user" ]]; then
    probe_args+=(--check-user "$check_user")
  elif [[ -z "$allow_users" ]]; then
    echo 'Set TRI_CHECK_USER in CLIENT_ENV_FILE when using TRI_ALLOW_GROUP without TRI_ALLOW_USERS.' >&2
    exit 1
  fi
  probe_args+=(--check)
fi

user_manager() {
  runuser -u "$account" -- env "XDG_RUNTIME_DIR=/run/user/$account_uid" \
    "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/$account_uid/bus" systemctl --user "$@"
}

# Never replace a client while task processes may still be running.
if [[ "$mode" == "single" ]] && user_manager show-environment >/dev/null 2>&1; then
  units=$(user_manager list-units --all --plain --no-legend 'tri-task-*.service')
  [[ -z "$units" ]] || { echo 'Drain user task units before switching execution managers.' >&2; exit 1; }
fi
units=$(systemctl list-units --all --plain --no-legend 'tri-task-*.service')
[[ -z "$units" ]] || { echo 'Drain system task units before installing or upgrading.' >&2; exit 1; }

# A system service cannot execute home-labelled binaries on SELinux hosts.
# Stage the probe at a system executable path before changing installed services.
install -d -m 755 /usr/local/bin
probe_dir=$(mktemp -d /usr/local/bin/.tri-client-check.XXXXXX)
config_tmp=''
cleanup() {
  rm -rf -- "$probe_dir"
  if [[ -n "$config_tmp" ]]; then rm -f -- "$config_tmp"; fi
}
trap cleanup EXIT
chmod 755 "$probe_dir"
install -m 755 "$client_binary" "$probe_dir/tri-client"
if command -v selinuxenabled >/dev/null && selinuxenabled; then
  restorecon -RF -- "$probe_dir"
fi

# Check from a system service, not only the administrator's login context.
probe_unit="tri-client-install-check-$$"
if ! systemd-run --wait --collect --unit "$probe_unit" \
    "$probe_dir/tri-client" "${probe_args[@]}"; then
  journalctl -u "$probe_unit.service" -n 40 --no-pager >&2
  exit 1
fi

# An upgrade can keep the previous client running until the new probe passes.
# Recheck after stopping it, since a task might have started during the probe.
if systemctl is-active --quiet tri-client.service; then
  systemctl stop tri-client.service
  units=$(systemctl list-units --all --plain --no-legend 'tri-task-*.service')
  if [[ -n "$units" ]]; then
    systemctl start tri-client.service
    echo 'A task started during installation; previous client resumed. Drain tasks and retry.' >&2
    exit 1
  fi
fi

install -m 755 "$client_binary" /usr/local/bin/tri-client
if command -v selinuxenabled >/dev/null && selinuxenabled; then
  restorecon -F -- /usr/local/bin/tri-client
fi

install -d -m 755 -o root -g root /etc/tri
config_tmp=$(mktemp /etc/tri/client.env.XXXXXX)
if [[ "$mode" == "single" ]]; then
  # The source uses systemd EnvironmentFile syntax, not executable shell syntax.
  sed '/^[[:space:]]*TRI_TASK_USER=/d' "$config_source" > "$config_tmp"
  printf '\nTRI_TASK_USER=%s\n' "$account" >> "$config_tmp"
else
  sed '/^[[:space:]]*TRI_TASK_USER=/d' "$config_source" > "$config_tmp"
fi
chmod 600 "$config_tmp"
mv -- "$config_tmp" /etc/tri/client.env
config_tmp=''

install -m 644 "$repo_dir/deploy/system/tri-client.service" /etc/systemd/system/tri-client.service
if command -v selinuxenabled >/dev/null && selinuxenabled; then
  restorecon -RF -- /etc/tri
  restorecon -F -- /etc/systemd/system/tri-client.service
fi
systemctl daemon-reload

# Stop only compute clients. Leave the server, shell, and user manager running.
if [[ "$mode" == "single" ]] && user_manager show-environment >/dev/null 2>&1; then
  mapfile -t old_clients < <(user_manager list-units --state=running --plain --no-legend 'tri-client*.service' | awk '{print $1}')
  if ((${#old_clients[@]})); then
    user_manager stop "${old_clients[@]}"
    units=$(user_manager list-units --all --plain --no-legend 'tri-task-*.service')
    if [[ -n "$units" ]]; then
      user_manager start "${old_clients[@]}"
      echo 'A task started during installation; previous clients resumed. Drain tasks and retry.' >&2
      exit 1
    fi
    user_manager disable "${old_clients[@]}"
  fi
fi

systemctl enable --now tri-client.service
if [[ "$mode" == "single" ]]; then
  echo "System client installed (single-user: $account). Check: systemctl status tri-client.service"
else
  echo "System client installed (multi-user mode). Check: systemctl status tri-client.service"
fi
