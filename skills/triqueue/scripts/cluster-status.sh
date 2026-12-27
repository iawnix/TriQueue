#!/usr/bin/env bash
# Collect a compact JSON snapshot of the local TriQueue user, nodes, and active tasks
# in a single shell call for AI agent preflight checks.
set -euo pipefail

if ! command -v tri >/dev/null 2>&1; then
  printf '{"error":{"code":"not_found","message":"tri CLI not found in PATH","retryable":false}}\n'
  exit 1
fi

tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT

json_string() {
  local text="$1"
  if command -v python3 >/dev/null 2>&1; then
    printf '%s' "$text" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read().strip()))'
  else
    text=${text//\\/\\\\}
    text=${text//\"/\\\"}
    text=${text//$'\n'/\\n}
    text=${text//$'\r'/\\r}
    text=${text//$'\t'/\\t}
    printf '"%s"' "$text"
  fi
}

is_valid_json() {
  local payload="$1"
  [[ -n "$payload" ]] || return 1
  if command -v python3 >/dev/null 2>&1; then
    printf '%s' "$payload" | python3 -c 'import json,sys; json.load(sys.stdin)' >/dev/null 2>&1
  else
    [[ "$payload" == \{* || "$payload" == \[* ]]
  fi
}

run_json() {
  local stdout_file="$tmpdir/stdout"
  local stderr_file="$tmpdir/stderr"
  local out err

  if "$@" >"$stdout_file" 2>"$stderr_file"; then
    out=$(cat "$stdout_file")
    if is_valid_json "$out"; then
      printf '%s' "$out"
    else
      err=$(cat "$stderr_file")
      printf '{"error":{"code":"internal","message":%s,"retryable":false}}' \
        "$(json_string "${err:-unexpected non-JSON output from tri}")"
    fi
  else
    out=$(cat "$stdout_file")
    err=$(cat "$stderr_file")
    if [[ "$out" == \{* ]] && is_valid_json "$out"; then
      printf '%s' "$out"
    else
      printf '{"error":{"code":"internal","message":%s,"retryable":false}}' \
        "$(json_string "${err:-${out:-command failed}}")"
    fi
  fi
}

user_json=$(run_json tri user me --json)
nodes_json=$(run_json tri node --json)
tasks_json=$(run_json tri ls --mine --json)

printf '{\n  "user": %s,\n  "nodes": %s,\n  "my_active_tasks": %s\n}\n' \
  "$user_json" "$nodes_json" "$tasks_json"
