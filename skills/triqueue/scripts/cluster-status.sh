#!/usr/bin/env bash
# Collect a compact JSON snapshot of the local TriQueue user, nodes, and active tasks
# in a single shell call for AI agent preflight checks.
set -euo pipefail

if ! command -v tri >/dev/null 2>&1; then
  printf '{"error":"tri CLI not found in PATH"}\n'
  exit 1
fi

run_json() {
  local out
  if out=$("$@" 2>&1); then
    printf '%s' "$out"
  else
    if [[ "$out" == \{* ]]; then
      printf '%s' "$out"
    else
      printf '{"error":{"code":"unavailable","message":%s,"retryable":true}}' \
        "$(printf '%s' "$out" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read().strip()))' 2>/dev/null || printf '"command failed"')"
    fi
  fi
}

user_json=$(run_json tri user me --json)
nodes_json=$(run_json tri node --json)
tasks_json=$(run_json tri ls --mine --json)

printf '{\n  "user": %s,\n  "nodes": %s,\n  "my_active_tasks": %s\n}\n' \
  "$user_json" "$nodes_json" "$tasks_json"
