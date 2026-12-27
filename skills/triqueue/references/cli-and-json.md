# TriQueue CLI & JSON Reference

All commands except `tri log` and `tri top` accept the global `--json` flag.

## Command Summary

| Command | Purpose | JSON Output |
| :--- | :--- | :--- |
| `tri sub [OPTS] -- CMD...` | Submit a command or shell script | `{ "task": Task, "created": bool, "deduplicated": bool }` |
| `tri ls [--all] [--state S] [--mine\|--user U] [-n N]` | List active tasks (or history with `--all`/`--state`/`-n`) | `Task[]` |
| `tri show <ID> [--history] [--events]` | Show one task, attempt history, or event log | `Task` or `{ "attempts": Task[], "events": TaskEvent[] }` |
| `tri show --external-id <EXT_ID>` | Look up a task by workflow external ID | `Task` |
| `tri wait <ID> [--interval MS]` | Poll until terminal state; exit `0` iff `done` | `Task` |
| `tri log <ID> [--stderr] [-f]` | Read local/shared task log (**no `--json`**) | raw text |
| `tri cancel <ID...>` | Request cancellation of one or more tasks | `Task` (1 ID) or `Task[]` (multiple IDs) |
| `tri node [--check]` | List compute nodes and validate capabilities | `NodeInfo[]` |
| `tri user [me\|set-email\|set-mail-type\|ls\|add\|set-role\|enable\|disable]` | View or manage users and notification prefs | `UserInfo` or `UserInfo[]` |
| `tri admin confirm-stopped <ID> --attempt N --reason TEXT [--retry]` | Admin assertion to resolve quarantined attempt | `Task` |
| `tri admin clean [--older-than SEC\|--all]` | Remove terminal task records (admin) | `{ "removed": number }` |
| `tri admin test-mail [--to EMAIL]` | Send SMTP test email (admin) | `{ "message": string }` |
| `tri skill <install\|status\|uninstall\|print>` | Manage the TriQueue agent skill | JSON object |

## Structured Error Handling (`--json`)

On error with `--json`, `tri` prints:

```json
{
  "error": {
    "code": "not_found",
    "message": "task 99 does not exist",
    "retryable": false
  }
}
```

| `error.code` | `retryable` | Recommended Agent Action |
| :--- | :---: | :--- |
| `not_found` | `false` | Verify task ID, external ID, or username; do not retry unchanged. |
| `permission_denied` | `false` | Check `tri user me --json`; user may be unregistered, disabled, non-admin, or not task owner. |
| `invalid_request` | `false` | Fix arguments (e.g., relative `cwd`, zero CPU/timeout, missing email for `--mail-type`, invalid email domain). |
| `conflict` | `false` | Resource state conflict (e.g., duplicate username, attempt already recovered). Inspect current state first. |
| `request_id_reused` | `false` | `--request-id` was already used with a different spec; generate a new ID or reuse the original spec. |
| `external_id_conflict` | `false` | `--external-id` already exists with a different spec; inspect with `tri show --external-id`. |
| `unavailable` | `true` | Server socket unreachable or timed out; retry with backoff or check `tri-server` health. |
| `internal` | `true` | Unexpected server error; retry cautiously (using `--request-id` for submits) or escalate. |

## Task States

| State | Meaning | Reserves Capacity? |
| :--- | :--- | :---: |
| `wait` | Queued for capacity or `--after` dependencies | No |
| `run` | Active attempt running on `task.node` | Yes |
| `unknown` | Heartbeat lease expired; execution uncertain (`recovery_pending: true`), node quarantined | Yes |
| `done` | Finished with exit code 0 | No |
| `fail` | Non-zero exit, startup failure, OOM, disappeared unit, or guard failure (`exit_code: 78`) | No |
| `cancel` | Cancelled; check `cancel_confirmed` (`false` means node has not confirmed stop yet) | While `cancel_confirmed == false` |
| `lost` | Operator confirmed execution stopped after lease expiry | No |
| `blocked` | Dependency task failed, was cancelled, timed out, or was deleted | No |
| `timed_out` | Killed by systemd `RuntimeMaxSec` (`--timeout`) | No |

## Environment Variables Inside Tasks

- `TRI_TASK_ID`: Numeric task ID
- `TRI_SCRATCH` / `TMPDIR`: Node-local temporary directory (isolated per user in multi-user mode)
- `TRI_JOB_CWD`: Submitted working directory (when set)
- `CUDA_VISIBLE_DEVICES`: Assigned GPU indices (`""` when 0 GPUs)
- `NVIDIA_VISIBLE_DEVICES`: Assigned GPU indices (`void` when 0 GPUs)
