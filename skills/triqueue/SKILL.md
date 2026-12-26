---
name: triqueue
description: >-
  Submit, monitor, wait on, diagnose, and cancel compute jobs on a TriQueue
  Linux cluster using the `tri` CLI. Use whenever the user asks to run batch
  jobs, GPU training, simulations, or multi-step compute pipelines on TriQueue,
  check cluster nodes or queue status, inspect job logs, or troubleshoot failed
  or quarantined tasks.
---

# TriQueue Cluster Skill

Use this skill to operate a deployed TriQueue cluster safely and reliably via
the local `tri` CLI.

## Golden Rules

1. **Always check the cluster before submitting.** Inspect nodes and your user
   profile first so you never request impossible resources or target an offline
   or quarantined node.
2. **Use `--json` for machine parsing** on every `tri` subcommand **except**
   `tri log` and `tri top` (both explicitly reject `--json`).
3. **Never run `tri top`.** It is an interactive full-screen TUI and will hang
   or corrupt non-TTY agent sessions. Use `tri ls --json` and `tri node --json`.
4. **Never pass secrets in command arguments.** Command strings appear in shell
   history, task records, and process listings. Pass API keys or tokens only via
   `--env KEY=VALUE` (compute nodes deliver task env through a private `0600`
   file, never `argv`).
5. **TriQueue does not copy files.** Job scripts, inputs, and `--chdir` must
   exist at the same absolute path on the target compute node (e.g., shared NFS).
   Use `--scratch-cwd` for heavy node-local temporary I/O and copy final outputs
   back to `$TRI_JOB_CWD`.
6. **Do not block the turn on long jobs.** Use `tri wait <ID> --json` only for
   short jobs (expected < 1–2 minutes). For longer training or simulation runs,
   submit and return the task ID, node, and log paths immediately instead of
   blocking on `tri wait` or `tri log -f`.
7. **Respect structured errors.** Check `error.code` and `error.retryable`.
   Never blindly retry `retryable: false` errors (`permission_denied`,
   `invalid_request`, `not_found`, `conflict`, `request_id_reused`,
   `external_id_conflict`).
8. **Ask before destructive or admin actions.** Never run
   `tri admin confirm-stopped`, `tri admin clean --all`, bulk `tri cancel`, or
   cancel another user's task without explicit user confirmation. In particular,
   `confirm-stopped` lifts node quarantine and can cause split-brain duplicate
   execution if the old process is still alive.

## Standard Workflow

### 1. Preflight (1 command)

Run the bundled snapshot helper [scripts/cluster-status.sh](./scripts/cluster-status.sh)
(resolve its path relative to this `SKILL.md` directory, e.g.
`~/.agents/skills/triqueue/scripts/cluster-status.sh` or
`~/.gemini/config/skills/triqueue/scripts/cluster-status.sh`), or query `tri`
directly:

```bash
tri user me --json
tri node --json
tri ls --mine --json
```

Check from `tri node --json`:
- `online == true` and `quarantined == false`
- Available capacity: `cpu_total - cpu_used`, `gpu_total - gpu_used`,
  `memory_bytes - memory_used`
- User eligibility in `capabilities`: `task_user:<you>`, `allow_user:<you>`, or
  an unresolved `allow_group:<group>` (without a matching
  `allow_group_resolved:<group>`), or no user-policy capability entries

If `tri user me --json` returns `permission_denied` ("not registered"), tell
the user an administrator must register them (`tri user add <USERNAME>`).

### 2. Submit a Job

Use a **fixed, pre-generated** `--request-id` (and `--external-id` for workflow
steps) on expensive or non-idempotent jobs so retrying after a lost response
reuses the exact same identifier and never launches a duplicate (do **not**
regenerate it dynamically with `$(date +%s)` inside a retry):

```bash
tri sub \
  -n train-v1 \
  -c 4 -m 16G -g 1 \
  --chdir /shared/project \
  --request-id "train-v1-run-001" \
  --json -- python3 train.py
```

Key options:
- `-c/--cpu`, `-m/--mem` (default `1G`, powers of 1024), `-g/--gpu`, `-w/--node`
- `--chdir DIR`, `--scratch-cwd`, `-o PATH`, `-e PATH` (`%j` expands to task ID)
- `--env KEY=VALUE` (repeatable)
- `--after ID` (repeatable DAG dependency; waits until prerequisite reaches `done`)
- `--timeout SECONDS` (terminates in `timed_out` via systemd `RuntimeMaxSec`)
- `--mail-type end,fail` (only when `tri user me --json` shows a non-null `email`)

Direct shell script submission (`tri sub -- ./job.sh`) reads `# tri_*` header
directives; passing `bash job.sh` submits a plain command without header parsing.

### 3. Monitor or Wait

- **Short job (< 1–2 min)**:
  ```bash
  tri wait <ID> --json
  ```
  Exits `0` only when the task ends in `done`; exits `1` on any other terminal
  state while still printing the final task JSON.
- **Long job**:
  Return the task ID, assigned node (if already scheduled), `stdout_path`, and
  `stderr_path` to the user. Check status later with:
  ```bash
  tri show <ID> --json
  tri ls --mine --json
  ```

### 4. Diagnose Failures

When a task ends in `fail`, `timed_out`, `blocked`, `unknown`, or `lost`:

```bash
tri show <ID> --history --events --json
tri log <ID>
tri log <ID> --stderr
```

Common causes:
- `exit_code == 78`: Resource enforcement guard failed before user code started
  (check stderr and `tri node --check`).
- `timed_out`: Exceeded `--timeout`.
- `blocked`: A prerequisite in `--after` failed, was cancelled, or was cleaned.
- `unknown` with `recovery_pending: true`: Node heartbeat lease expired and the
  node is quarantined (`hold`). Wait for reconnect or escalate to a human admin.
- `tri log` fails with `No such file or directory`: `tri log` reads the local
  filesystem; confirm shared storage or inspect the file on `task.node`.

### 5. Cancel Jobs

Always verify ownership and confirm with the user before cancelling multiple
jobs or another user's job:

```bash
tri cancel <ID> --json
```

Cancellation of a running job is asynchronous: resources remain reserved until
`cancel_confirmed == true`.

## Detailed References

Load these only when needed:
- [references/cli-and-json.md](./references/cli-and-json.md): Complete command
  flags, JSON schemas, task states, and `ApiError` handling table.
- [references/recipes.md](./references/recipes.md): Ready-to-adapt templates
  for GPU scripts, `--after` pipelines, `--scratch-cwd`, and failure triage.
