# Using TriQueue

Start with the [README quick start](../README.md#run-your-first-task) if you do
not yet have a running server and compute client. Commands below assume that
the CLI can connect to your server and that job paths exist on the selected node.

## Submit a command

```bash
tri sub --name hello --cpu 1 --mem 128M -- bash -c 'echo hello'
```

`tri sub` prints the task ID to standard output. Capture it for later commands:

```bash
job_id=$(tri sub -n calculation -c 2 -m 2G -- python3 calculation.py)
tri show "$job_id"
tri log "$job_id" -f
```

Commands default to one CPU, no GPUs, and a 1 GiB memory reservation and limit.
Use `--mem` to choose a different positive memory limit; zero uses the default. Sizes such as `512M` and `8G`
use powers of 1024. A task waits until its requested resources are available.
`--node worker-1` restricts it to a named node; otherwise the scheduler chooses.

Pass task environment variables explicitly with repeated `--env KEY=VALUE`
options. Do not assume the submitting shell's environment is copied to the job.

## Working directories and logs

For a command, the default working directory is the submitting directory.
For a directly submitted script, it is the script's directory. Override either
with `--chdir /absolute/job/directory` (`--cwd` is an alias). Prefer absolute
paths across machines; TriQueue does not copy files to the compute node.

Standard output and standard error are merged into `tri-<id>.out` by default.
Choose separate files with `--output` and `--error`:

```bash
tri sub --chdir "$PWD" --output 'job-%j.out' --error 'job-%j.err' \
  -- python3 calculation.py
```

`%j` expands to the task ID. Relative log paths are resolved from the job
working directory, even when the task runs in scratch. Absolute paths are used
as written. If only `--output` is set, standard error also goes to that file.

```bash
tri log "$job_id"
tri log "$job_id" --stderr
tri log "$job_id" -f
```

`tri log` reads the recorded path on the machine running the command. It does
not download output from a compute node, so that path must be accessible there.

## Submit a job script

Save this as `job.sh`:

```bash
#!/usr/bin/env bash
# tri_name: example
# tri_cpu: 1
# tri_mem: 128M
# tri_timeout: 60
# tri_output: tri-%j.out
# tri_error: tri-%j.err

set -Eeuo pipefail
printf 'Task %s is running on %s\n' "$TRI_TASK_ID" "$(hostname)"
```

Submit the script directly so that TriQueue reads its header:

```bash
tri sub -- ./job.sh
```

Directly submitted scripts are executed with Bash and do not need the
executable bit. Header declarations must precede the first non-comment command.
Passing `bash job.sh` instead submits an ordinary command and does not parse
the script header. The script must be readable on the compute node at the
same absolute path as on the submitting machine.

| Header declaration | Command-line option |
| --- | --- |
| `tri_name` | `--name` |
| `tri_node` | `--node` |
| `tri_cpu` | `--cpu` |
| `tri_mem` | `--mem` |
| `tri_gpu` | `--gpu` |
| `tri_scratch` | `--scratch-cwd` |
| `tri_timeout` | `--timeout` |
| `tri_output` | `-o`, `--output` |
| `tri_error` | `-e`, `--error` |
| `tri_mail_type` | `--mail-type` |

Command-line options override header declarations. `tri_gpus`,
`tri_scratch_cwd`, `tri_out`, and `tri_err` are accepted header aliases.
Use `--scratch-cwd=false` to override a script that enables scratch.

## GPU jobs

```bash
tri sub -c 4 -m 8G -g 1 -- python3 train.py
```

The scheduler assigns GPU indexes. The client configures systemd device rules
and sets `CUDA_VISIBLE_DEVICES` and `NVIDIA_VISIBLE_DEVICES` for the task.
A GPU count reserves devices; it does not set a GPU memory quota.
Tasks without GPU reservations are denied GPU device access. The command only
starts after checking that unallocated devices cannot be opened. See
[deployment](deployment.md#compute-node-configuration) for node device configuration.

## Scratch directories

Each task receives a node-local directory through `TRI_SCRATCH`.
`--scratch-cwd` or `# tri_scratch: true` starts the task there. The original
job directory remains available as `TRI_JOB_CWD`.

For example, save this as `scratch-job.sh` beside an `input.txt` file:

```bash
#!/usr/bin/env bash
# tri_name: sort-input
# tri_cpu: 1
# tri_mem: 128M
# tri_scratch: true

set -Eeuo pipefail
scratch=${TRI_SCRATCH:?}
job_dir=${TRI_JOB_CWD:?}
export TMPDIR="$scratch"

cp "$job_dir/input.txt" "$scratch/input.txt"
sort "$scratch/input.txt" > "$scratch/result.txt"
cp "$scratch/result.txt" "$job_dir/result.txt"
```

```bash
tri sub --chdir "$PWD" -- ./scratch-job.sh
```

Copy final results back before the script exits. The client performs best-effort
scratch cleanup after completion; scratch is temporary, not a result archive.
Logs remain at their configured output paths. Avoid hardcoding node-specific
scratch paths. A retry on the same node reuses the task's directory path;
do not assume it starts with a unique path for every attempt.

## Runtime limits, dependencies, and retries

`--timeout SECONDS` sets a positive runtime limit through systemd's
`RuntimeMaxSec`. A task that reaches the limit ends in `timed_out`.

Use `--after` for prerequisites that must complete successfully:

```bash
first=$(tri sub -n prepare -- python3 prepare.py)
tri sub -n analyze --after "$first" -- python3 analyze.py
```

Repeat `--after` to require multiple tasks. A prerequisite in `fail`, `cancel`,
`lost`, `blocked`, or `timed_out` blocks the dependent task. Removing a
prerequisite's record before the dependent task is scheduled also blocks it.

Lease expiry moves a running task to `unknown` and quarantines its node while
keeping resources reserved. It never automatically starts a duplicate. A
matching heartbeat can recover the same attempt. If recovery is impossible,
verify the old execution cannot run again before using
[`tri admin confirm-stopped`](reference.md#leases-and-resource-enforcement).

`--max-attempts N` bounds explicit retries after a confirmed stop. The number
includes the initial attempt and defaults to one. Ordinary command failures
are not automatically retried. `tri show ID --history` and `--events` show the
execution records and transitions.

## Inspect and cancel work

```bash
tri ls
tri ls --all --limit 20
tri ls --mine
tri ls --user alice
tri ls --state run
tri show "$job_id"
tri wait "$job_id"
tri cancel "$job_id"
tri node --check
tri top
```

By default, `tri ls` prints a one-line queue summary across all states followed
by a table of active tasks (`wait` or currently reserving resources). Pass
`-a`/`--all`, `--state`, or `-n`/`--limit N` to list completed and other
terminal tasks directly without the summary line. The `TIME` column in `tri ls`
shows elapsed runtime as `HH:MM:SS`, or `D-HH:MM:SS` for jobs lasting more than
a day. Tasks that have not started show `--`. `tri cancel` accepts multiple task
IDs (`tri cancel 10 11 12`), and `tri wait <ID>` blocks until the task reaches a
terminal state (exiting `0` only on `done`).

`tri top` opens a dashboard that refreshes in the background every 1.5 seconds
(a slow server never freezes it). It starts with active tasks; press `a` to
switch to the most recent 500 tasks of any state. Keys:

| Key | Action |
| --- | --- |
| `↑`/`↓`, `j`/`k` | Move the selection |
| `PgUp`/`PgDn`, `Home`/`End` (`g`/`G`) | Move a page, or to the first/last task |
| `Enter` / `d` | Task details |
| `l` | Follow the task's stdout log (read from this host; needs shared storage) |
| `c`, then `y`/`Enter` | Request cancellation |
| `a` / `m` | Toggle active vs. recent tasks / all users vs. only yours |
| `r` | Refresh now |
| `?` | Show the key list |
| `q` / `Esc` / `Ctrl+C` | Quit (`q`/`Esc` closes an open popup first; `Ctrl+C` always quits) |

## Multi-user accounts and email notifications

On multi-user hosts, CLI commands authenticate automatically over the local
`tri-server` Unix socket using Linux kernel peer credentials (`SO_PEERCRED`).
Administrators manage registered users with `tri user`:

```bash
tri user add alice --email alice@example.com --mail-type end,fail
tri user ls
tri user set-role alice admin
tri user disable bob
tri admin test-mail
```

Any registered user can inspect and update their own email and default
notification events:

```bash
tri user me
tri user set-email alice@example.com
tri user set-mail-type end,fail
tri sub --mail-type all -- python3 train.py
```

Supported notification events are `begin`, `end`, `fail`, `cancel`, `all`, and
`none`. Regular users can view all queued jobs, filter with `--mine` or `--user`, and
cancel only their own tasks. For other users' tasks they see the name, owner,
state, resources, node, and times; commands, working directories, environment
variables, log paths, error/event details, and external IDs are hidden.

Cancellation of a running task is asynchronous. Check `cancel_confirmed` before
assuming it has stopped; see [cancellation semantics](reference.md#cancellation-and-resource-reservations).

## AI agent skill (Codex, Antigravity, Pi, DeepSeek Harness)

TriQueue ships an open-standard `SKILL.md` bundle embedded inside the `tri`
binary (source in [`skills/triqueue/`](../skills/triqueue/)) so AI coding agents
can inspect cluster capacity, submit idempotent jobs, wait on short runs, and
diagnose failures safely:

```bash
tri skill install                                   # User-level: ~/.agents/skills + ~/.gemini/config/skills
tri skill install --project                         # Project-level: ./.agents/skills/triqueue (all 4 platforms)
tri skill install --target codex,antigravity,pi,dsh # Optional platform-specific directories
tri skill status
tri skill uninstall                                 # Removes canonical and any detected optional targets
```

Default user-level installation writes `~/.agents/skills/triqueue` (natively
discovered by Codex, Pi, and DeepSeek Harness) and
`~/.gemini/config/skills/triqueue` (natively discovered by Antigravity),
avoiding duplicate skill copies. Re-run `tri skill install` after upgrading
`tri` to keep the skill synchronized.

## Clean up task records

```bash
tri admin clean                         # Records older than 30 days
tri admin clean --older-than 604800     # Records older than seven days
```

`tri admin clean --all` removes all records in terminal states, including recent
ones. Cleanup removes metadata and associated submission receipts, not log or
result files. Keep records still needed by dependent tasks or workflow retries.
Avoid cleaning unconfirmed cancellations; their stop status may still be unresolved.

For scripting, JSON output, and deduplicated submissions, see the
[reference](reference.md#json-output-and-workflow-integration).
