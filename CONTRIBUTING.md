# Contributing to TriQueue

Bug reports, documentation fixes, and focused pull requests are welcome.
For a larger change, open an issue first to discuss the intended behavior.

## Build and test

Use a current stable Rust toolchain and a C compiler/linker on Linux:

```bash
cargo build --locked --bins
cargo test --locked
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
```

CI runs the same checks on every push and pull request
(`.github/workflows/ci.yml`). The TLS end-to-end test needs `openssl` on `PATH`
and is skipped without it.

The tests cover queue storage, scheduling, protocol behavior, and client
cancellation. The cancellation integration test uses fake systemd commands;
it does not establish that resource controls work on your host. For runtime
changes, also follow the [quick start](README.md#run-your-first-task) on a host
with a working systemd user manager and cgroup v2. Validate GPU changes on
suitable hardware. `tri-client --check` probes user-mode enforcement without
joining a queue. System-managed enforcement additionally requires validation
as root with `--task-user ACCOUNT --check` and representative queue tasks.

## Find your way around

| Path | Responsibility |
| --- | --- |
| `src/bin/` | CLI entry points, server launcher, and compute client |
| `src/server/mod.rs` | Request handling, RBAC, and node RPCs |
| `src/server/rpc.rs` | Connection handling, node authentication, limits, and error mapping |
| `src/server/scheduler.rs` | Placement helpers and scheduling policy (fair share, caps, reservation) |
| `src/server/tests.rs` | Server unit tests |
| `src/tls.rs` | TLS for the compute-node channel |
| `src/store.rs` | SQLite persistence, users, notifications outbox, attempts, and leases |
| `src/mailer.rs` | SMTP transport, email formatting, rate limiting, and outbox worker |
| `src/model.rs`, `src/protocol.rs` | Shared types and wire protocol |
| `src/client.rs` | Connections and protocol exchange |
| `src/output.rs`, `src/tui.rs` | Command output and dashboard |
| `src/skill.rs`, `skills/triqueue/` | Embedded Agent Skill bundle and `tri skill` installer |
| `tests/` | Integration tests |
| `src/resources.rs` | Kernel limit verification and guarded execution |
| `deploy/user/`, `deploy/system/` | User and system service templates |
| `deploy/examples/` | Parameterized example deployments |
| `docs/` | User, deployment, and reference documentation |

## Branching and release workflow

TriQueue uses a two-branch model:

- **`main`** — Stable release branch. Always kept in a releasable state. Only
  updated through:
  - Release pull requests from `dev` into `main` (tagged `vX.Y.Z` on release), or
  - Urgent `hotfix/<topic>` pull requests targeting `main`, which must be merged
    back into `dev` immediately afterward.
- **`dev`** — Integration and development branch. All regular changes
  (features, bug fixes, documentation, refactoring, and dependency updates)
  should branch off `dev` and open pull requests targeting `dev`.

Use short-lived working branches named `<type>/<topic>` (`feat/`, `fix/`,
`docs/`, `chore/`, `hotfix/`) or `<agent>/<topic>` (e.g. `codex/...`,
`antigravity/...`), and delete them once merged.

Both `CI/check` and `CI/audit` must pass before merging a pull request.

### Shared-account and multi-agent attribution

When automated tools or AI agents share a GitHub account with the maintainer,
distinguish authorship and reviews consistently:

- **Labels**: use `agent:<name>` for PR authorship (e.g. `agent:codex`,
  `agent:antigravity`) and `review:<name>` for reviews (e.g. `review:codex`,
  `review:antigravity`).
- **Prefix**: begin PR descriptions or review comments with
  `> **[Authored · <Name>]**` or `> **[Code Review · <Name>]**` (optionally
  preceded by `<!-- actor: <name> -->`).
- **Review state**: because GitHub disallows `APPROVE` and `REQUEST_CHANGES` on
  the author's own PR, post a `COMMENT` review with an explicit verdict
  (`LGTM` or `Needs changes`).

## Submit a change

Keep pull requests focused on one problem and target `dev` unless preparing a
release (`dev` -> `main`) or an urgent hotfix. Explain the behavior before and
after the change and how you checked it. Add regression coverage for behavior
changes where practical. Errors a client should act on are created with
`api_ensure!`/`api_bail!` and a specific error code; anything else is reported as
`internal`. Update the relevant documentation when changing
commands, configuration, task states, or protocol fields.

For bug reports, include the revision, Linux and systemd versions, commands
needed to reproduce the issue, and relevant task or service logs. Remove
authentication tokens and private job data before posting them.

The project is licensed under the [MIT License](LICENSE).
