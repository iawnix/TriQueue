# Agent Workflow Guidelines

Follow these repository conventions when authoring or reviewing changes in TriQueue.

## Branching model

- `main` is the **stable release branch**. Do not push directly to `main`, and do
  not open regular feature, bug-fix, documentation, or dependency PRs against `main`.
- `dev` is the **development integration branch**. Branch off `dev` and target
  `dev` for all regular pull requests.
- Target `main` only for:
  - Release PRs merging `dev` into `main`, or
  - Urgent `hotfix/<topic>` PRs (which must also be synced back to `dev`).
- Name short-lived working branches `<type>/<topic>` (`feat/`, `fix/`, `docs/`,
  `chore/`, `hotfix/`) or `<agent>/<topic>` (e.g. `codex/<topic>`,
  `antigravity/<topic>`).

## Attribution and reviews

When operating under a shared GitHub account:

- Add `agent:<name>` on authored PRs and `review:<name>` on reviewed PRs.
- Prefix PR descriptions and review comments with `> **[Authored · <Name>]**`
  or `> **[Code Review · <Name>]**` (optionally preceded by `<!-- actor: <name> -->`).
- Because GitHub blocks `APPROVE`/`REQUEST_CHANGES` on the author's own PR,
  submit reviews as `COMMENT` with an explicit verdict (`LGTM` or `Needs changes`).

## Validation before pushing

Run all CI checks locally before opening or updating a PR:

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
for f in deploy/*.sh deploy/examples/*/*.sh skills/*/scripts/*.sh; do bash -n "$f"; done
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the codebase layout and error-handling
conventions (`api_ensure!`/`api_bail!`).
