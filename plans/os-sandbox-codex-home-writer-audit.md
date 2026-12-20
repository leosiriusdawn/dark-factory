# `~/.codex` writer audit for sandboxed codex roles

**Task**: 7003 (PRD `plans/os-sandbox-worktree-containment-prd.md`, §Write-set
contract). **Consumer**:
`orchestrator/src/orchestrator/agents/write_set.py::compute_write_set`
(`backend=Backend.CODEX`), `write_set.py::ensure_codex_home` and
`write_set.py::codex_sandbox_env`. This file is the single home of the codex
write-surface rationale; the code points here rather than restating it.

The codex home is `$CODEX_HOME`, else `~/.codex`
(`orchestrator/src/orchestrator/agents/codex_login.py::codex_home`). Below it is
written `<home>`.

## Method

Two measurements, both with `strace -f` over the codex CLI's `exec` mode:

- **2026-11-18, codex-cli 0.170.0.** Unsandboxed and under
  `shared/src/shared/sandbox/landlock_exec.py`; hermetic auth runs A (no auth
  grant) and B (symlinked layout, credential dir granted).
- **2026-12-20, codex-cli 0.177.4.** With `CODEX_SQLITE_HOME` set, and nested
  landlock through `shared/src/shared/sandbox/landlock_exec.py`. Execution
  context: a landlock-sandboxed architect agent session (task 7003's
  architect), nested landlock working inside it.

Hermetic technique, used by every auth run:

- A scratch `CODEX_HOME` outside `/tmp`, because landlock grants `/tmp`
  wholesale and would hide every denial below it.
- A fake ChatGPT `auth.json` whose JWTs carry an RS256 header and a NON-EMPTY
  fake signature: 0.177.4 answers `Not logged in` to an empty signature.
- A local fake token endpoint that rotates refresh tokens, reached through
  `CODEX_REFRESH_TOKEN_URL_OVERRIDE`. Every model call then fails with a 401
  (the fake credential), which is expected and bills nothing.
- The real `~/.codex/auth.json` is never touched, and no real credential is
  ever placed in a temp `CODEX_HOME` (Leo, 2026-09-11).

## Write surface

| Path | Kind of write | When denied | Decision |
|---|---|---|---|
| `<home>/{state_5,logs_2,goals_1,memories_1,queue_1,thread_history_1,turn_metadata_1}.sqlite` + `-wal`/`-shm`/`-journal` | create, write, unlink beside each DB | degrading: state runtime lost | **relocated** via `CODEX_SQLITE_HOME` to `<worktree>/.task/codex-sqlite` |
| sqlite temp files | create + unlink in the temp dir | degrading: migration 23 fails with `(code: 14) unable to open database file` on the `/var/tmp` fallback (`access()` passes, landlock denies `open()`), and the state runtime is lost (measured 0.177.4) | **relocated** via `SQLITE_TMPDIR` to the same dir |
| `<home>/installation_id` | create once, then read | FATAL at init | **granted file** (never pre-created: its content is codex's identity) |
| `<home>/thread-writer-locks/` | lock files | FATAL | **granted dir** |
| `<home>/tmp/` | `arg0-linux/` apply_patch aliases + `.lock` | FATAL at init: `failed to initialize in-process app-server client: Permission denied` (the task's original symptom) | **granted dir** |
| `<home>/sessions/` | rollout transcripts | transcript loss plus an `error` item (0.170.0) | **granted dir** |
| `<home>/shell_snapshots/` | shell snapshot files | degrading | **granted dir** |
| `<home>/auth.lock` | lock file for a refresh commit | refresh commit fails after the token POST (see §Auth layout) | **granted file** |
| `<home>/auth/` (holding `auth.json`, `auth.json.lock`, `.auth-*` temp) | lock, temp file, rename over `auth.json` | refresh commit fails after the token POST | **granted dir**, symlinked layout only (§Auth layout) |
| `<home>/skills/` (`.system/**`) | system-skill install | non-fatal: `failed to install system skills: io error while create skills root dir: Permission denied` (ERROR) | **denied**: a prompt surface read by later unsandboxed codex runs |
| `<home>/.sandbox_migration` (via a `<home>/.tmp*` temp) | marker file | non-fatal: `failed to run prefix rule migration error=Permission denied` (WARN) | **denied**: needs create rights on the root |
| `<home>/models_cache.json` | cache rewrite | non-fatal (0.170.0) | **denied**: steers model choice for later runs |
| `<home>/cache/`, `<home>/plugins/` | caches, plugin bundles | non-fatal (0.170.0) | **denied**: plugins carry code run by later runs |
| `<home>/rules/`, `<home>/AGENTS.md` | — | — | **denied**: prompt surfaces |
| `<home>/config.toml` | — | — | **denied**: `notify` and `mcp_servers` are command execution in every later codex run |
| `<home>/session_index.jsonl`, `<home>/mcp-oauth-locks/` | index append, lock files | non-fatal | **denied** |
| `<home>` itself | — | — | **denied**: a landlock path-beneath rule on the root would grant `config.toml` and every row above |

Everything denied is read by later UNSANDBOXED codex runs, the user's and the
reviewers'. Granting it would let a sandboxed agent poison those runs.

## Auth layout

The refresh commit path of a ChatGPT login:

1. take `<home>/auth.lock`;
2. take `<resolved auth.json>.lock`;
3. write a `.auth-*` temp file in the resolved `auth.json`'s directory and
   rename it over `auth.json`.

**The hazard.** A sandboxed codex that cannot commit still spends the token.
Run A (0.170.0, no auth grant): 44 refresh POSTs, every commit failed, the
on-disk refresh token unchanged. With rotating refresh tokens the server has
already retired the token on disk, so the host is logged out.

**The fix: the symlinked layout.** With `auth.json` a symlink into a dedicated
subdirectory, steps 2 and 3 land in that subdirectory, which is grantable
without the root, and step 1 is a single-file grant. Run B (0.170.0) committed
every refresh. The 0.177.4 nested-landlock run made 18 refresh POSTs, all
committed, and the symlink was kept.

**One-time migration**, run while no codex process is active:

```bash
cd ~/.codex && mkdir -m 700 auth && mv auth.json auth/auth.json && ln -s auth/auth.json auth.json
```

This host was migrated under gate 10798.

**The rule `compute_write_set` enforces** for `backend=Backend.CODEX`:

- `auth.json` resolves into a strict subdirectory of the codex home: grant that
  directory and `<home>/auth.lock`;
- otherwise, if it holds a refreshable ChatGPT login: refuse the dispatch with
  `ValueError` citing this section;
- otherwise (absent, or an API-key login, which never refreshes): no auth grant.

## Residuals

- The `<home>/tmp/arg0-*` alias dirs are shared with concurrent codex processes
  on the host.
- A granted credential dir lets an agent replace the credential. It could
  already read it, since `/` is readable.
- The sqlite state is per task, so orchestrator-sandboxed threads do not appear
  in an interactive `codex resume`.

## Re-measure

To be filled in by task 7003's final step.
