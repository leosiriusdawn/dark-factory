# `~/.codex` writer audit for sandboxed codex roles

**Task**: 7003 (PRD `plans/os-sandbox-worktree-containment-prd.md`, §Write-set
contract). **Consumer**:
`orchestrator/src/orchestrator/agents/write_set.py::compute_write_set`
(`backend=Backend.CODEX`), `write_set.py::ensure_codex_home` and
`orchestrator/src/orchestrator/agents/codex_sandbox_env.py::codex_sandbox_env`,
`orchestrator/src/orchestrator/agents/invoke.py::_invoke_codex` and
`codex_sandbox_env.py::codex_read_only_cell`. This file is the single home of the codex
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

- `auth.json` resolves into `<home>/auth/` itself, the directory the migration
  above creates: grant that directory and `<home>/auth.lock`;
- otherwise, if it holds a refreshable ChatGPT login: refuse the dispatch with
  `ValueError` citing this section. That includes a link into any other
  subdirectory: `skills/`, `rules/` or `plugins/` are denied surfaces above,
  and granting one as the credential dir would make it writable;
- otherwise (absent, or an API-key login, which never refreshes): no auth grant.

## Read-only roles in a cell

Task 15129. A role that cannot write (Edit/Write or `*` denied, or an allowlist
naming neither) used to run codex's own `-s read-only` sandbox, which codex
implements with bwrap. That sandbox cannot nest in a landlock cell. Measured
2026-12-23 with codex-cli 0.177.4, in task 15129's landlock-sandboxed architect
session (a real orchestrator landlock cell):

- `bwrap --unshare-user --ro-bind / / true` and `codex sandbox -- git status`
  both fail with "bwrap: setting up uid map: Permission denied", rc 1:
  landlock denies every write under `/proc`, `/proc/self/uid_map` included.
  Granting `/proc` would not help: bwrap must also mount(2) in its new
  namespace, and Landlock refuses mount(2) and pivot_root(2) to every
  filesystem-restricted domain (kernel `landlock.rst`, "Current limitations").
- `codex sandbox --enable use_legacy_landlock -- git status` exits 101 with the
  panic "filesystem-restricted execution requires bubblewrap to isolate
  app-server sockets". codex has no read-only mode without a user namespace.
- `shared/src/shared/sandbox/landlock_exec.py --writable <tmpdir> -- git status
  --short`, run from the worktree, exits 0, and a `touch` in the worktree under
  the same cell is denied. A cell whose write set leaves out the worktree is
  therefore read-only on its own.

The rule (`invoke.py::_invoke_codex`): the sandbox backend is resolved once per
dispatch, and that one value picks the confinement and does the wrap.

- When an OS sandbox wraps the child (landlock or bwrap), every role runs
  `--dangerously-bypass-approvals-and-sandbox`. A role that cannot write is
  wrapped with no module grants, and its extras go through
  `codex_read_only_cell`, which drops the worktree root and every grant equal to
  or inside the worktree's common git dir. Everything else stays: the
  worktree's `.task` (codex's sqlite state, granted by the landlock builder
  itself), the meta and task roots, the markup journal, the codex-home rows,
  the caches, `/tmp` and `/dev`.
- When nothing wraps the child (no sandbox requested, or the fail-open `none`),
  a role that cannot write keeps `-s read-only`. A read-only role never runs the
  bypass without a confining wrap.

The in-repo proof is
`orchestrator/tests/test_invoke_codex_sandbox.py::test_a_read_only_codex_cell_runs_git_status_and_denies_worktree_writes`:
in a real landlock cell built from the production write set, `git status`
exits 0, a worktree write is denied and a `.task` write succeeds. The live
re-measure with a real model is operator gate 15150.

## Residuals

- The `<home>/tmp/arg0-*` alias dirs are shared with concurrent codex processes
  on the host: other tasks' sandboxed codex roles and the operator's interactive
  codex. A codex prepends its alias dir to `PATH`, so a sandboxed agent that
  replaces another process's `apply_patch` alias runs code in that process's
  context. Same class as the wholesale `/tmp` grant every sandboxed role
  already has; the containment PRD guards against incidents, not an
  adversarial agent.
- `<home>/sessions/` is a prompt surface too: `codex resume` loads a rollout
  back into a model's context, the class of the denied `rules/` and
  `AGENTS.md`. It is granted because denial emits an `error` item into the
  JSON stream (0.170.0). Whether it can be denied or relocated, as the sqlite
  state is, is unmeasured.
- A granted credential dir lets an agent replace the credential. It could
  already read it, since `/` is readable.
- The sqlite state is per task, so orchestrator-sandboxed threads do not appear
  in an interactive `codex resume`.
- `~/.codex/rules` still reaches every codex child. Under the bypass an allow
  prefix rule grants nothing a command lacks already, since every command runs
  under the cell's confinement alone. Gate 14742's `curl` escape is therefore
  moot. Forbid and prompt rules in the operator's `~/.codex` can still constrain
  a cell. They are not isolated, because a `CODEX_HOME` override drops the
  ChatGPT login (§Read-only roles in a cell; same class as the `config.toml`
  residual in `plans/live-shadow-eval-prd.md` decision 12).

## Re-measure

**2026-12-20, codex-cli 0.177.4, through the production functions.**
Execution context: a landlock-sandboxed implementer agent session (task 7003),
running a nested landlock inside it; loopback networking available. Fake
credentials only (`mkcred`-style JWTs with a non-empty fake signature), a local
token endpoint via `CODEX_REFRESH_TOKEN_URL_OVERRIDE`, a scratch `git init`
repo plus a linked worktree and a scratch home, all under the task worktree's
`.task/` (never `/tmp`, never the real `~/.codex`).

The chain, exactly as a dispatch builds it:

- `ws = compute_write_set(wt, task_id='7003', home=<scratch>, backend=Backend.CODEX)`;
  `ensure_sandbox_dirs(ws)` returned `[]`;
- `shared.sandbox.backends.build_wrapped_command('landlock', codex_exec_argv('gpt-5.5'), wt, [], writable_extras=ws.writable_paths())`;
- run in `wt` with `codex_sandbox_env(wt)` and `CODEX_HOME=<scratch>/.codex`.

| Run | Result |
|---|---|
| Positive (all codex rows) | no `failed to initialize in-process app-server client`, no `Failed to refresh token`, no `failed to migrate state DB`. 19 refresh POSTs; `auth/auth.json` holds the endpoint's latest rotated token (`rt-fake-rotated-19`, from `rt-fake-1`); the `auth.json -> auth/auth.json` symlink intact. All 7 DBs under `<wt>/.task/codex-sqlite`, none in the codex-home root. The only `Permission denied` lines are 4 × `failed to install system skills` (denied by design). `turn.failed` with a 401, as expected for a fake credential. |
| Negative control (i): auth rows filtered out of `writable_extras` | 51 refresh POSTs, 34 × `Failed to refresh token: Permission denied`, on-disk refresh token unchanged (`rt-fake-1`). The burn hazard of §Auth layout re-confirmed on 0.177.4. |
| Negative control (ii): regular-file ChatGPT `auth.json` | `compute_write_set` raised the auth-layout `ValueError` before any spawn. |

**Real-model acceptance** is gate task 14742, already filed and waiting on task
7003: it runs the codex architect eval cell through this exact chain with the
host's real (migrated, symlinked) ChatGPT login.
