# OS Sandbox — Fleet Status

The single statement of where OS-level agent sandboxing stands on this fleet.
`ARCHITECTURE.md`, `README.md` and the `SandboxConfig` docstring cite this file
rather than restating it. Decisions (D1–D13) are those of
`plans/os-sandbox-worktree-containment-prd.md`.

## Status

**Enabled on every running factory target that declares a `sandbox:` block**,
for the sandboxed roles: those with `sandboxed=True` in
`orchestrator/src/orchestrator/agents/roles.py`, which today are implementer,
debugger, simple_task (D3), architect, reviewer_comprehensive and judge (task
3262). A running target with no block (Census lists
any) inherits the shipped `enabled: false` (see Standing exceptions) and
runs those roles unconfined.
Dispatch goes through
`orchestrator/src/orchestrator/workflow.py::_guard_sandbox`. The production
EACCES denials are recorded in `docs/sandbox-containment-probe-report.md` (γ4).

## Backend

**Landlock** is the supported fleet backend, and every factory target that
enables the sandbox pins `backend: landlock` explicitly. `auto` would take the
first available of landlock, bwrap and none
(`shared/src/shared/sandbox/backends.py::resolve_available_backend`),
so a host that lost landlock would drop to bwrap, under which Bun v1.3.13
segfaulted on kernel 6.17. bwrap is **legacy passthrough** (D10): it inherits
the write set through the backend-agnostic `writable_modules`/`writable_extras`
params, but gets no parity work and is not what the fleet runs.

## Architecture

- Landlock enforcement is **validated on x86_64 only**; the fleet host reports
  `uname -m` = `x86_64`. Both implementations hardcode syscall numbers 444–446
  and declare an x86_64 assumption, with no runtime architecture gate
  (`shared/src/shared/sandbox/landlock.py::SYS_landlock_create_ruleset`,
  `shared/src/shared/sandbox/landlock_exec.py`).
- 444–446 are the kernel's unified numbers, the same in `asm-generic/unistd.h`
  (aarch64, riscv64, …) and on i386, so the constants are probably not what a
  port must change; validation and an architecture gate are. x32, alpha and
  mips number them differently.

## Failure posture

Fail-closed on any host. If the landlock ABI probe fails (kernel older than
5.13, landlock absent from the active LSM list, …),
`orchestrator/src/orchestrator/agents/sandbox_dispatch.py::resolve_backend_or_refuse`
raises `SandboxUnavailable` and the sandboxed-role dispatch is **refused**
rather than run unconfined, with one escalation per backend-state change (D4).
`backend: none` is the explicit escape hatch. Reconciliation stage agents
resolve through the same shared function and refuse with
`RemediationSandboxUnavailable`
(`fused-memory/src/fused_memory/reconciliation/sandbox_guard.py::resolve_recon_sandbox_wrap`).

## What it does not cover (PRD §"Out of scope (explicit)")

- Writes only: the whole filesystem stays readable, and network is unscoped.
- The write scope is the whole worktree (D1). Tightening it to the plan's files
  was declined, not deferred: task 2916 (δ1) records why. On a docs-only
  task the roles that edit files (implementer, debugger, simple_task)
  additionally get the main checkout's `.git` plus its declared docs paths,
  so the hook-gated direct-main docs commit works without a steward fallback
  (PRD §Docs-only main grant). The read-only roles never get that grant.
- merger and steward are not confined.
- architect, reviewer and judge Bash is confined since task 3262, so a raw
  `sqlite3` write to `.taskmaster/tasks/tasks.db` from them fails read-only.

## Tool caches

- **The rule.** The write set never gains a row for a tool's home-directory
  cache (`~/.npm`, `~/.cargo`, `~/.gradle`, ...). The reasons are task 3686's
  (`docs/toolcall-xml-leak-sweep-2026-08-05/investigation.md` §"Decision (2)"):
  the grant reaches every sandboxed role, it inverts worktree containment, and
  a sandboxed write there is later read by unsandboxed processes on the host.
- **Harness redirect.**
  `orchestrator/src/orchestrator/agents/write_set.py::sandbox_tool_env`
  redirects each pure-cache env var under the dispatch's task root,
  `.task-meta/task-<id>/` (contract row 2b), for every sandboxed invocation. A
  pure-cache var relocates only content the tool re-fetches or re-derives on a
  miss, so the redirect changes cost, never what a tool builds. One visible
  effect: an `npx <pkg>` with no local install resolves the registry's current
  version into the fresh cache rather than whatever `~/.npm/_npx` held. It is
  the base layer of the agent env: `role_env_overrides` overrides it for every
  role, and the global `env_overrides` does too for implementer and debugger
  (`orchestrator/src/orchestrator/config.py::ENV_OVERRIDE_ROLES`); nothing
  else does. Being an env var, it also outranks every npmrc file, because npm
  reads `npm_config_*` before any npmrc. A project whose `.npmrc` sets
  `cache=` keeps that cache for its sandboxed roles only by also setting
  `npm_config_cache` in `role_env_overrides` for them.
  Today it covers `npm_config_cache`, at `<task root>/npm-cache`. The cache is
  cold once per task and warm across that task's re-dispatches.
  `orchestrator/src/orchestrator/task_meta_gc.py::TaskMetaGc` reclaims it
  together with the task root once the task is terminal and past
  `task_meta_gc.grace_days`; a large cache lengthens that sweep's per-root
  mtime walk. It is not the lane root, because a cold per-task worktree's lane
  root is never removed: `GitOps.cleanup_worktree` leaves it, and TaskMetaGc
  sweeps only `task-<id>` roots.
- **Project-owned.** A var that also relocates config, installed tools, data
  or a build's identity is never set by the harness. A project that needs one
  sets it in `role_env_overrides`, and in `verify_env` as well when build
  identity couples. Its `role_env_overrides` entry must name every sandboxed
  role (the `sandboxed=True` set in `roles.py`), since a role it misses writes
  the home-dir cache and fails read-only. Task 3262 grew that set; its
  follow-ups are know_live:613 (`GRADLE_USER_HOME` for architect, reviewer and
  judge) and stream_touch:776 (`CARGO_HOME` for reviewer_comprehensive and
  judge):
  - `CARGO_HOME`: reify keeps the agent and verify values in lockstep, because
    cargo's fingerprint embeds the registry source path. A harness default
    would dirty every registry dep in a `target/` shared with verify.
  - `GRADLE_USER_HOME`: know-live sets it. The dir also holds
    `gradle.properties` and `init.d`.
  - `CODE_INDEX_PATH`, `UV_TOOL_DIR`: reify's jcodemunch scripts redirect
    these. The index and the installed tools are what the tool reads.
- **Predating grants.** `~/.cache/uv` (row 7) and `~/.cache/tree-sitter`
  (row 8, task 3382) stay as they are.
- **Missing directories.** `ensure_sandbox_dirs` pre-creates every granted
  carve-out outside the sandbox, and both backends name a dropped grant. A
  redirect target needs neither: row 2b exists from `TaskArtifacts.init`, and
  the tool creates its own cache dir beneath it.

## Census

Measured 2026-12-05 21:40Z on the fleet host, from `DASHBOARD_KNOWN_PROJECT_ROOTS`
in the installed `dark-factory-dashboard.service` (12 roots, primary included),
cross-checked against the running `orchestrator-*` units.

| Project | Config lives in | Flipped by | Status |
|---|---|---|---|
| dark-factory | this repo: `dark-factory-orchestrator.yaml` | γ2 (task 2911) | landlock |
| dark-factory dashboard | this repo: `dashboard/orchestrator.yaml` | γ7 (task 2915) | landlock |
| reify | its own repo and registry | γ6a/γ6b (`reify:5332`, `reify:5333`) | landlock |
| autopilot-video | its own repo and registry | γ7a (`autopilot_video:649`) | landlock |
| know-live | its own repo and registry | γ7b (`know_live:592`) | landlock |
| pump-web-ui | its own repo and registry | γ7c (`pump_web_ui:16`) | landlock |
| solar-challenge | its own repo and registry | γ7d (`solar_challenge:95`) | landlock |
| solar-challenge-platform | its own repo and registry | γ7e (`solar_challenge_platform:164`) | landlock |
| stream-touch | its own repo and registry | pinned at onboarding (stream-touch commit `c5e41768`, 2026-10-21) | landlock |
| scoping-intake | its own repo and registry | gate 12857 (scoping-intake commit `60b0d492`, 2026-12-06) | landlock in config; live from the unit's next restart |

- **Dashboard row.** No unit runs `dashboard/orchestrator.yaml` as a project
  config, so its flip changed no running daemon; one that did would start confined.
- **scoping-intake row.** `orchestrator-scoping-intake.service` runs
  `/home/leo/src/scoping-intake/dark-factory-orchestrator.yaml`. Until
  2026-12-06 it declared no `sandbox:` block, and its `runs.db` held no
  `sandbox_applied` event across 1,792 sandboxed-role invocations. Leo ruled
  the block in (gate 12857, esc-12857-1 option A); scoping-intake commit
  `60b0d492` adds it. `sandbox` is restart-tier, so the unit stays unconfined
  until its next restart; the first `sandbox_applied` event confirms it.
- **New projects.** `/factory-init` writes `sandbox: {enabled: true, backend:
  landlock}` into every `dark-factory-orchestrator.yaml` it writes, as a
  required Stage 5 step, from the template in
  `skills/factory-init/references/config-templates.md`. So a newly onboarded
  project is confined from its first run, and gains its census row at the next
  re-measure (task 12975, after gate 12857).
- **Not factory targets.** autotrade and market-predictor carry a
  `dark-factory-orchestrator.yaml` with no `sandbox:` block, but no orchestrator
  unit runs either; mission-control carries no config. A root that gained a unit
  without adding the block would run its sandboxed roles unconfined.
- **solar-challenge path trap.** Its config is
  `/home/leo/src/solar-challenge/dark-factory-orchestrator.yaml`; "my-" survives
  only in the legacy unit name `orchestrator-my-solar-challenge.service`. The
  old `/home/leo/src/my-solar-challenge` directory was removed on 2026-10-13.

```bash
# Re-run the census, then see which roots have a running unit:
for p in $(grep -o 'DASHBOARD_KNOWN_PROJECT_ROOTS=[^"]*' ~/.config/systemd/user/dark-factory-dashboard.service | cut -d= -f2 | tr , ' '); do echo "== $p"; f="$p/dark-factory-orchestrator.yaml"; if [ -f "$f" ]; then grep -n -A2 '^sandbox:' "$f" || echo '  (config present, NO sandbox block)'; else echo '  (no dark-factory-orchestrator.yaml)'; fi; done
systemctl --user list-units 'orchestrator-*.service' --no-legend
```

## Standing exceptions

- The shipped default `orchestrator/src/orchestrator/defaults.yaml` stays
  `enabled: false` (D7): enablement is explicit per-project, restart-tier config.

## Enforcement

- `orchestrator/tests/test_sandbox_fleet_census.py` holds the in-repo half: both
  factory targets pinned, completeness over the repo's orchestrator configs, D7.
  It also pins the factory-init template's sandbox block
  (`orchestrator/tests/test_sandbox_fleet_census.py::test_factory_init_template_pins_landlock`).
- `orchestrator/tests/test_eval_corpus_sandbox.py` holds the eval inheritance
  (boundary row 28): corpus and shadow cells inherit the base config's sandbox,
  and their agents take their fixture project's `role_env_overrides`. It
  replaced D12, the eval runner's forced `enabled: false` (S1 μ, task 9849).
- Each sibling's own registry holds its row; nothing in this repo does.
- The §Tool caches redirect: `orchestrator/tests/test_write_set.py::TestSandboxToolEnv`
  (derivation, inside the task root and reclaimed with it by the task-meta GC,
  and that project-owned homes are absent),
  `orchestrator/tests/test_workflow_sandbox_events.py::TestInvokeRedirectsToolCaches`
  (delivery to sandboxed roles only, project override wins) and
  `orchestrator/tests/test_sandbox_enforcement_matrix.py` row 08c (real
  landlock: the redirect target is creatable, `~/.npm` stays read-only).
