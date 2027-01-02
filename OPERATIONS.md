# Operations

The operator's runbook for running Dark Factory day-to-day: starting and
stopping a project, watching a run, unblocking stuck work, merging, config
reload, model routing, fleet redeploy, nightly maintenance timers, and
troubleshooting.

This document assumes the factory is already installed and at least one
project has been onboarded. For first-time setup see [README.md](README.md)
and [SETUP.md](SETUP.md). For architecture background see
[ARCHITECTURE.md](ARCHITECTURE.md). For the task-metadata authoring
reference (deterministic task kinds, milestones, delivered-checks,
model pins, metadata vocabulary) see
[docs/task-authoring.md](docs/task-authoring.md) — this document only
covers the *operator* surface of those features (config knobs, dispatch
policy tables), not how to author them into a task.

---

## 1. The operating model

Dark Factory runs as a small set of long-lived processes plus a set of
Claude Code skills that a human drives interactively:

- **One orchestrator process per project**, normally a per-project systemd
  user unit (`orchestrator-<name>.service`). Each orchestrator owns its
  own scheduler, merge queue, and escalation server, and drives that one
  project's task tree end to end (plan → implement → verify → review →
  merge).
- **One shared fused-memory process** for the whole fleet — the unified
  memory + task-management backend (Graphiti temporal graph, Mem0 vector
  store, and the task database), consumed by every orchestrator, the
  dashboard, and every interactive Claude session.
- **One shared dashboard process** — a read-only web UI that polls every
  registered project's state (tasks, escalations, merge queue, costs,
  scheduler) and fused-memory's own state (memory, reconciliation).
- **Humans drive the loop via Claude Code skills**, not by calling MCP
  tools directly in the common case: `/prd` to author and queue work,
  `/orchestrate` to run and check status, `/escalation-watcher` to babysit
  a run, `/unblock` to fix a stuck task, `/review` to audit landed code.
  Skills are listed in full in [§2](#2-which-skill-when).

Work escalates up a three-level ladder, and *you* (or your standing
`/escalation-watcher` session) are the top of it:

```
L0  agent's own steward     → tries to resolve the issue itself, budget-capped
L1  escalation-watcher-auto → automated triage rotation (a Claude CLI subprocess
                              the orchestrator's watcher supervisor spawns on demand)
L2  human                   → you, or your long-running /escalation-watcher session
```

An issue a task's own steward can't resolve climbs to L1 (an automatic
triage rotation the orchestrator spawns for itself); if that can't resolve
it either — or if it's a category that's a human call by policy (design
concerns, risk judgments) — it climbs to L2. Some categories are **born at
L2** and skip the climb entirely — filed directly at level 2 because they
represent an infrastructure-level condition (e.g. a scheduler-level
capability check failing repeatedly) that should never wait behind
automated triage. See [§4](#4-watching-a-run) and [§5](#5-unblocking-work).

**Posture:** production operation is the long-running per-project systemd
unit (§3). The `/orchestrate` skill's direct `orchestrator run --config`
invocation is the *ad-hoc* path — first runs, debugging, one-off sessions —
not how a project should run once it's stable and unattended.

---

## 2. Which skill when

All operator-facing workflows are Claude Code skills, invoked as
`/<skill-name>` inside a Claude Code session. This is the core map: what
each does, and when to reach for it.

| Skill | Category | Invoke when | What it does |
|---|---|---|---|
| `/factory-init` | Setup | Onboarding a new or existing repo as an orchestrator target | Picks a project_id + free escalation port, writes the per-project config, registers the project with fused-memory, then routes to review or PRD authoring |
| `/review-briefing` | Setup | Creating or updating a project's review context | Captures durable truths a review can't infer from code alone — purpose, key scenarios, decisions, conventions, known gaps — that seed `/review` |
| `/prd` | Authoring | Writing a new PRD, or decomposing/queuing one into tasks | Author mode (conversational → committed PRD) or decompose mode (gates for a named consumer, an observable leaf signal, a verified substrate, cross-PRD seam ownership, design-first for high-stakes work, and premise validity) before tasks are queued |
| `/orchestrate` | Running | Running the orchestrator, checking status, resuming after a stop | Drives the concurrent plan→implement→verify→review→merge pipeline against a target project's config; also the entry point for checking status and stopping gracefully |
| `/merge-queue` | Running | Merging a task branch to main while the orchestrator might be running | submit→poll protocol against the merge queue MCP tools; falls back to a direct merge only if the escalation MCP is unreachable |
| `/escalation-watcher` | Monitoring / unblocking | Babysitting a running orchestrator | Long-running loop draining and triaging L2 escalations; spawns `/unblock` sessions or resolves categories directly per policy |
| `/recon-escalation-watcher` | Monitoring / unblocking | Babysitting fused-memory's reconciliation queue (port 8103) | Sole closer of `recon_integrity_issue` / `recon_failure` / `recon_stale_run` findings — a separate queue from the orchestrator's task-pipeline escalations |
| `/unblock` | Monitoring / unblocking | A specific task is blocked, stuck, or escalated | Gathers context, investigates in parallel, presents findings to you for a decision, then fixes/merges or resolves the escalation |
| `/spawn` | Monitoring / unblocking | Another skill needs a fresh interactive terminal | Opens a new terminal running the Claude CLI with a given prompt (e.g. escalation-watcher spawning `/unblock <task>` for a human) |
| `/review` | Quality | Post-orchestrator "does it actually work" check | Three-phase deep review: integration verification, architectural coherence, then triage findings into new tasks |
| `/reflect` | Quality | End of a session | Writes decisions, discoveries, and a session summary to fused-memory |
| `/study` | Quality | Before a hard discussion or design decision | Loads a deep, discussion-ready understanding of a specific piece of code |
| `/hotspot-survey` | Quality | Deciding what to refactor based on bug history | Multi-agent survey (~25-30 agents, 60-90 min) mining git/task/postmortem history for bug-cluster root causes, feeding `/prd` |
| `/census` | Quality | Sweeping for confusion sightings against the legibility codebook | Saturation-mines confusion sightings, updates the codebook, files remediation |
| `/review-all` | Quality | Deep, infrequent, human-attended review of a whole project against `docs/code-quality.md`; launched from the `Run /review-all on <project>` human-gate task, never unattended | Pins one tree, snapshots whole-repo metrics (report, not gate), refreshes stale instruments in delta mode and consumes the census, runs one seat per area plus cross-area seats against all fourteen heuristics with blinded skeptics, then synthesis, a critic, deliberation → program doc → `/prd` per stream (~40 seats, 5–8M tokens, 4–5 h machine on dark-factory) |
| `/do` | Other | You've just agreed on a direction and want it executed autonomously | Distills the conversation into a self-contained plan plus the fixed worktree → `/merge-queue` → `/reflect` execution recipe, run in a fresh context |
| `/warm` | Other | Ad-hoc interactive work that wants a pre-seeded worktree | Claims a copy-on-write warm worktree; falls back to a cold worktree if none is available |

**Internal-only — never type these yourself:** `escalation-watcher-auto`
(the L1 automated triage rotation the orchestrator spawns for itself),
`unblock-auto` (a read-only investigation sub-agent that produces a
risk-labelled fix proposal but mutates nothing), and `unblock-low-risk`
(the unattended counterpart to `/unblock`, launched only by the
escalation-watcher's AFK gate when a proposal is labelled `low` risk — see
[§4](#4-watching-a-run)). These exist as sub-agents other skills invoke,
not as things an operator runs directly.

**Wiring:** `scripts/setup-host.sh` installs the skills via two mechanisms
— flat `~/.claude/commands/*.md` symlinks for most, and whole-directory
`~/.claude/skills/<name>` symlinks for the four that carry their own
`references/`/`scripts/` (`factory-init`, `prd`, `hotspot-survey`, `review-all`). If a
slash command turns out to be missing (e.g. a skill added after your last
bootstrap), re-run the installer or symlink it by hand — see
[SETUP.md](SETUP.md) §"Skill wiring".

---

## 3. Running the factory

### Starting a project (production posture: systemd)

Each project's orchestrator runs as its own `orchestrator-<name>.service`
user unit:

```bash
systemctl --user status orchestrator-<name>.service
systemctl --user start  orchestrator-<name>.service
systemctl --user stop   orchestrator-<name>.service
journalctl --user -u orchestrator-<name>.service --since '1 min ago'
```

The unit's `ExecStart` is always an explicit
`orchestrator run --config <path-to-dark-factory-orchestrator.yaml>` —
**never a bare `orchestrator run`**. This is deliberate: `orchestrator run`
has no cwd auto-discovery and no default config. Running it without
`--config` or `ORCH_CONFIG_PATH` set is a hard, educational error, not a
convenience default — a past incident had an orchestrator run 12 hours
against the wrong project and lose work, hence the guard.

**Cold-start hazard:** an orchestrator started against a task tree with
*zero* `pending` tasks logs an idle banner and sits in "run-until-stopped"
mode waiting for work — it does not crash. But if the unit is freshly
created and something else (a missing dependency, a config error) makes it
actually exit, and the unit is `enabled` with the watchdog probing it, you
get a 60-second crash-loop. **Create + enable + start the unit only after
the project already has ≥1 `pending` task** (a `/prd` batch landed, or
`/review` filed work) — confirm with `orchestrator status --config <path>`
first. If you must install the unit earlier, leave it `disabled` until
tasks exist; the watchdog skips disabled units.

### Ad-hoc / one-off runs

For a first run, a debugging session, or work you want to watch directly
in a foreground terminal, use the `/orchestrate` skill or invoke the CLI
directly:

```bash
cd <dark-factory-repo>
uv run --project orchestrator orchestrator run --config /path/to/target/dark-factory-orchestrator.yaml [--prd <prd.md>]
```

This is the ad-hoc path, not the recommended steady-state posture — once a
project is stable and you want it running unattended, move it to the
systemd unit above.

### Checking status

```bash
cd <dark-factory-repo>
uv run --project orchestrator orchestrator status --config /path/to/target/dark-factory-orchestrator.yaml
```

Prints each task's status and title (`No tasks found.` if the tree is
empty). This does not require a running orchestrator process — it reads
the task tree directly. For status of a *running* orchestrator's live
state, prefer the fused-memory/escalation MCP reads in [§4](#4-watching-a-run)
or the dashboard.

### Inspecting a unit's live environment

Do not read `/proc/<pid>/environ` of the `systemd --user` manager, the pid
`systemctl show -p MainPID --value user@$(id -u).service` names. It is the
wrong place to look, twice over:

- Whether the read is permitted at all depends on the manager's capability
  state. Measured: `Permission denied` on 2026-09-27, while the manager's
  `CapPrm` held `CAP_WAKE_ALARM`, which a normal shell lacks; readable on
  2026-11-14, after a re-exec had dropped it.
- When it is readable, it holds the manager's own exec-time environment, not
  the block the manager hands units. On 2026-11-14 its `PATH` lacked
  `~/.local/bin`, while the unit block's `PATH` began with it.

Inside an agent sandbox any `/proc/<pid>/environ` read may also be denied: on
2026-11-14 a dispatched agent got `EACCES` on the orchestrator unit's own
MainPID.

A unit's environment has three layers. `Environment=` overrides the manager
block, and an `EnvironmentFile=` overrides `Environment=`. To eyeball them:

- the manager's block now, which a restart inherits:
  `systemctl --user show-environment`;
- the unit's overlay:
  `systemctl --user show <unit> -p Environment -p EnvironmentFiles`. It
  space-joins the assignments, so a value containing a space cannot be split
  back out;
- the running process:
  `tr '\0' '\n' < /proc/$(systemctl --user show <unit> -p MainPID --value)/environ`.
  It is readable at the same uid for a service holding no capabilities.

One command reads all three and compares them:

<!-- unit-environment-recipe:begin
     EXECUTED verbatim by tests/scripts/test_systemd_unit_environment.py against a fake busctl; edit the command and that guard runs the new one. -->
- **Unit environment, layer by layer**: `cd "$(git rev-parse --show-toplevel)" && python3 scripts/systemd_unit_environment.py orchestrator-dark-factory.service`
<!-- unit-environment-recipe:end -->

Substitute any `--user` service unit, and add `--var NAME` (repeatable;
default `PATH`). It asks systemd over `busctl --user --json=short`, so no value
is split back out of space-joined text, and it needs only the system
`python3`. Per variable it prints the manager value, the unit's value, the
value a restart would give, the live value, and a verdict:

| Verdict | Meaning | Action |
|---|---|---|
| `MATCHES` | The running process has the value a restart would give | None; the environment is not the problem |
| `DRIFTED` | The running process predates the current value | Restart the unit |
| `NOT_RUNNING` | `MainPID` is 0: stopped, or an idle oneshot | None; the next start gets the restart value |
| `UNREADABLE` | The process's environ could not be read, or read empty; the report names the path, and the errno for a failed read | `EACCES`: re-run outside the sandbox, as the unit's uid. `ENOENT`: the process exited mid-read, so re-run. Read empty: the process was mid-exec, just (re)started, so re-run |
| `INDETERMINATE` | The unit has `EnvironmentFile=`, `PassEnvironment=` or `UnsetEnvironment=`, whose effect is not visible over D-Bus; the report names them | Read the named inputs by hand; the live value is still reported |
| `SET_AT_SPAWN` | systemd sets the variable anew each time it spawns the process, as it does `INVOCATION_ID`, `JOURNAL_STREAM`, `NOTIFY_SOCKET` and `LISTEN_FDS` (systemd.exec(5), "Environment Variables in Spawned Processes"), and the unit's `Environment=` does not set it | None; it is not configuration, and a restart replaces it |

Exit codes: `0`, report printed; `3`, nothing read (busctl missing, failing,
timed out or malformed, or the unit not loaded), with the reason on stderr and
nothing on stdout; `4`, report printed but the live layer unreadable.

A later `show-environment`, or an interactive `which`, cannot refute a unit's
`ENOENT`: a running unit keeps its exec-time environment until it restarts.
That is how `fused-memory.service` stayed degraded from 08:59 to 18:22 on
2026-08-18. `DRIFTED` is that condition, and restarting the unit is the fix.

The live layer is an exec-time snapshot. A change a process makes to its own
environment afterwards, such as a `load_dotenv()`, never appears in
`/proc/<pid>/environ`.

The orchestrator units are immune to the manager's `PATH`: they pin
`Environment=PATH=` (`scripts/orchestrator-dark-factory.service`). The
host-side fix for every other unit is the untracked
`~/.config/environment.d/995-user-path.conf`, whose own header gives the
`995-` ordering rationale.

### Reading the flake ledger

```bash
cd <dark-factory-repo>
uv run --project orchestrator orchestrator flake-ledger --config /path/to/target/dark-factory-orchestrator.yaml
```

Prints three things: **open flake debt** (each suppressed test with its
owning task id and how long the debt has been open), **per-test recurrence
chains** (how many times a test has been re-suppressed, and when and by
which commit it was last resolved), and **three health counters** — gate
blind, non-convergence, and systemic. It also reads each open debt row's
owner status live from fused-memory when it can; when it cannot, it still
prints the whole ledger and says `owner liveness: READ FAILED`. Like
`orchestrator status`, it needs no running orchestrator.

Gate blind and systemic are printed per call site, one block for each
`FlakeCallSite` member and for any other spelling stored in the ledger; a
call site that has never written a row says `no rows ever written from this
call site`, which is not the same as having no rows in the window, and
non-convergence stays ledger-wide. At `merge_gate` and `main_probe` the
gate-blind status reads `not applicable (<reason>)` in two cases, as the
isolated rerun picks its commands:
- The project registers modules and none of their `test_command`s has a
  pytest clause the isolated rerun can scope. The root `test_command` is then
  not consulted, even if it is a pytest run. The rerun scopes the first pytest
  clause and drops any clauses chained after it, so a module like
  `uv run --directory sub pytest tests/ && ... ruff check` is reachable.
- The project registers no module and its root `test_command` is not one
  pytest run from the worktree root (reify's `./scripts/verify.sh ...` is
  such a command).

The isolated rerun then has nothing it can rerun, so every verdict there is
unconfirmable by construction. The rate is still shown.

It is strictly read-only: it opens no debt, files no task, resolves
nothing and escalates nothing. It will not create a ledger DB for a
project that has none, and it will not add the flake tables to a
`runs.db` that lacks them — it prints `NO LEDGER` / `NO FLAKE TABLES`
and exits 0 instead. On a ledger that predates the due list or the won't-fix acceptance table, its first read adds those empty tables (`flake_debt_due`, `flake_debt_acceptance`), as every ledger entry point does. It also adds the `owner_assigned_at` column to an older `flake_debt`, NULL on every existing row.

**The due list and `filing pending`.** A suppressed test no longer gets its de-flake task during the merge. The merge writes the test's occurrence row and one item on the ledger's due list (`flake_debt_due`, in the same `runs.db`) in one local transaction, and the orchestrator's `flake-debt-drain` background service files the owner afterwards, every 30 seconds, through the same `open_debt` rule as before. Beside it, the `flake-debt-resolution` service closes, hourly, the cycle of every open row whose owner reads back done (see `OWNER DONE` below). Until that filing completes, an open debt row with no owner and an item on the due list reads `filing pending since <time>` (its oldest item's enqueue time): expected, and normally gone within a minute. An ownerless row with no item still reads `*** NO OWNER (invariant breach) ***`. The `due list:` line gives the list's size and the age of its oldest item, and says `PAST THE 30-MINUTE BOUND` once that item has waited longer. A failed filing is retried after 5 minutes, then 10, 20, 40, and hourly after that; nothing is dropped, and nothing caps how many de-flake tasks a burst files. A suppression at a merge sha that does not contain a finished de-flake task's fix closes that task's cycle without a regression escalation.

**Owner markers.** A stored owner is only a pointer, so the report reads every open row's owner live and marks the row when no live task owns the test. Each marker is a §5.9 breach, and the non-convergence line counts them as `owner_done=` and `owner_closed=`.

- `OWNER DONE, DEBT CYCLE NOT CLOSED`: the de-flake task finished, but the ledger has not closed its cycle yet. The orchestrator's `flake-debt-resolution` background service closes such cycles hourly, as does the test's next suppression. Each pass writes one `flake_debt_resolution_pass` event (`examined`, `resolved`, `owner_unreadable`, `stop`), an empty pass included, so an hour with no event means the service is not running. A pass reads at most 50 owned rows, resuming where the last pass stopped, so a larger backlog takes more than one pass. It stops at the first owner it cannot read, so `owner_unreadable` is 0 or 1, never a count, and `stop` is then `task_client_failed`; `stop` is `ledger_unreadable` when `runs.db` could not be read, which is not an empty backlog. The first pass runs an hour after the orchestrator starts, and the resume point lives in memory, so a restart starts the walk again from the first row. A marker that survives a pass that reached its row means `get_task` kept failing, and the orchestrator log's `could not read owner` warning says why.
- `OWNER CANCELLED OR GONE`: the next suppression files a replacement. If a human cancelled the owner under a won't-fix ruling, record that ruling so the row reads `ACCEPTED` instead (see *Recording a won't-fix acceptance* below).
- `owner=N (cancelled) ACCEPTED won't-fix: <ruling> (accepted <time>)`, or `(gone)` for an owner the read did not find: a cancelled or gone owner whose won't-fix ruling was recorded for this cycle and owner. The row is still open, but it carries no `OVER-AGE` marker and is counted as `accepted=`, not as `owner_closed=` or `over_age=`. A row reads `ACCEPTED` only from a live owner read that finds the owner still cancelled or gone; when the owners are not read, or the read fails, it renders as before.
- `(deferred: half-filed, or held by its deferral)` is a note, not a breach. A half-filed owner is released by the next suppression or drain attempt; a held one was parked on purpose (any `metadata.deferral` other than `planning`) and still owns the test.
- `owner liveness: READ FAILED`: no row carries a marker because nothing could be read, not because the owners are healthy, and both counts read `n/a`.

**The drain's escalation.** When any item has waited on the due list for more than 30 minutes, the drain opens one level-1 `infra_issue` escalation (task id `__flake_debt_due_stale__`, role `orchestrator-flake-debt-drain`) naming how many items are stale, the oldest, its test and its last error, amends it as that changes, and resolves it itself once no item is stale. The usual cause is fused-memory being unreachable (`last_error` reads `task_client_failed`): restore fused-memory and the drain catches up on its own; nothing needs re-filing. A `no_owner` that persists means the task store refused the filing (the orchestrator log carries its reply), which the drain cannot cure: escalate to the operator, since `orchestrator flake-ledger` is read-only and cannot set an owner. `ancestry_unreadable` means the drain could not tell whether the observation's merge sha contains the finished de-flake task's fix (`git merge-base --is-ancestor` failed, for example because the sha is gone); `owner_deferred` means a filed task is still parked by its own planning filing, whose `commit_planning` has not landed; an owner held by any other deferral settles its item. If you resolve the escalation while items are still stale, the drain does not re-open it for those items; it opens a new one only for items that become stale later.

**The health sweep's escalations.** The report escalates nothing; the orchestrator's `flake-ledger-health` background service does, from the same counters. It wakes every minute and runs a pass once `flake_ledger.health_sweep_interval_secs` (default 900, 15 minutes) has passed since its last one. Each pass files born-at-L2 `critical` records under role `orchestrator-flake-ledger-health`, each with a task id beginning `flake-ledger-`, in exactly three categories. An individual suppression never escalates.

- `flake_ledger_gate_blind`: at one call site, the unconfirmable share of its flake verdicts over the last `gate_blind_window_hours` (168) is above `gate_blind_rate_threshold` (0.25), with at least `gate_blind_min_observations` (8) verdicts. Call sites are never summed. One record per call site per window, so a site that stays blind files again in the next window. A call site the report shows as `not applicable` files nothing, whatever its rate.
- `flake_ledger_systemic`: at one call site, at least `systemic_distinct_tests` (4) distinct tests suppressed or cleared inside `systemic_window_minutes` (60). The distinct count is the whole predicate, so one test suppressed six times is not systemic. The record quotes the peak CPU PSI recorded on that window's rows, or `n/a (not measured)`: look at the host, not the suite. This class reads only the last systemic window plus one sweep interval, so an old escalated spike cannot hide a new one. One record per call site per episode.
- `flake_ledger_non_convergence`: an open debt row older than `debt_age_escalate_days` (3) days, where the age is the current owner's tenure, measured from the ledger's owner assignment (`flake_debt.owner_assigned_at`). A row with no recorded assignment (unowned, or its owner claimed before the column existed) ages from its cycle's `opened_at` instead. The report's `age=`, its `OVER-AGE` marker and the `over_age=`/`oldest=` counts use the same age. The record says which stamp its age runs from and names both. Before filing, the sweep re-reads the row and its owner's live status. An owner that reads done gets its cycle closed instead and is never escalated; if that close fails, the pass treats the owner as one it cannot read. The detail names the owner's liveness and the origin (call site, trigger, command) read from the owner's metadata. An ownerless row still on the due list is the drain's escalation, not this one, and a row whose won't-fix acceptance holds is skipped without a live re-read. One record per debt row per cycle and owner; a record filed before task 13174 covers the owner its evidence names. A pass skips rows a record already covers and re-reads at most 50 not-yet-escalated rows; the rest are reached on later passes. The first owner it cannot read stops this class for that pass; the other two classes have already run. A test that re-enters debt after a resolution is reported at once as `regressed_after_resolution`, by the drain; the sweep does not re-fire it.

**Recording a won't-fix acceptance.** When a human cancels a de-flake owner as won't-fix, the row stays open and the age backstop would file `flake_ledger_non_convergence` for it on every new cycle. Record the ruling instead:

```bash
uv run --project orchestrator orchestrator flake-ledger-accept 'orchestrator/tests/test_x.py::test_a' \
    --ruling 'Leo 2026-11-28, item 731' --config /path/to/target/dark-factory-orchestrator.yaml
```

Quote the TEST_ID exactly as `orchestrator flake-ledger` prints it, and cite who ruled, when and the item in `--ruling`. The command reads the owner live and refuses, exiting 1 and writing nothing, when the row is not open, has no owner, its owner reads live, deferred or done, the owner cannot be read, or the ruling is blank. It writes the ledger only (`flake_debt_acceptance` in `runs.db`), never task status. The acceptance covers that cycle and that owner only. A recurrence of the test makes the ledger file a replacement owner, so the acceptance stops covering the row and the row is a backstop candidate again. The row keeps its cycle, but its age restarts with the replacement owner: until that owner has itself held the row for `debt_age_escalate_days`, the report shows the owner's age and no `OVER-AGE`, and the sweep files nothing. After that, the next pass files a record naming the replacement owner, even in a cycle that alarmed before, and further passes dedupe it while that owner holds the row. Watch such a row in `orchestrator flake-ledger`. If that owner is cancelled under a new ruling too, run the command again. The non-convergence line counts accepted rows as `accepted=`.

Resolving a record does not make the next pass re-file it: a resolved record still covers its window, or its debt cycle. All eight `flake_ledger.*` knobs come back `applied` from `reload_config` and take effect at the next pass, the `enabled` kill switch included. `debt_age_escalate_days` and the gate-blind thresholds are provisional and are re-derived after about 30 days live (`plans/flake-ledger-prd.md` §5.6, §11). The report prints its counters against the `flake_ledger` thresholds of the config it is given, the ones the sweep acts on, so the two agree about what is over threshold.

**Read the header line before the counters.** A report only measures
anything when the ledger was actually readable. If the header says
`NO LEDGER`, `NO FLAKE TABLES`, or `LEDGER UNREADABLE` (a corrupt,
truncated, or locked `runs.db`), every counter below it reads
`status: not measured` and none of the numbers are a reading — that is
a broken or absent ledger to go fix, not a clean bill of health. A
`WARNING: … TRUNCATED` line means the opposite problem: the window held
more occurrences than one read returns, so the counters cover a partial
window.

### The PTODO liveness sweep (reify)

A project that ships `crates/reify-audit` (reify) turns on the `ptodo-liveness-sweep` background service with `ptodo_liveness_sweep_enabled: true` in its own `dark-factory-orchestrator.yaml`. It is off by default and restart-only: a hot reload neither starts nor stops it. Every `ptodo_liveness_sweep_interval_secs` (default 21600, 6 h; the first pass runs one interval after start) it runs `nice -n 5 target/release/reify-audit --project-root <project_root> --pattern PTODO --require-tasks-db` in the project's main checkout, bounded at 30 minutes. An existing binary is used as it is, never rebuilt; an absent one is first built with `nice -n 5 cargo build --release -p reify-audit`, bounded at 45 minutes. Each pass logs one INFO line to grep for: `ptodo-liveness-sweep: reify-audit exit=… outcome=… findings=… db_dependent=… new=… -> …`. A vacuous pass logs `findings=unknown db_dependent=unknown new=unknown -> vacuous (<reason>), nothing filed`, and `-> nothing new` appears only on a pass whose reify-audit run completed. The sweep keeps the task-DB-dependent PTodo findings, which is every kind except the ratchet's structural `untracked`, `malformed-cite`, `phantom-tracking` and `bare-ignore`. For those no open task already carries, it files at most one healing task per pass, grouped by file with a fix rubric. Each healing task records its findings' fingerprints in `metadata.ptodo_fingerprints`, and the dedupe compares only against open carriers, so closing a healing task forgets its fingerprints and a finding that is still live is filed again on the next pass. One healing task carries at most about 32 KB of fingerprints, so `find_tasks_by_metadata` never elides its set; a larger batch is filed across consecutive passes. A pass that cannot read every open carrier's set (a failed lookup, or an elided or malformed set) files nothing. The sweep never edits the tree, and never cancels, blocks or halts anything.

**The sweep's escalation.** A run that proves nothing files no task. It opens one level-1 `infra_issue` escalation instead (task id `__ptodo_liveness_sweep__`, role `orchestrator-ptodo-liveness-sweep`), quoting reify-audit's first stderr line and its stderr tail. That covers exit 255 (`--require-tasks-db` could not use the task DB at the path the quoted line names), exit 125 or any other exit with no findings array, a findings array with an entry that is not reify's `Finding` shape, a timeout, a failed or overrun build, and a missing binary with no crate to build it from. The record is amended while the failure persists and resolved by the next completed run. The current known cause of exit 125 is reify task 10211: fused-memory rejects reify-audit's `get_tasks(with_subtasks=true)`, so until it lands every run is vacuous and this record stays open. A completed run whose new findings were not filed, because the open carriers could not be read or `submit_task` did not yield a new task, holds a second record open on the same task id with role `orchestrator-ptodo-liveness-sweep-filing`, naming the read error or the refusal. It is amended while that persists and resolved by the next completed run that files what is new or finds nothing new. Both records restate a persisting failure with `RepeatScope.ROLE_LATEST`, so an unchanged restatement adds no amendment even after a steward amends. With no escalation queue wired, either failure is a WARNING in the orchestrator log.

### The offline lane's red path

What the offline lane does with a red test, from the pass that sees it to
the fix task and its escalation, is specified in
`plans/offline-lane-red-path-prd.md`; this subsection is only where to look.

**Where a pass is recorded.** Every pass writes
`data/orchestrator/offline-lane/<command-slug>/<YYYYmmddTHHMMSS-head6>/record.json`
(the slug is the command name lower-cased with runs of other characters
turned into `-`; the legacy legs use `legacy_numeric` and `legacy_infra`),
next to the per-phase `detect.log`, `confirm.log` and `*.junit.xml`.
`record.json` names the command, leg, head, pass id, the `detect` and
`confirm` run blocks (`null` for a phase that did not run), the `outcome`,
and `effect`: `tests_counted`, `episodes_started`,
`episodes_extended`, `episodes_ended`, `threshold_reached`, `stale_heads`,
`no_decision`, `tasks_filed`, `escalations_raised`, `debts_offered` (the tests
this pass put on the flake ledger's due list, each with its trigger, `cleared`
or `recovered`, and the head of its evidence), `debts_undecided` (the cleared
tests it did not offer because their covering fix task's status could not be
read; the orchestrator log names each at ERROR) and `debts_starved` (the cleared
or recovered tests it did not offer because every run they failed in was a
test-harness timeout in a window the lane was starved of CPU; each run block's
`pressure` holds that window's reading, and the log names each test at INFO;
`plans/offline-lane-red-path-prd.md` D6, amended by task 12679). `effect` is `null` while
a pass is still running, and stays `null` if the pass was cut short (it is
written after the engine observes).

**Where a held red is remembered.** `data/orchestrator/guards/offline_lane_episodes.json`
holds one record per command, with one `episodes[]` element per failing
test. A red held at 1 of 2 looks like an element with one entry in
`counted_passes`, `covering_task_id: null`, `filed_at: null` and
`ended_at: null`. Once the test has been reproduced on enough counted
passes, the same element has `covering_task_id` and `filed_at` set; a
cleared test gets `ended_at`. A filing that could not be made is kept as
`filing_due: true` (with `filing_failure`) and retried at the start of every
pass as well as on the poll tick.

**The three knobs**, all under `git:` and all hot-reloadable with
`mcp__escalation__reload_config` (read `applied` in the reply):

- `git.offline_lane_persist_passes` (2): spaced counted passes a test must be
  reproduced on before one fix task is filed for it. `1` restores filing on
  the first reproduced pass.
- `git.offline_lane_recheck_secs` (1800): the least spacing between two counted
  passes, and how long a held red waits before the lane re-runs the command
  (that recheck applies to generic commands only; the legacy numeric and infra
  legs do not recheck); also how long a filing may stay due before it is
  escalated.
- `git.offline_lane_red_unlanded_hours` (24): how long a held episode may go
  unextended before it expires, and how long after a fix task was filed a
  still-red test counts as unlanded.

**A run that hangs.** Every detect and confirm run is bounded by
`git.offline_lane_run_timeout_secs` (28800, 8 h; hot-reloadable like the knobs
above, read when each run starts). A run past it has its whole process group
killed, and so does every other process group still at work under the run's
working directory: a child that started its own session (as
`verify-cache-audit`'s per-module pytest runs do) escapes the group kill, so
the lane finds it by path. A group killed that way gets one WARNING naming
its processes. The journal then carries one WARNING:
`offline-lane: <command> <phase> run head=<head> timed out after <N>s; its process group was killed`.
If a group outlives its SIGKILL, an ERROR names each pgid and its
`reap_process_groups` outcome, and the WARNING ends `not every process it
left could be killed` instead. A child that started its own session and works
outside the run's directory is not found.
Its run block in `record.json` says `ended_by: timeout`, and the pass outcome
is unconfirmable with reason `detect_timed_out` or `confirm_timed_out`
(`orchestrator/src/orchestrator/offline_lane_confirm.py::UnconfirmableReason`),
so a held hang counts against the command's `::unconfirmable` pseudo-test, never
against the tests its partial output named. That holds even when the cut-off
shell exits 0, as one that traps SIGTERM can: the pass reads a cut-off
detection as red, whatever its exit code. The next command in the pass
still runs.

**A run that gives no verdict.** A generic command's detect that exits 77
(`shared/src/shared/lane_probe.py::NO_VERDICT_EXIT_STATUS`) on its own, naming
no test and reporting no per-test outcome, is a pass that saw nothing: no
outage probe, no confirm, no ledger row. Held episodes are neither counted nor
ended, and the command's last green head does not move. The journal's sub-run
line says `status=NO_VERDICT`. The lane tells only a generic detect that it
reads 77, by setting `DF_LANE_READS_NO_VERDICT=1` in its environment, and a
command exits 77 only when told, so a command and an older lane never
disagree. Any other run exiting 77 is an ordinary red. `merge-schedule-replay`
exits 77 whenever it did not run (the mode, the daily cap, no replayable move,
a digest mismatch) or ran no test, so a capped or gated recheck never clears
a held red. It does not file it either: a no-verdict recheck still uses up
its head's one recheck (D12), so on an idle main the held red waits for the
next head's pass, or expires unfiled `red_unlanded_hours` after its last
counted pass. `verify-cache-observe` exits 77 while its retry bound holds
("Stage 1: a failure of the machinery never changes a verdict").

**Escalations.** The lane files them as role `orchestrator-offline-lane`,
level 1, against a per-command sentinel task id `__offline_lane__<command-slug>`
(look them up with `mcp__escalation__get_task_escalations`). Category
`dependency_discovered` means a fix task has not landed its fix
`red_unlanded_hours` after it was filed; the detail names the task, its live
status and the record directories. Category `infra_issue` is one of three records the lane keeps for itself.
The stuck-write record means a fix-task filing has stayed due for
`recheck_secs` and every retry failed; the detail carries the reason. The lane
resolves that record itself once no filing is due. The outage and broken-probe
records are described under *Outages* below.

**Retention.** Pass directories older than 60 days are pruned, except those an
episode (live or ended) still counts. At the lane's measured ~3.5 MB a day that
is about 210 MB. Entries in the episode store expire
after 14 days without a write.

#### Outages and the flake ledger

**Outages.** A command may declare `outage_probe`; dark-factory's `qdrant-integration` runs `python scripts/lane_dependency_probe.py` in `fused-memory/`. After a red detection run the lane runs the probe once, at normal priority, bounded by `outage_probe_timeout_secs` (180). If it exits 0 the red goes on to the confirm as usual. If it exits 75 with a first stdout line `<dependency>: <reason>`, the pass is an outage: no confirm, no fix task and no ledger row, and each held episode gets `had_outage_pass: true`. The lane then opens one `infra_issue` level-1 escalation on the command's sentinel, naming the dependency and the pass directory, and amends it only when the probe's answer changes. While the command's `last_probe_result` reads `outage`, the lane re-runs the probe alone every `recheck_secs` on its idle poll, and held reds are not rechecked. When the probe exits 0, the lane resolves its own record and any level-2 whose only member it is (a level-2 with other members is amended instead), then runs the command again. The lane also closes the outage record when the probe turns broken, or when the probe or the command is removed or disabled. You do not need to close it. If you resolve it while the dependency is still down, the lane opens nothing until the next red pass whose probe fails. Any other probe result is a broken probe: another exit code, 75 with no line, a crash, or the timeout. The red is then handled as if no probe were declared, and a second `infra_issue` record says the probe is broken until a probe next exits 0, or 75 with a name. To run the probe by hand: `cd fused-memory && python scripts/lane_dependency_probe.py; echo $?`. Name dependencies (`qdrant falkordb embedder chat-model claude-proxy write-triage-judge`) to check only those; a lasting outage of the write-triage judge's route (the ChatGPT-plan proxy) is reported as `write-triage-judge`. Exit 75 means "this dependency is not usable", and the printed line names it. Any other non-zero exit is a defect in the probe. The command's record in `offline_lane_episodes.json` carries `last_probe_result` (the probe object), `last_probe_at`, `outage_escalation_id` and `probe_broken_escalation_id`.

**The flake ledger.** The lane's rows are read by call site with `orchestrator flake-ledger` (see *Reading the flake ledger*), listed under `offline_lane`, apart from the merge gate's; the de-flake task a lane debt opened is found by its metadata (`flake_debt_call_site: offline_lane`, `flake_debt_trigger: cleared` or `recovered`, `flake_debt_command: <command>`), for example with `find_tasks_by_metadata`. Every non-outage red pass writes one row per test it examined, at the pass's head and start. A cleared test, or a held red that failed and passed at one head with no fix task filed, owes flake debt, and the ledger's drain files its de-flake task; a cleared test that an open or deferred fix task covers owes none. When a fix task is filed for a test that owes debt, its details name the live de-flake owner under `Live de-flake owners:`.

### Reading the verify artefact archive (`data/verify-logs/<task_id>/`)

**A non-empty directory no longer means the task had a verify failure.**
Red verifies archive their per-leg `attempt-N[.<module>].<label>-<ts>.log`
output and an `attempt-N[.<module>].summary-<ts>.json` beside it; GREEN and
red alike archive `attempt-N.plan-<ts>.json` (the scope decision — which
legs ran full-suite rather than file-scoped, and why) and a gzipped
`attempt-N[.<module>].junit-<ts>.xml.gz` per-test report: every task verify
with an attempt id archives one (task 11794), and so does every merge verify
under `merge_verify_breadth: full`.
The greens are deliberate: a failures-only corpus answers questions about
cost and scope with a red-conditioned sample.

Three things a census must not assume:

- **Merge junit exists only under `merge_verify_breadth: full`.** That is the
  shipped default (`orchestrator/src/orchestrator/defaults.yaml`). A project
  that opts down to `scoped` archives plans and logs but no merge junit.
- **The stem joins per-ATTEMPT, not per-module.** Merge verifies carry no
  attempt id, so their files stem at `attempt-1`. Logs and junit carry a
  `.<module>` infix; the plan does not — under per-module fan-out one plan
  sits against N junit reports.
- **Several merge-path callers archive nothing at all**, because they pass
  no `archive_root`: the pre-existing-main baseline probe, the shadow/drift
  runners, the unscoped type-check gate, the workflow pre-merge re-verify
  (it runs only when `pre_merge_reverify` is rolled back on),
  and the flake gate's isolated re-run
  (`verify.py::confirm_isolated_rerun_verdict`) — so a module's archived
  report is always the leg's own, never the re-run's. `archive_root is None`
  is the whole rule — absence from this tree is not evidence a verify did
  not run.

Retention is one policy for the whole tree: `.log`, `.json` and `.gz` are
deleted past 30 days, then oldest-first until the tree is under 500MB
(`verify.py::_prune_archive`). `flaky-ledger.jsonl` sits one level up, in
`data/verify-logs/` itself, and is deliberately outside that sweep.

**A review checkpoint's Phase 1 keeps its logs in the same tree**, at
`review-phase1/<stamp>-<sha12>/<module>/<leg>.run-<n>.log`
(`orchestrator/src/orchestrator/leg_logs.py::LegLogs`), where `<sha12>` is the
commit it measured and `<module>` is `__global__` for the project-wide commands.
Green and red legs alike get one file per run, so a retry never overwrites the
run it repeats. Each file is streamed while its leg runs, so the log of a leg
killed at its command timeout stops where the leg died. These directories hold no
plan, summary or junit, and the retention above covers them.

**A `review-phase1` escalation means a red Phase 1 that no reviewer verdict
reported**
(`orchestrator/src/orchestrator/review_phase1_escalation.py::file_unheard_phase1`):
the deep reviewer hit a cap or left no findings list, the review was skipped because
every account was capped, or it ended in an error. There is one open level-1 record
per project. A later such Phase 1 refreshes it in place, so it always describes the
newest one. Its detail names the commit, the log directory above, the failing output
and why there was no verdict. Triage the failure as a possible red on main: file or confirm a fix task,
or resolve the record naming the flake or environment cause.

When the reviewer ran, its saved report (`review.reports_dir`, file
`review-<review_id>.json`) keeps the same evidence after a refresh, in
`reviewer_failure`, `reviewer_session_id`, `phase1_log_dir` and
`phase1_failure_report`; a review skipped for capped accounts or ended by an
error saves none. Tasks the reviewer filed or amended before it stopped are not
listed in that report. Find them by the review's id:
`find_tasks_by_metadata(project_root="<project_root>", key="review_id", value="<review_id>")`.

### The per-test outcome store (`data/orchestrator/verify_outcomes.db`)

Every test a recorded verify leg ran, kept past the verify-logs junit
archive (30 days nominal, about 9 days under its size cap; task 12332). The
code is `orchestrator/src/orchestrator/verify_outcome_store.py`; its path
comes from `shared/src/shared/project_layout.py::verify_outcomes_db`.

**What writes it.** A verify leg run by `verify.py::run_scoped_verification`
with both `archive_root` and `task_id` set records each junit report it
archives, at the moment it archives it, off the event loop. A recording
failure logs a WARNING and never fails the verify. The verify does wait for
each write, which follows the leg's gzip: about 0.5 s for a 13,000-test leg,
plus up to the store's 5 s sqlite busy timeout when other legs and verifies
hold its write lock. A write that waits longer is lost with that WARNING, so
under heavy concurrent verify load the store can miss legs. That covers:

- local task verifies with an attempt id (the workflow's and
  `task_verify_dispatch`'s local path), stage `task`;
- local merge verifies through `verify_runner.py::LocalRunner` under
  `merge_verify_breadth: full`, the remote cross-check's local trust anchor
  included, stage `merge`;
- remote verifies, under the remote runner's own configured name (task
  12335). The runner host ships each junit leg's per-test outcomes back in
  the verdict (`VerifyResult.leg_outcomes`), and the dispatcher's
  `verify_runner.py::RemoteRunner` records every verdict it parses, a
  no-verdict included, whenever the dispatch has an archive target: task
  verifies from `task_verify_dispatch`, merge verifies from the merge pool,
  and host preflights (stage `merge`, `task_id` `preflight`). The drift
  probes and the verdict-parity harness pass no archive and record nothing.
  A verify whose legs wrote no junit report (lint or type only, a test
  command that is not a structured pytest, such as reify's `verify.sh`, or
  a leg killed before it wrote its report) records nothing, quietly, as a
  local one does. A host that predates task 12335, or whose junit reports
  were written and none parsed, ships no outcomes: its verdict stands, its
  run key has no `verify_run` row, and the dispatcher logs one WARNING.

Among verifies nothing else writes rows yet: on-main probes, the history leg
(`merge_lane/history_leg.py`), the merge-lane gates that call
`run_verification` directly, and the CLI `verify-merge` path. Their absence
from the store is not evidence a verify did not run. The one writer that is
not a verify is an agent's own pytest runs in its worktree, below.

#### Agent worktree sessions (stage `worktree`, task 12334)

**What writes it.** Every agent dispatch through `TaskWorkflow._invoke`, of
every task role and on every backend, records each pytest session the agent
runs in its task worktree, gated by `record_agent_pytest_runs` (green tier,
default true; false is the kill switch, applied from the next invocation).
Steward, harness, `review_checkpoint`, `dry_run_unblock` and eval dispatches
do not go through `_invoke` and record nothing.

**How the recorder loads.** `invoke_agent(pytest_record_dir=...)` gives every
spawn `shared/src/shared/agent_pytest_recording.py::with_agent_pytest_recording`:
`DF_AGENT_PYTEST_RECORD_DIR` names the record dir, and two entries are appended
to `PYTHONPATH`. The first is the record dir, into which
`orchestrator/src/orchestrator/agent_pytest_runs.py::open_record_dir` has
written a `df_agent_pytest_recorder-1.dist-info` (its content is owned by
`shared/src/shared/agent_pytest_recording.py`). The second is
`shared/src/shared/_pytest_agent_recorder/`, which holds only the plugin
module. pytest's entry-point autoload finds the dist-info's `pytest11` entry
point in the first and imports the module from the second, under whatever
interpreter the agent runs, a worktree without a `.venv` included, provided it
is Python 3.9 or later with pytest 7 or later. That floor's home is the module
docstring of `shared/src/shared/_pytest_agent_recorder/_df_agent_pytest_recorder.py`,
and `shared/pyproject.toml`'s ruff `per-file-target-version` holds it. The tree
tracks no dist-info. The two entries travel together: measured, a
`PYTHONPATH` holding the record dir without the module dir makes pytest exit 1
with `No module named '_df_agent_pytest_recorder'`. The inverse transform and
the plugin's own scrub always remove both. Consequences:

- An agent that replaces `PYTHONPATH` (`PYTHONPATH=. pytest`), runs
  `python -I`, or sets `PYTEST_DISABLE_PLUGIN_AUTOLOAD` records nothing,
  silently; its run is otherwise unchanged.
- At default verbosity a recorded session's `plugins:` header line names
  `df-agent-pytest-recorder-1`. That is the only output difference (`-q`
  prints no header).
- `pip list` or `pip freeze` run under an agent env lists the recorder too.

**What it records.** Per session: the args, the invocation dir and rootdir
(worktree-relative), `HEAD`, the tracked files that differ from it at session
start, and the exit status. Per test: the outcome, folded over its phases in
verify's order (a failed call is `fail`, a failed setup or teardown `error`),
and a failed collector as an `error` of its own node id. Not recorded:

- a pytest session nested in another (the recording session removes its own
  env from `os.environ` at configure, so its tests and their children see an
  unrecorded run's env, and a session with `PYTEST_CURRENT_TEST` set never
  records);
- xdist workers (the controller records what they report);
- verify's own runs (`verify.py::_target_subprocess_env` strips the env, so
  `orchestrator verify` run in an agent shell does not record as the agent);
- a session whose git toplevel is not the worktree.

**Where the files live.** `<worktree>/.task/agent-pytest/<invocation key>/<run_key>.jsonl`,
one per session, plus `write-errors.jsonl` when the recorder could not write
(it never fails or prints in the agent's run; the orchestrator logs one
WARNING per line at ingestion). The same dir holds the recorder's dist-info
and a `.gitignore` of `*`, so an agent's `git add -A` never commits it, even
in a project whose own ignores do not cover `.task/`.
At the end of the invocation, `orchestrator/src/orchestrator/agent_pytest_runs.py`
ingests a dir that holds any `*.jsonl` on a worker thread, and removes it once
every session is stored. A dir that holds none (the agent ran no pytest) is
removed inline, entry by entry, with no thread hop and no recursive delete. An invocation the orchestrator never saw
end leaves its dir until worktree teardown.

**How it is stored.** A session is a `verify_run` with stage `worktree`,
runner `local`, `attempt` 0, `base_sha`, `chain_task_ids` and
`dispatch_reason` NULL, `sha` the session's `HEAD`, and `recorded_at` the
session's start, plus one `worktree_session` row. Its `leg` is its rootdir,
or `__global__` at the worktree top. A worktree run ran exactly the tests the
agent selected, so a test's absence from it means "not run", never "passed",
and a dirty tree means its `sha` is not what ran: read `dirty_files`.

```bash
# One task's agent sessions and what failed in each
sqlite3 -readonly data/orchestrator/verify_outcomes.db "
SELECT r.recorded_at, s.agent_role, s.agent_session_id, r.sha, s.dirty_files, s.args,
       s.exit_status, n.node_id, np.outcome, np.exc_type, np.message
FROM worktree_session s JOIN verify_run r ON r.id = s.run
LEFT JOIN test_non_passing np ON np.run = r.id LEFT JOIN test_node n ON n.id = np.test
WHERE r.task_id = '12334' ORDER BY r.recorded_at, np.id;"
```

**What it costs.** Measured 2026-12-14 on CPython 3.13.9, pytest 9.0.3, xdist
3.8.0: `python -m pytest -q -p no:cacheprovider` over one file of 5 trivial
tests, 20 runs alternating with and without the spawn env, took a median
1036 ms plain and 1053 ms recorded, 17 ms more per session. Of that, the two
git calls at session start take a median 6.1 ms (`rev-parse`) and 6.0 ms
(`diff`).
Writing the dist-info into the record dir adds two small files once per
invocation and no per-session work.

**The wire cost.** A passing or skipped case crosses as a `[node id,
seconds]` pair, a failure or error as a full row with its exception type and
first-line message. That is about 140 bytes a case, mostly the node id,
measured on archived reports on 2026-12-13: 6.9 MB for the largest
orchestrator merge leg (49,153 cases, whose gzipped junit is 1.0 MB), 0.48 MB
for a 3,477-case task-role orchestrator leg, and 0.23 MB for the median
task-role leg (1,280 cases). The dispatcher parses the verdict and writes its
rows off the event loop, then drops the outcomes from the result it returns.

**Tables and keys.**

| Table | One row per | Key |
|---|---|---|
| `verify_run` | recorded verify run: `stage` (`task`, `merge`, or `worktree` for an agent's own session), `runner` (`local` or a remote runner's name), `task_id`, `attempt` (1 for a merge verify), `sha` (the verified commit), `base_sha` (task stage only: `git merge-base <main> HEAD`), `chain_task_ids` (merge stage: JSON array of the chain's task ids), `dispatch_reason` (below), `recorded_at` (its first leg) | `run_key` (unique), `id` |
| `test_file` | test file, repo-relative path | `id`; `path` unique |
| `test_node` | test, repo-relative pytest node id, its `file` and `function` (the node id without its `[param]` suffix) | `id`; `node_id` unique |
| `test_day` | test × UTC day × stage × runner × leg, with summed counters | `(test, day, stage, runner, leg)` |
| `test_file_run` | test file × run × leg, with summed counters | `(file, run, leg)` |
| `test_non_passing` | failing or erroring execution: `leg`, `segment`, `outcome`, `exc_type`, `message` (first line, at most 500 chars) | `id` |
| `worktree_session` | stage `worktree` run: `agent_session_id`, `agent_role`, `args` (JSON array), `invocation_dir`, `rootdir` (worktree-relative, `.` at the top), `dirty_files` (JSON array; NULL when git could not say), `exit_status` (NULL when the session never finished) | `run` (a `verify_run.id`) |

`leg` is the leg's module prefix (`orchestrator`, `tests/scripts`, …), or
`__global__` for a leg with none. `segment` is the segment label of a
segmented leg, NULL otherwise. Every timestamp is UTC ISO-8601.

**Why a run ran where it ran.** `verify_run.dispatch_reason` is in its
dispatcher's own vocabulary (task 12335):

- Task stage: `task_verify_dispatch.py::DispatchReason`. `remote` is the
  remote run; a local run carries why it ran locally (`not_eligible`,
  `no_host`, `local_granted_first`, `dirty_tree`, `runner_unavailable`, …),
  and a parity re-run of a remote verdict is `cross_check` or `red_confirm`.
  NULL under `verify_task_host_policy: local`.
- Merge stage: `merge_verify_facts.py::RunnerReason`. A remote run carries
  its dispatch's reason (`prefer_remote_free`, `retry_held_host`, …), and the
  land-time local trust anchor that re-verifies a remote green is
  `cross_check`. NULL on a primary local merge run, whose `merge_verify` row
  carries `runner_reason` under the same `run_key`, and on a host preflight.

So a cross-checked verdict is two runs at one `sha`: the remote one and a
`local` one with reason `cross_check`. To count each verdict once, leave the
re-runs out of joins on `verify_run`, `test_file_run` and `test_non_passing`
with `(r.dispatch_reason IS NULL OR r.dispatch_reason NOT IN ('cross_check',
'red_confirm'))`. `test_day` has no run column, so its per-day aggregate
cannot be split by reason: its `local` rows include the re-runs.

A worktree run's `dispatch_reason` is NULL, because no dispatcher chose where
an agent's own run ran, so that filter admits it: a verdict count must also
exclude `r.stage = 'worktree'`. `test_day` carries `stage` in its key, so its
worktree rows separate cleanly.

**Counters.** `executions` counts every testcase, skips included; `failures`,
`errors` and `skips` count those outcomes; `seconds` sums junit time (setup,
call and teardown). A test that fails and then errors in teardown is one
`fail` execution carrying both testcases' seconds. Only `fail` and `error` are
non-passing and get a `test_non_passing` row; skips are counted, never listed.
For a worktree run, `seconds` sums the setup, call and teardown report
durations pytest gave the recorder, not junit time.
A file-run is green when no leg of that run failed or errored it. That green
covers only the tests the run executed: tests the per-test verify cache
replayed, and tests a narrow merge gate left out, are
absent from the run, not passed in it. Compare `test_file_run.executions`
across runs to spot a partial one.

**The two-leg duplicate.** A merge verify runs the `tests/scripts` ids in two
legs, the scripts leg and the tests/scripts leg. Both executions are kept,
told apart by `leg`, which is part of both aggregate keys: both really ran and
cost real seconds. To count distinct executions, pick one leg.

**The run key.** A run with both `archive_root` and `task_id` mints one
`run_key`. It is on `verify_run`, in the archived `attempt-N.plan-<ts>.json`
as `run_key`, and in `workflow_verify` and `merge_verify` event data as
`run_key`. The key is None exactly when the run was not eligible to record
(no `archive_root` or no `task_id`). A key with no `verify_run` row means no
leg reached the store: no report was written (no attempt id, `scoped` merge
breadth, a killed leg, a host that ships no outcomes), it did not parse, or
the write failed. The dispatcher mints a remote run's key, so the key never
crosses the wire and the remote verdict's events carry it; a remote
no-verdict's archived `no-verdict` record carries it too. A task-role red
is recorded as a `task_verify_red` event carrying its `run_key`, which is its
join to the store (see "Red task verifies and the green that follows"). A
remote run archives no plan: join it by `task_id`, `attempt` and `sha`.

**The queries.** Read them through the API
(`verify_outcome_store.node_totals`, `file_last_runs`, `file_run_totals`,
`non_passing`, and, for one run key, `run_identity` and `failing_node_ids`),
or read-only from a shell
at the main checkout:

```bash
# node_totals: one test's counters per stage, runner and leg over a day range
sqlite3 -readonly data/orchestrator/verify_outcomes.db "
SELECT d.stage, d.runner, d.leg, SUM(d.executions), SUM(d.failures), SUM(d.errors),
       SUM(d.skips), ROUND(SUM(d.seconds), 1)
FROM test_day d JOIN test_node n ON n.id = d.test
WHERE n.node_id = 'orchestrator/tests/test_verify.py::test_example'
  AND d.day BETWEEN '2026-12-01' AND '2026-12-09'
GROUP BY d.stage, d.runner, d.leg;"

# file_last_runs: per stage, a file's last run and last green run
sqlite3 -readonly data/orchestrator/verify_outcomes.db "
SELECT r.stage, MAX(r.recorded_at) AS last_run,
       MAX(CASE WHEN g.non_passing = 0 THEN r.recorded_at END) AS last_green
FROM (SELECT fr.run, SUM(fr.failures + fr.errors) AS non_passing
      FROM test_file_run fr JOIN test_file f ON f.id = fr.file
      WHERE f.path = 'orchestrator/tests/test_verify.py' GROUP BY fr.run) g
JOIN verify_run r ON r.id = g.run
GROUP BY r.stage;"

# file_run_totals: the costliest files per run since a day
sqlite3 -readonly data/orchestrator/verify_outcomes.db "
SELECT f.path, r.stage, r.runner, COUNT(DISTINCT fr.run) AS runs, SUM(fr.executions),
       ROUND(SUM(fr.seconds) / COUNT(DISTINCT fr.run), 1) AS secs_per_run
FROM verify_run r JOIN test_file_run fr ON fr.run = r.id JOIN test_file f ON f.id = fr.file
WHERE r.recorded_at >= '2026-12-01'
GROUP BY f.path, r.stage, r.runner ORDER BY secs_per_run DESC LIMIT 20;"

# non_passing: every fail and error since a moment, with its run
sqlite3 -readonly data/orchestrator/verify_outcomes.db "
SELECT np.recorded_at, r.stage, r.task_id, r.sha, np.leg, n.node_id, np.outcome,
       np.exc_type, np.message
FROM test_non_passing np JOIN verify_run r ON r.id = np.run JOIN test_node n ON n.id = np.test
WHERE np.recorded_at >= '2026-12-08' ORDER BY np.recorded_at, np.id;"
```

**Growth and retention.** Projected from the 2026-11-20..29 verify volume:
`test_day` at most about 190-250k rows a day, `test_file_run` about 50k,
`test_non_passing` about 30, `verify_run` about 7.5k a month. That is about
0.4-0.5 GB a month for local runs alone, and up to about 1.2-1.5 GB a month
with remote runners recording. Nothing prunes the store yet: the verify-logs
cap and `verify.py::_prune_archive` do not touch it, and its retention policy
is task 13392.

### The landing test probe (`data/orchestrator/landing_test_probe.db`)

After each landing, the `landing-test-probe` background service runs the
pre-edit versions of the test functions the landing edited against the landed
source, and records each one's outcome beside `verify_outcomes.db` (task 12338).
It never gates or delays a merge. Read it with
`orchestrator landing-probe landing <sha>` and its `tests`, `files` and
`exceptions` siblings, and run a pass by hand with `orchestrator landing-probe run`.
The off switch is `landing_test_probe.enabled: false` plus a restart. What a
row means and what it does not: `docs/landing-test-probe.md`.

### Red task verifies and the green that follows

`workflow_verify` stays green-only at the implement site. An implement-phase
red is recorded as its own `task_verify_red` event instead, and the next green
is linked back to it by a `task_verify_green_after_red` event. Both are keyed by
`task_id`, carry `phase='verify'`, and are emitted by `TaskWorkflow`. Their data
is built in `orchestrator/src/orchestrator/task_verify_reds.py`. Every reader of
`workflow_verify` selects that literal type, so the two siblings change no
existing reader. The pre-merge re-verify still writes its own red
`workflow_verify` row, with `site='pre_merge'`.

`task_verify_red` (`TaskVerifyRed.event_data`) carries `attempt`, `sha` (the
HEAD verified), `base_sha` (that HEAD's fork point from main), `runner`,
`duration_ms`, `category`, `run_key` and the failing fields. `attempt` is the
attempt id the verify ran under, the one its archive and `verify_run.attempt`
carry. It repeats across reds retried inside the infra window and across a
stale-base re-verify, and restarts at 1 on every pass through VERIFY, so
`(task_id, attempt, sha)` can match several reds: join on the event id, or on
`run_key` for the store. Every returned red is recorded, including an
infrastructure red retried inside the in-process infra window. A raised
`VerifyInfraError` produced no verdict and is not recorded.

The failing ids are read from the per-test outcome store by `run_key`
(`verify_outcome_store.failing_node_ids`), once the verdict has returned. That
read relies on the leg's outcome write finishing before the verdict is handed
back, as it does today: `verify.py::run_verification` awaits each local leg's
write, and `verify_runner.py::RemoteRunner._recorded` awaits a remote
verdict's. A change that moves that write off the verdict's wait (task 13393)
must keep this read after it, or move the read. `failing_test_count` is the
exact number of distinct failing or erroring node ids the store recorded for
the run. A leg whose write was lost (see "What writes it" above) is missing
from it.
`failing_test_ids` holds those ids sorted and cut to 100 (`FAILING_TEST_IDS_CAP`).
`failing_test_files` holds the distinct files of all the ids, not only of the
kept ones, under the same cap. All three are null when no leg of the verdict
reached the store: an infrastructure red, a non-pytest leg, or a verdict with
no `run_key`.

The row also carries `test_unit`, the field `workflow_verify` carries: how the
verify's test-unit sessions ended and what they counted
(`verify_cache/units/verify_record.py::TestUnitsRecord.event_fields`). Each
session names its `ending`, a `reason` when it is `off` or `unreported`, and in
`faults` what went wrong with the cache in it. An `unused` session with faults
is one the cache failed for, such as by a policy file it refuses; one without
is a project that never called the cache. A session is `superseded` when the
verdict rests on another attempt of its leg, as after a timeout retry; a gap in
such a session does not make a pass run again. `divergences` counts, by kind
(`verify_cache/units/documents.py::DivergenceKind`), how often what a recording
said and what a run did came apart: each such unit, or for `wrong_build` the
program, is evicted and pinned by the time the next verify starts, and
`verify-cache units status` prints the pin with the task filed for it. A task
goes into dark-factory or into the project, by its kind (A8.6 of
`plans/verify-result-cache-prd-a8-recorded-runs.md`), in the background. A pin
that stays `not filed` has its reason in the orchestrator's log, as one of four
warnings: `verify_cache.units.not_filed` (its task was not filed, or its ticket
is not decided yet), `verify_cache.units.no_dark_factory_root` (dark-factory's
checkout was not found), `verify_cache.units.not_listed` (the day's summary
could not be told of it, or has closed, and the next pass files another) and
`verify_cache.units.filing_failed` (the whole pass raised). The field is null
for a verdict with no session record, a remote one included, and absent from
rows written before the field. The verdict's complete test-unit reports are
admitted to the store citing this row, since an implement-phase red writes no
`workflow_verify` row.

`task_verify_green_after_red` (`GreenAfterRed.event_data`) carries
`green_event_id` (the green `workflow_verify` row), `red_event_id`, `red_sha`,
`green_sha` and `changed_files`. It names the task's newest `task_verify_red`
older than the green, across dispatches. When another implement-site green
`workflow_verify` row lies between that red and this green, the green followed
a green and no link is written. No link is written either when the task's
`workflow_verify` rows cannot be read, so no green can be ruled out in between.
A green with no link row therefore followed no red, unless its link could not
be written, which logs a WARNING.
`changed_files` is the red-to-green diff, restricted to files that either tip
changed against its own merge base with main. Files a rebase brought in from
main are left out. It is split into `failing_test_files` (the red's failing
test files), `other_test_files` (other test-tree paths:
`task_verify_reds.py::is_test_path`) and `non_test_files`, each sorted. It is
null when a sha or merge base is unknown, or when a diff fails.

Recording never fails a verify: an emit or read that raises logs a WARNING,
and the verdict stands unrecorded.

### The contagion guard's main_probe events (task 12045)

Every call of the contagion guard
(`orchestrator/src/orchestrator/verify.py::verify_failure_is_preexisting_on_main`)
writes one `main_probe` row to `data/orchestrator/runs.db` and logs one INFO
line, `contagion_guard task=... role=... path=... verdict=...`, on the
`orchestrator.main_probe_events` logger. So does every call-site skip in the
task workflow (`workflow.py::TaskWorkflow._verify_debugfix_loop`): the guard
switched off, a timed-out verify, or a category the guard never probes. The
merge lane's own skip (`merge_lane/main_health_probe.py::_classification_skipped`)
writes nothing. The row and the line are rendered from one record by
`orchestrator/src/orchestrator/main_probe_events.py::main_probe_sink`, and
recording never changes a verdict: a sink that raises logs a WARNING and the
guard's answer stands.

Columns: `task_id`, `role` (`task` or `merge`), `phase='verify'`, and
`duration_ms`, the time spent inside the guard. The `data` fields are defined
by `orchestrator/src/orchestrator/main_probe_record.py::MainProbeEvent.event_data`;
what a null means:

- `attempt`: the task attempt, or the merge request's `generation`.
- `origin_host`: where the red verify ran. A task records the runner its
  verdict came from (`task_verify_dispatch.py::verdict_runner`, the local
  runner when none was recorded); the merge lane knows only `local` or `remote`.
- `probe_host`: where anything ran on a main worktree. A probe, a baseline
  cold fill and a flake gate re-run each count as running, so a
  `baseline_hit` whose flake gate ran, or a `skipped_category` after a cold
  fill, records a host. Null only when nothing ran on a main worktree (a
  call-site skip, a cache hit with no flake gate).
- `main_sha`, `main_tip_age_secs`: the main tip the guard judged, and its
  commit age. Null on a skip before main was read, or when git could not tell.
- `category`, `hint_digest` (the first 16 hex of the sha1 of the normalised
  cause hint), `failing_modules`, `failing_legs`, `n_failing_ids`,
  `failing_ids` (sorted, distinct, cut to 100): the failure judged.
- `path`, `verdict`, `reason`: see the vocabularies below.
- `worktree_setup_secs`, `probe_wall_secs`, `teardown_secs`, `probe_cpu_secs`
  (cgroup CPU of the probe's commands), `probe_scope` (`modules`,
  `test_scope_kinds`, `plan_hash`): the probe that ran. Null when none ran, or
  when that part was not measured.
- `cold_fill_modules`, `cold_fill_secs`: modules whose main baseline had to be
  computed for this call. Empty and null on a cache hit.
- `flake_gate_secs`: time spent re-running named tests on main: in the flake
  gates, or each new failure by itself before blaming the branch. Null when
  neither ran.
- `cache_entry_age_secs`: age of the cache entry that answered. Null unless
  the path is `probe_cache_hit` or `baseline_hit`.
- `audit`: `agreed`, `disagreed` or `inconclusive` when the call probed main to
  check a skip (see "Skipping the probe" below). Null on every other call, and
  absent from rows written before task 15697.

`path` is one of `skipped_disabled`, `skipped_category`, `skipped_timed_out`,
`skipped_no_tests_ran`, `no_main_sha`, `probe_cache_hit`, `baseline_hit`,
`baseline_cold_fill`, `baseline_unattributable_fallthrough`, `legacy_probe`,
`unit_probe` (the lint/type unit re-run of task 12046), `worktree_error` and
`error`. `verdict` is `inherited` exactly when the guard said the break is on
main, `task_own` when evidence about main was weighed and blamed the task, and
`failsafe` when the guard answered "not main's" without weighing any evidence
about main: every skip, no main sha, a worktree or other error, and a probe
that could not answer. `reason` is one of `probe_passed`, `signature_mismatch`,
`signature_match`, `flake_downgrade_3597`, `mu_fork_downgrade_3788`,
`id_diff_attributable`, `id_diff_preexisting`, `id_diff_no_failing_ids`,
`id_diff_fails_alone`, `units_reproduced`, `units_not_reproduced` and
`baseline_attributed`. It is null exactly when the verdict is `failsafe` or the
path is `probe_cache_hit`. `id_diff_fails_alone` is an `inherited` merge-role
answer: main's recorded run did not fail the new failing ids, but each of them
failed twice when run by itself on main (task 4585).

**Skipping the probe (task 15697).** A task-role call answers `task_own` with
path `baseline_hit` and reason `baseline_attributed`, and runs nothing on a
main worktree, when all of these hold:

- main's tip is a tree that a full-breadth merge gate passed on in this
  orchestrator process. A narrow, trivial or scheduled-subset pass, a pass over
  a known red, a vouched landing, a probe's own baseline fill, and a restart
  all leave the tip without one.
- The failing verify is red only in modules' test legs, and it names at least
  one failing id in each.
- Every failing id maps to exactly one of those modules in the task's worktree,
  the gate collected that module's junit report, and the gate neither skipped
  the test nor saw it fail before it passed. A test main has never had
  qualifies.

Any other red is probed as before, including one with a lint or type failure
beside its test failures. Merge role never skips.

About 1 skip in 10 is audited, chosen by a hash of the task id and attempt
(`orchestrator/src/orchestrator/baseline_attribution.py::skip_is_audited`). The
call then takes the path it would have taken without the skip, normally
`legacy_probe`. That path's answer is the guard's answer, and `audit` says how
it compares with the skip: `agreed` for `task_own`, `disagreed` for
`inherited`, `inconclusive` for `failsafe`. An audit that finds main red in some
other way reads as `agreed`; its reason is `signature_mismatch`.

A disagreement also logs a WARNING and writes one `main_probe_audit_disagreement`
row with the same `task_id`, `role` and `phase` (`data`: `attempt`, `main_sha`,
`path`, `reason`, `n_failing_ids`, `failing_ids`). Any `inherited` verdict,
audited or not, withdraws the tip's gate pass, so later task reds there are
probed until main moves.

The `shadow` fields themselves are recorded and never acted on. They measure
what a cheaper guard could have decided. The skip above reads the same baseline
cache as `tip_seeded` but asks a stricter question: a tip can be seeded by a
probe's own fill, so `seeded: true` does not mean the skip was open to it.

- `tip_seeded` (`seeded`, `entry_age_secs`) and `ids_wholly_in_baseline`
  (`wholly`, `mapped_root_to_module`) are measured at guard entry, after main's
  sha is read and before any probe or baseline fill: was main's tip already in
  the baseline cache, and was every failing id already a known failure on main.
- `failing_files_all_task_added`: true when every failing test file is absent
  on main, false when any exists there, null when a file did not resolve or git
  failed. Measured by the caller after the guard returns.
- `corroborated` (`6h`, `24h`, `72h`, `match`): whether another task's
  `main_probe` row in that window failed alike, read before this row is
  written. `match` is `test_ids` when this failure has ids (every id is in the
  other row's `failing_ids`), else `category_hint` (equal `category` and
  `hint_digest`). Null when no store was available or the read failed.

Task 12048 read ten days of these rows, and Leo ruled on 2026-12-30
(esc-12048-1) for the skip above. The ruling is read again after the first
`inherited` verdict since the skip was deployed, or the first audit that
disagreed. `scripts/check_main_probe_reread.py` watches for that row: it exits 75
while there is none and 3 once there is, which escalates its predicate gate with
the counts. To close the gate after the re-read, use `abandon` on the escalation.
To keep watching, first move `--since` past the break in the gate's
`before_done.args`, then `resume`; a plain `resume` finds the same row and
escalates again.

Six queries, run against `data/orchestrator/runs.db` with `sqlite3`:

```sql
-- (1) Guard calls per day, by path.
SELECT date(timestamp) AS day, json_extract(data, '$.path') AS path, count(*) AS n
FROM events WHERE event_type = 'main_probe'
GROUP BY day, path ORDER BY day, n DESC;

-- (2) Cache hit rate per day, over the calls the guard was not skipped for.
-- Since task 15697 a task-role call that skipped the probe counts as a hit.
SELECT date(timestamp) AS day,
       round(avg(json_extract(data, '$.path') IN ('probe_cache_hit', 'baseline_hit')), 3) AS hit_rate,
       count(*) AS calls
FROM events WHERE event_type = 'main_probe' AND json_extract(data, '$.path') NOT LIKE 'skipped_%'
GROUP BY day ORDER BY day;

-- (3) Probe hours per week, by origin and probe host.
SELECT strftime('%Y-%W', timestamp) AS week,
       json_extract(data, '$.origin_host') AS origin, json_extract(data, '$.probe_host') AS probe_host,
       round(sum(duration_ms) / 3.6e6, 2) AS wall_hours,
       round(sum(json_extract(data, '$.probe_cpu_secs')) / 3600.0, 2) AS cpu_hours
FROM events WHERE event_type = 'main_probe' AND json_extract(data, '$.probe_host') IS NOT NULL
GROUP BY week, origin, probe_host ORDER BY week;

-- (4) Shadow yield: verdict against each shadow field.
SELECT json_extract(data, '$.verdict') AS verdict,
       json_extract(data, '$.shadow.corroborated."24h"') AS corroborated_24h,
       json_extract(data, '$.shadow.tip_seeded.seeded') AS tip_seeded,
       json_extract(data, '$.shadow.ids_wholly_in_baseline.wholly') AS ids_in_baseline,
       json_extract(data, '$.shadow.failing_files_all_task_added') AS files_task_added,
       count(*) AS n,
       sum(json_extract(data, '$.shadow.corroborated."72h"') = 0
           AND json_extract(data, '$.verdict') = 'inherited') AS uncorroborated_inherited
FROM events WHERE event_type = 'main_probe'
GROUP BY 1, 2, 3, 4, 5 ORDER BY n DESC;

-- (5) Task-role skips, audits by outcome, and what the remaining legacy probes cost, per week.
SELECT strftime('%Y-%W', timestamp) AS week,
       sum(json_extract(data, '$.reason') IS 'baseline_attributed') AS skipped,
       sum(json_extract(data, '$.audit') IS 'agreed') AS agreed,
       sum(json_extract(data, '$.audit') IS 'disagreed') AS disagreed,
       sum(json_extract(data, '$.audit') IS 'inconclusive') AS inconclusive,
       sum(json_extract(data, '$.path') = 'legacy_probe') AS legacy_probes,
       round(sum(CASE WHEN json_extract(data, '$.path') = 'legacy_probe'
                      THEN json_extract(data, '$.probe_cpu_secs') END) / 3600.0, 2) AS legacy_cpu_hours
FROM events WHERE event_type = 'main_probe' AND role = 'task'
GROUP BY week ORDER BY week;

-- (6) The rows that make the re-read due; bound timestamp by the gate's --since, in UTC.
SELECT id, timestamp, task_id, role, json_extract(data, '$.path') AS path,
       json_extract(data, '$.reason') AS reason, json_extract(data, '$.audit') AS audit,
       json_extract(data, '$.main_sha') AS main_sha
FROM events WHERE event_type = 'main_probe' AND json_extract(data, '$.verdict') = 'inherited'
ORDER BY id;
```

In (4), `uncorroborated_inherited` counts the rows a corroboration-only guard
would have got wrong: main was blamed, yet no other task failed alike within
72 h. A null in a shadow column is "not measured", never false.

### Per-leg pytest temp roots (tasks 10939, 11079)

- **Where they live.** Every verify leg and every offline-lane sub-run runs
  pytest with `PYTEST_DEBUG_TEMPROOT` set to its own directory
  `<tmp>/dfpt-<uid>/<4 hex chars>`, one per running leg, created at leg
  start. `<tmp>` is Python's `tempfile.gettempdir()`, normally `/tmp`. The
  code is `orchestrator/src/orchestrator/pytest_temp_root.py::private_pytest_temp_root`.
  The path is kept short so that a test's `tmp_path` plus a socket name stays
  under the 108-byte AF_UNIX path limit (task 12494).
  `orchestrator/tests/test_pytest_temp_root.py::test_a_socket_in_a_tests_tmp_path_under_a_root_leaves_10_bytes_under_the_af_unix_limit`
  pins that headroom.
- **When they go.** A leg's directory is removed when the leg ends, so verify
  legs and lane sub-runs no longer write to or clean `/tmp/pytest-of-<user>`.
  Only pytest runs outside verify still use that root: agent shells and
  interactive sessions.
- **Every session keeps its tree until the leg ends.** Every pytest session
  in a verify leg or offline-lane sub-run keeps its numbered dir until the leg
  removes the root. The leg also exports `-o tmp_path_retention_count=…` in
  `PYTEST_ADDOPTS`, appended after whatever `PYTEST_ADDOPTS` the leg would
  otherwise see
  (`orchestrator/src/orchestrator/pytest_temp_root.py::KEEP_EVERY_SESSION_ADDOPTS`,
  task 11079). So no later session's exit deletes an earlier session's tree,
  on the unsegmented merge chain too, and per-session durations no longer
  include such deletes.
  `orchestrator/tests/test_verify_pytest_temp_root.py::test_a_later_session_in_a_chained_leg_keeps_an_earlier_sessions_tree_until_the_leg_ends`
  pins this.
- **Nested pytest launchers in tests.** A launcher whose child drops or
  replaces `PYTEST_ADDOPTS` but keeps `PYTEST_DEBUG_TEMPROOT` loses that
  option. If the child creates a basetemp (`tmp_path`, `-n N`, or a
  df_pytest_isolation-armed conftest), its exit sweeps the leg's retained
  trees, so such a launcher must give its child a private `--basetemp`, cf.
  `tests/scripts/nested_pytest_session.py::run_nested_pytest`. Pin it by
  pointing the child's `PYTEST_DEBUG_TEMPROOT` at a root seeded with
  `shared/src/shared/testing_pytest_temp_root.py::seed_dead_session_dirs` and
  asserting its `listing` is unchanged after the child exits. Nothing yet
  catches a new such launcher mechanically: task 12756 owns that guard.
- **Leaks.** A cancelled leg does not leak: it ends only once its directory
  is gone. A directory leaks only when its process dies without unwinding: a
  SIGKILL from cancel-verify's tree kill, the stdin watchdog's `os._exit`, or
  a host crash. The next leg to end normally on that host starts its removal
  once its mtime is older than
  `orchestrator/src/orchestrator/pytest_temp_root.py::STALE_ROOT_AGE_SECS`;
  on a host where no leg ends, the systemd-tmpfiles rule for `/tmp`
  (`D /tmp 1777 root root 30d`) still ages it out. Measure them with
  `du -sh /tmp/dfpt-$(id -u)`. A live leg's root holds every one of its
  sessions' trees until the leg ends, so a reading taken mid-leg is larger
  than before task 11079 and is not a leak.
- **Roots from before task 12494** sit in `<tmp>/df-pytest-temproots-<uid>/`.
  Legs reap that directory by the same age rule and remove it once it is
  empty, so `du` it too until it has gone.
- **Reaping.** Legs start a reap of stale roots when they end (task 12088),
  on a daemon thread they do not wait for (task 13270):
  `orchestrator/src/orchestrator/pytest_temp_root.py::reap_stale_roots`. So
  no leg's latency includes removing another leg's leftovers, which for a
  killed whole-suite leg can be hundreds of thousands of files. There is no
  periodic reaper. A reap first renames each stale root to `.reaping-<hex>`,
  so exactly one reap removes it. A leftover `.reaping-*` entry is a reap
  whose process died or exited mid-reap; it is reaped a day later like any
  other root. A cancelled leg, or one that leaves by an exception, starts no
  reap. A leg that cannot start the thread, because the host or its cgroup is
  out of threads, logs a WARNING naming the roots dir and leaves its stale
  roots to a later leg's reap.
- **Suspend caveat.** Age is wall-clock mtime age. A leg still running
  across a host suspend longer than `STALE_ROOT_AGE_SECS` looks stale on
  resume, because leg timeouts run on monotonic time, which stops during
  suspend. The next leg to end then removes the live leg's root, and that
  leg's pytest session loses its `tmp_path` dirs. Only hosts that suspend,
  such as laptops, are exposed.

### The orchestrator suite's tmpfs scratch temp root (task 13893)

- **What it does.** The orchestrator test suite chooses its temp root before
  anything else in `orchestrator/tests/conftest.py::pytest_configure`
  (`df_pytest_scratch_temp.py::arm_scratch_temp_root`). A session given no
  `--basetemp` puts its tree on tmpfs, at `/dev/shm/df<uid>/<4 hex chars>`
  with a `.lock` file beside it, when every floor below clears. Its basetemp
  is then `<root>/b`, and `TMPDIR`, `PYTEST_DEBUG_TEMPROOT` and
  `DF_TEST_SCRATCH_ROOT` point at the root, so xdist workers and nested
  sessions inherit it. In a verify leg that means the orchestrator session's
  tree is on tmpfs, not under the leg's `<tmp>/dfpt-<uid>` root. No other
  suite arms it.
- **Floors.** Every reading must be at or above its floor, or the session
  stays on disk. The values live only in the named constants of
  `df_pytest_scratch_temp.py`, which are authoritative; read them there.
  - tmpfs free space, `TMPFS_FREE_FLOOR_BYTES`, counted after reserving
    `ROOT_FOOTPRINT_BYTES` (a full suite's measured root) for each other live
    root, because their growth lands on the same mount;
  - `MemAvailable`, `MEM_AVAILABLE_FLOOR_BYTES`;
  - cgroup v2 memory headroom, `CGROUP_HEADROOM_FLOOR_BYTES`. That is the
    least, over the process's cgroup and its ancestors, of the lower of
    `memory.max` and `memory.high`, minus `memory.current`. tmpfs pages are
    RAM charged to the leg's cgroup, so a small verify scope falls back rather
    than risk an OOM-killed leg.
- **Live roots.** The floors see only what live roots hold so far, not what
  a session that has just started will grow to. So a session also stays on
  disk once other sessions hold `LIVE_ROOTS_CAP` live roots (summary reason
  `live roots at cap`). The cap is derived so that that many roots, each
  grown to `ROOT_FOOTPRINT_BYTES`, take at most half of
  `MEM_AVAILABLE_FLOOR_BYTES`. A burst of sessions that all clear the floors
  at once therefore cannot together push the host far below them.
- **Keeping a host on disk.** `DF_TEST_SCRATCH_TMPFS=0` in the environment the
  leg's pytest inherits keeps the session on disk; `verify_env:` in a
  project's config sets it for every leg of that project. Any value other
  than `0` or `1` is a usage error.
- **Reading a leg's log.** The controller writes one terminal-summary line
  beginning `df-scratch-temp:`, after the failure and warning sections and
  before pytest's short test summary and final counts line. On
  tmpfs it names the root and the MiB the tree held at session end, which is
  the session's peak, because nothing is deleted mid-session. On disk it
  names the reason, for example
  `df-scratch-temp: disk (MemAvailable below floor: ...)`.
- **When it goes.** The root is removed when the session ends, pass or fail.
  A killed session's root stays until the next orchestrator session on that
  host starts without a `--basetemp` (every verify leg does), whatever that
  session then chooses, tmpfs or disk. That session removes every root whose
  lock no live process holds before it reads the floors, so the RAM a killed
  root held counts again. A root its own session could not remove keeps its
  lock file, so that reap retries it too. To keep a failed run's tmp dirs, run it with
  `DF_TEST_SCRATCH_TMPFS=0`. Measure leftovers with
  `du -sh /dev/shm/df$(id -u)`.

### Reading a task-verify admission wait

Before a gated verify leg (role `task`, a task's own verify, or role
`background`, the review checkpoint) takes its
cross-process flock slot in `shared.verify_admission`, it queues in an
in-process admission gate (`orchestrator/src/orchestrator/verify_admission_gate.py`).
The gate decides whose turn it is. The flock stays behind it as the
cross-process safety net. Merge verifies are ungated and touch neither. Design
and contract: `plans/verify-admission-fifo-prd.md`.

**The knobs.** All three are green-tier through `reload_config`:

| Knob | Default | Meaning |
|------|---------|---------|
| `verify_admission_order` | `unordered` | `unordered`: the turn goes to a random waiter, as the flock's poll race did before the gate. `arrival`: the lowest (role class, plan arrival, leg sequence), so task legs go before background legs. A verify call's legs, retries included, share one arrival stamp. |
| `verify_admission_background_promote_secs` | `7200` | A background waiter queued this long ranks with the task class but keeps its original arrival: it never overtakes a task that arrived before it, and later tasks stop overtaking it. |
| `verify_admission_wait_alarm_secs` | `43200` | The waiter age that raises `verify_admission_wait_aged`. |

A `reload_config` re-offers free turns at once, on the local gate and on every
remote-host gate. So a raised slot count (`verify_admission_task_slots`) grants
queued legs immediately rather than at the next arrival or departure. The order
applies from the next grant, the promotion age from the next ranking, and the
alarm age from the next watch tick. `verify_admission_slots_dir` is
restart-only: the gate and the flock slots both key on it, so a reload that
changes it reports `restart_required` and keeps the old dir.

**The events.** They are written to `<project_root>/data/orchestrator/runs.db`,
table `events`, keyed by `event_type`, with the payload as JSON in `data`. Each
payload shape is stated once, in the comment on its `EventType` member in
`orchestrator/src/orchestrator/event_store.py`, and a plan's legs are
`orchestrator/src/orchestrator/verify_admission_record.py::AdmissionLeg`:

- `verify_admission_plan`: one row per gated verify call, written when it
  returns with an admitted leg (`outcome` `returned`), or when it raises while
  admission is on (`outcome` `raised`). A cancelled call writes none. `legs`
  holds one entry per admitted test leg, retries and env-recovery re-runs
  included.
- `verify_admission_heartbeat`: written by the harness `verify-admission-watch`
  service every 300s, and only while a waiter is queued.
- `verify_admission_wait_aged`: written by the same watch when the oldest
  waiter past the alarm age first appears, and again only when that waiter
  changes. It only reports the age; nothing times a wait out.

**Reading a task stuck in `phase=verify`.** Start with the latest heartbeats:

```bash
sqlite3 data/orchestrator/runs.db <<'SQL'
SELECT timestamp,
       json_extract(data, '$.depth')                              AS depth,
       json_extract(data, '$.oldest.task_id')                     AS oldest_task,
       round(json_extract(data, '$.oldest_wait_secs') / 3600, 1)  AS oldest_h,
       json_extract(data, '$.holders')                            AS holders,
       json_extract(data, '$.order')                              AS "order"
FROM events
WHERE event_type = 'verify_admission_heartbeat'
ORDER BY id DESC LIMIT 5;
SQL
```

- `depth` is how many legs are queued, `oldest` is the longest waiter, and
  `holders` shows who has the turns now and for how long. A task listed among
  the holders is running, not waiting. On a running orchestrator, no heartbeat
  newer than about 300s means nothing is queued.
- `verify_admission_wait_aged` names the oldest waiter that has passed the
  alarm age.
- After the verify returns, its `verify_admission_plan` legs split each
  leg's wait in two. `waited_secs` is the time queued in this process's gate.
  `flock_wait_secs` is the time from the gate's grant until the cross-process
  flock slot was held, so a slot held by another process shows up there.
  `held_secs` runs from the grant until the turn was handed back, the flock
  wait included. `slot_held = false` means the flock failed open, so that leg
  ran without cross-process gating. `order` records which ordering admitted
  it:

```bash
sqlite3 data/orchestrator/runs.db <<'SQL'
SELECT e.timestamp,
       json_extract(leg.value, '$.module')           AS module,
       json_extract(leg.value, '$.waited_secs')      AS waited_secs,
       json_extract(leg.value, '$.flock_wait_secs')  AS flock_wait_secs,
       json_extract(leg.value, '$.held_secs')        AS held_secs,
       json_extract(leg.value, '$.slot_held')        AS slot_held,
       json_extract(leg.value, '$.order')            AS "order"
FROM events AS e, json_each(e.data, '$.legs') AS leg
WHERE e.event_type = 'verify_admission_plan' AND e.task_id = '<task_id>'
ORDER BY e.id DESC;
SQL
```

A call that raised, typically a `VerifyInfraError` that the workflow then
retries as a new call, writes a row with `outcome` `raised` and no legs. Its
wait is not measured, and this leg query shows nothing for it.

**Measuring the ordering.** Split the rows by each event's `order` field, never
by date: a reload can flip the order at any moment, and a plan whose legs ran
under both orders records `order` as null. Arrival order targets the tail of
the wait (p90 and max), not the mean wait or the throughput. Leg statistics
leave out every raised call, so count the `outcome` `raised` rows in the same
window before treating a p90 or a max as complete.

### Reading a dispatch-admission hold (`psi_admission`)

Each scheduler tick, the dispatch-admission gate reads one load sample. It
holds new HEAVY agent dispatch while any configured arm is at or over its
threshold and this orchestrator already has at least `min_inflight_floor`
tasks in flight. Deterministic tasks and main-health fixes (tasks carrying
`metadata.main_health_signature`) are exempt, so a `dispatch_deferred` event
never names a fix (DA-D10 of `docs/prds/dispatch-admission-load-cap.md`).
The floor is per orchestrator, so the gate never holds with nothing running.
Design:
`docs/prds/dispatch-admission-load-cap.md`, amended by
`plans/load-throttle-harmonisation-prd.md`.

**The knobs.** The leaf set, types, code defaults and ranges are stated in
`orchestrator/src/orchestrator/config.py::PsiAdmissionConfig` and in PRD
`plans/load-throttle-harmonisation-prd.md` §6.2. Three rules apply when you
change them:

- `null` switches one arm off, and `enabled: false` switches the whole gate
  off. A leaf left out of the yaml keeps its code default.
- Every leaf is green-tier through `reload_config`.
- An out-of-range value is refused at load and at reload, and the live config
  is kept. Read the reload's `error`. Out of range means a percentage outside
  0–100, or a `runqueue_ratio` that is not above 0. Never use an extreme value
  as an off switch.

**The events.** Each held tick writes one `dispatch_deferred` row to
`<project_root>/data/orchestrator/runs.db`, table `events`. The payload shape
is stated once, in the comment on `EventType.dispatch_deferred` in
`orchestrator/src/orchestrator/event_store.py`. `metric` is the
highest-ranked arm that tripped; PRD D10 owns the rank. `sample` is the whole
reading, with every component's `read_ok`. The row's `task_id` is only the
first heavy candidate that tick skipped, so per-task counts say nothing about
targeting.

```bash
sqlite3 data/orchestrator/runs.db <<'SQL'
SELECT timestamp, task_id,
       json_extract(data, '$.metric')                AS metric,
       json_extract(data, '$.in_flight')             AS in_flight,
       json_extract(data, '$.sample.runqueue_ratio') AS runqueue_ratio,
       json_extract(data, '$.sample.own_cgroup')     AS own_cgroup,
       json_extract(data, '$.sample.own_read_ok')    AS own_read_ok
FROM events
WHERE event_type = 'dispatch_deferred'
ORDER BY id DESC LIMIT 20;
SQL
```

Rows written before task 3590 carry `$.value`, the tripping reading, and no
`$.sample`. There is one row per held TICK, so cut hold episodes at a multiple
of the tick interval, not at a fixed gap in seconds.

**The WARNINGs.** The orchestrator journal carries two rate-limited
dispatch-admission WARNING streams:

- `deferring heavy task <id> — PSI <metric> tripped` comes with a hold.
- `load component unreadable — …` names each degraded component behind an arm
  that is on. If it is host PSI, the gate fails open for that tick and nothing
  is held. If it is the `/proc/stat` runqueue, the `runqueue_ratio` arm is
  inert. If it is the own cgroup, the WARNING gives the cgroup path (or
  `(unresolved)`) and the `own_cpu_some_avg10` arm is inert. A degraded
  component behind an arm that is off is not reported, but its `read_ok` still
  shows in every row's `sample`. Each component has its own rate-limit window,
  so a component that newly degrades is reported at once, even inside another
  component's window.

**What a hold buys.** `verify_admission_task_slots` is back at 1, so the
task-verify lane is already bounded by the admission gate above. The dispatch
gate therefore bounds how many agents are in flight (memory, spend, per-task
duration) rather than shedding CPU load.

### Reading the merge-lane throughput baseline

```bash
cd <dark-factory-repo>
uv run --project shared python scripts/merge_lane_throughput.py \
  --project-root /home/leo/src/dark-factory \
  --project-root /home/leo/src/reify \
  --window 14d
```

`--project-root` is **repeatable**, and that is the only way to get a
per-project view: the `events` table has no project column, and the
`project_id` that does exist belongs to `account_events` in a different
store with a disjoint event vocabulary and no join key. Each root
resolves its own `<root>/data/orchestrator/runs.db`, and every row is
labelled with the root it came from — the projects are never pooled into
one tally. A root whose store is missing or unreadable is reported as a
named per-project error with **empty** sections (never a bundle of
zeros), the remaining projects still print, and the exit code is 1.

Prints six sections per project — landings/day, the lead-time split
(pick-up delay → re-queued → verify → finalize+CAS residual, plus a
non-additive verify->land row), verify duration by runner, host occupancy, heartbeat queue depth, and the
`merge_attempt`/`merge_finalized` outcome mixes — plus two behind flags:
`--speculation` (depth distributions, the chain-dead void rate, and a
cross-project void-rate block) and `--chains` (deep merge-ahead chain
landings and observed chain lengths — see
[§"Deep merge-ahead chains"](#deep-merge-ahead-chains-merge_deepchain_cap)
for the mechanism those numbers measure). `--json` emits the same numbers
keyed by project root and nothing else on stdout.

A merge worker stop emits `merge_suspended` and no `merge_finalized`: the
request stays journaled and the next start re-enqueues it under the same
request_id (task 6310). So in windows before task 6310, the
`merge_finalized` mix counts each restart-suspended request as `blocked`
with reason 'Merge worker shutting down', and that request_id may finalize
more than once.

`--chains` reads three event fields, and naming them is how you get from
the report back to the raw `runs.db` rows: `merge_finalized.state`, which
defines a landing (`state == 'done'` — every other row is skipped outright)
and so supplies the denominator in both the chain-landed share and the "of
N" on the same report line; `merge_finalized.landed_via_chain` (an int **per
landed item**, summed to give items-landed-via-chain — it is neither a
boolean flag nor the chain size); and `merge_verify.chain_items` (the
1-indexed count of items in the verified tree, so a two-link chain reads
`chain_items == 3`, and a non-chained verify is a chain of *one* rather than
a missing measurement). Two readings
`scripts/merge_lane_throughput.py::compute_chains` already encodes will
otherwise catch you out: the mean chain length averages only the **deep**
verifies (`chain_items > 1`), because including the chains of one would drag
it toward 1 and hide how long real chains get; and a non-numeric
`landed_via_chain` — a bool included, deliberately, since a payload written
as a flag would sum to a wrong number — is counted in
`n_unusable_landed_via_chain` rather than coerced. A float *is* numeric and
*is* coerced (truncated), so a non-zero unusable count means a bool or a
non-number, never a fraction. `chain_items` supersedes the probe-era `depth`
label (PRD decision 8) — historical `depth >= 2` events stay excluded from
calibration.

It is strictly read-only: every connection is a `mode=ro` SQLite URI. It
writes nothing, files nothing, escalates nothing and emits no events, so
it is safe to run against a live store while the orchestrator is
merging.

**Five caveats, all of which change how you read the output.**
*(a) Match the window to the row you are reading.* The
`plans/merge-lane-throughput-prd.md` § Background table is not
single-windowed: most rows are a 14-day window, but four are explicitly
30-day (speculative merges/verdicts voided, the speculative-ahead
landing share, the `merge_attempt` outcome mix, and the 30d occupancy
parenthetical). Pass `--window 14d` or `--window 30d` to match the row,
and `--window <iso>..<iso>` (e.g.
`2026-08-20T16:10:00+00:00..2026-09-03T16:10:00+00:00`) to reproduce a
dated baseline exactly — `14d` resolves against *now*, so it covers a
different fortnight every day and cannot reproduce a table with a fixed
date in its header. Every section header is stamped with the concrete
resolved window for exactly this reason. *(b) The three occupancy
estimators disagree by design.* LOCF integral, raw-sample fraction and
verify-duration sum measure different things and are printed side by
side, unreconciled; none is authoritative, and the spread between them
is itself the finding. *(c) The script asserts no numeric target.* It
reproduces a dated baseline and prints what it measures — it does not
check the numbers against the PRD's, and no test asserts a live-store
number. Do not "fix" it until a 30d run matches a 14d row; that would
corrupt the baseline the PRD's decompositions inherit. *(d) `n/a` is not
zero.* Every unmeasured figure prints as `n/a` and never as `0.0` —
"the laptop ran no verify this window" and "the laptop's verifies took
0.0 minutes" are different findings, and reading the first as the second
is the most consequential misreading this report can produce. A real
measured zero (four complete day buckets in which nothing landed) does
print as `0.0`. Two lines exist to keep that honest: a host that ran
verifies but appeared in no heartbeat is still listed, with `0 sample(s)`
and both sample-based estimators `n/a`, rather than dropped; and if the
lead-time split fails to decompose for some landing, a `WARNING …
NEGATIVE finalize+CAS residual` line names the count instead of letting
it average away inside the residual percentile. *(e) Reading the
lead-time split.* For every landing with an in-span dequeue, lead =
pick-up delay + re-queued + verify + finalize+CAS. The pick-up delay ends
when the merger takes the request, before any merge, host or verify;
`scripts/merge_evidence_readout.py` prints the wait to the first verify,
batch followers included. An internal re-queue
(`orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._requeue_request`,
reached from the dead-verify no-progress abort among its other callers)
emits no `merge_queued`, so it shows as a further `merge_dequeued` under
the same joined queue row. The time from the first to the last in-span
dequeue, the aborted attempts plus their re-queue waits, is reported as
re-queued, and verify counts only the landing attempt's `merge_verify`
rows. A dequeue stamped after the landing (a stale duplicate request
later found `already_merged`) belongs to no segment. Finalize+CAS still
holds the gap between the final dispatch and the start of its verify, so
read verify->land (the landing minus the landing attempt's last
`merge_verify`) for finalize time alone. Reports produced before task
5195 put the re-queue time inside finalize+CAS, so compare a dated
report's residual row only with one produced by the same script version.

### Stopping gracefully

Send `SIGTERM` to the **innermost `orchestrator` process**, not the shell
wrapper or the `uv` process:

```bash
pgrep -af 'orchestrator run --config'   # find the PID; the chain is bash → uv → orchestrator
kill <orchestrator_pid>
```

On `SIGTERM` the orchestrator: interrupts its main loop, cancels in-flight
agent tasks, then runs its shutdown `finally` block (finalizes metrics,
stops the in-process MCP server, shuts down the merge worker and
escalation server) before exiting. Task results are persisted
**incrementally** as each task completes — not batched at the end — so
completed work survives even an ungraceful termination. If child agent
subprocesses are left orphaned, kill them by specific PID; never use a
broad `pkill` pattern, which can hit other projects' orchestrators running
on the same host.

Stopping via `systemctl --user stop orchestrator-<name>.service` does the
same thing under the hood (systemd sends `SIGTERM`, waits up to
`TimeoutStopSec` before `SIGKILL`).

### The no-auto-discovery rule

There is no default project and no cwd-based discovery, anywhere in the
CLI. Every invocation needs an explicit `--config <path>` or an
`ORCH_CONFIG_PATH` environment variable pointing at that specific project's
`dark-factory-orchestrator.yaml`. Do not set `ORCH_CONFIG_PATH` globally in
your shell profile — it will silently redirect an unrelated invocation at
the wrong project. Prefer a per-project `.envrc` (direnv) instead, and note
that direnv isn't installed by default on a fresh host.

### Client feed

#### What the publisher is

One long-running `client-feed publish --config <policy>` per client project,
run as `client-feed@<name>.service`. Every pass writes that project's
client-safe evidence to its `out/` (`feed.jsonl`, `state.json`,
`cursor.json`) and reads its `in/` (`inbox.jsonl`, `engagement.json`), which
the client portal writes. `scripts/setup-host.sh` renders the unit from
`scripts/client-feed.service.template` and never enables it. To install or
refresh only this unit, use the targeted render under "Enabling an instance". The design is
`plans/client-feed-prd.md`; what the publisher may open and write is its
isolation invariant, §8.

#### The policy file

Each instance reads `~/.config/client-feed/<name>.yaml` (PRD §7.6). The schema
and every default live in `client-feed/src/client_feed/policy.py::Policy`. The
worked example for this repository is `client-feed/examples/dark-factory.yaml`.
From the checkout root:

```bash
install -D -m 0600 client-feed/examples/dark-factory.yaml ~/.config/client-feed/dark-factory.yaml
```

For a client project, install it under the project's name, then edit
`project_id`, `project_root`, `out_dir`, `in_dir` and `visible_globs`. The
publisher refuses to start on a file it cannot read, parse or validate, on a
`project_root` that is not the top of a git work tree, and on an `out_dir` that
is missing, a symlink, or not the running user's
(`client-feed/src/client_feed/policy.py::PolicyProblem`).

#### The two directories

| Directory | Owner:group | Mode | Written by |
|---|---|---|---|
| `<root>/<name>/out` | `leo:scoping-intake` | 2750, setgid | the publisher; its files are 0640 (`client-feed/src/client_feed/feed_io.py::FILE_MODE`) |
| `<root>/<name>/in` | `scoping-intake:scoping-intake` | 2750, setgid | the portal; Leo reads it through the group |

`<root>` is `/var/lib/scoping-intake-feeds` unless moved, and `scoping-intake`
is the portal account's group. The portal repository creates both directories
(`sudo ~leo/src/scoping-intake/deploy/install.sh feed <name>`), and the portal
PRD owns them. The authoritative layout is that repository's
`deploy/README.md` §"Feeds". If the root moves, point the policy's `out_dir`
and `in_dir` at the new paths and restart the instance.

`install.sh` adds Leo to the group (`usermod -aG scoping-intake leo`). The
publisher's user units see the new membership only once Leo's user manager
restarts. A reboot restarts it; with linger on, logging out does not.
`sudo systemctl restart user@$(id -u).service` also restarts it, but that
stops every user unit, the orchestrators and fused-memory included, so treat
it as a fleet restart and drain first (§8). To check, and to keep the units
running without a login:

```bash
systemd-run --user --pipe --wait id -nG   # must list scoping-intake
loginctl enable-linger leo
```

#### Enabling an instance

From inside the main checkout (`/home/leo/src/dark-factory`), never a task
worktree: the render writes the checkout it runs in into the unit's
`WorkingDirectory`, and the unit runs that tree's `.venv`.

```bash
# render client-feed@.service with the arguments setup-host.sh §7a passes; enables nothing.
# Writes nothing if uv is not on PATH (an empty --uv-path renders an ExecStart systemd rejects):
command -v uv >/dev/null || { echo 'uv is not on PATH' >&2; false; } \
  && repo="$(git rev-parse --show-toplevel)" \
  && python3 "$repo/scripts/render_systemd_unit.py" --unit client-feed \
       --template "$repo/scripts/client-feed.service.template" \
       --repo-root "$repo" --uv-path "$(command -v uv)" \
       --output ~/.config/systemd/user/client-feed@.service \
  && systemctl --user daemon-reload
# install the policy (above), then publish one pass; a refusal prints on stderr and exits 1:
uv run --no-sync --project client-feed client-feed snapshot --config ~/.config/client-feed/<name>.yaml
systemctl --user enable --now client-feed@<name>.service
systemctl --user cat client-feed@<name>.service                # the template, repo root and uv path substituted
systemctl --user show -p ExecStart client-feed@<name>.service  # --config resolved to ~/.config/client-feed/<name>.yaml
journalctl --user -u client-feed@<name>.service
```

The unit runs `uv run --no-sync`, so the shared `.venv` must already hold
`client-feed`. setup-host's sync installs it, and so does
`scripts/sync-orchestrator-env.sh`. After a template change, re-run the render
command above and restart the instance. Do not use a full
`scripts/setup-host.sh` run just for this: it restarts fused-memory
(`systemctl --user stop fused-memory`, then start) whenever `fused-memory/.env`
exists, which bounces the server behind every orchestrator, the dashboard and
MCP sessions. A clean stop exits 0. A refusal exits 1, and systemd
retries it with a 5s→60s backoff until the cause is fixed.

#### The defect filer

One `client-feed file-defects --config <policy>` per client project, run as
`client-feed-filer@<name>.service`. It reads the project's `in/inbox.jsonl`
and files each portal `defect_reported` line in that project, through
fused-memory, as a fix task plus the human gate it waits on
(`plans/client-feed-prd.md` §14). What it may open, connect to and write is
its isolation invariant, §14.5. `scripts/setup-host.sh` renders the unit from
`scripts/client-feed-filer.service.template` beside the publisher's, and never
enables it.

It reads the same policy file as the publisher. That file must carry a
`filer:` block, whose schema and defaults live in
`client-feed/src/client_feed/policy.py::FilerPolicy`:

- `state_dir` is required and has no default. Use
  `~/.local/state/client-feed/<name>/filer/`, owned by Leo. It must lie
  outside `out_dir`, `in_dir` and `project_root`. That rule is checked again at
  start with every symlink resolved, before the directory is made (mode 0700)
  and after. The directory holds only `filer.lock` and `cursor.json`. The
  cursor is an optimisation: every report is re-derived from the task store,
  so a deleted cursor re-reads the inbox from its start and files nothing
  twice.
- `auto_dispatch` stays `false` until gate σ5 flips it. While it is false,
  every fix waits on a gate.

The filer runs no git, so unlike the publisher it does not check the
`project_root` git work tree or `out_dir`. It refuses a policy without a
`filer:` block, and a `state_dir` that reaches one of the three directories.
Each refusal exits 1.

One filer holds a state dir at a time, through an exclusive lock on
`filer.lock`. A second filer on the same policy, the unit or a hand run,
exits 3 (`client-feed/src/client_feed/cli.py::EXIT_LOCK_HELD`) before it makes
any request. To run one by hand, stop the instance first.

- `--once` runs one pass and prints its report as JSON. It exits 0 even when
  a report could not be filed. Such a report is named under `unconverged`, by
  the refusing tool and its code, and is retried on the next pass. Each entry
  there also carries its record's `attempts`, `last_tool` and `last_code`, and
  `stalled` (see "A stalled ref" below). An
  unreachable fused-memory exits 1. The loop instead counts it as a
  transient pass and backs off.
- `--check` is σ4's install check. It takes the lock and handshakes with
  `fused_memory_url`. It names any tool of the closed set
  (`client-feed/src/client_feed/filer_tools.py::CLOSED_TOOLS`) the server does
  not list. It looks up `portal:<project_id>:check:1`, a ref the portal never
  mints. Then it prints the calls one pass would make over the inbox: reads
  performed, writes withheld. It writes nothing but the lock file, and stores
  no cursor. It exits 0 only when every tool is listed, nothing refused, and
  no stored ref is stalled.

Inbox lines that fail the inbox contract are logged as a WARNING with their
byte offsets, never their text: such a line may carry raw client text.

Before enabling the filer for a live client, Leo confirms σ4's six checks
(`plans/client-feed-prd.md` §14.8, row σ4):

1. The portal runs as its dedicated account.
2. P2's check passes on this host.
3. A probe from the portal account to the fused-memory URL, and to every
   escalation port named in the registered projects'
   `dark-factory-orchestrator.yaml`, is refused.
4. The client project's orchestrator is running and its L2 queue is watched.
5. Its feed declares criteria.
6. `client-feed file-defects --config <policy> --check` passes.

Then, from inside the main checkout, as for the publisher:

```bash
# render client-feed-filer@.service with the arguments setup-host.sh §7a passes; enables nothing.
# Writes nothing if uv is not on PATH (an empty --uv-path renders an ExecStart systemd rejects):
command -v uv >/dev/null || { echo 'uv is not on PATH' >&2; false; } \
  && repo="$(git rev-parse --show-toplevel)" \
  && python3 "$repo/scripts/render_systemd_unit.py" --unit client-feed-filer \
       --template "$repo/scripts/client-feed-filer.service.template" \
       --repo-root "$repo" --uv-path "$(command -v uv)" \
       --output ~/.config/systemd/user/client-feed-filer@.service \
  && systemctl --user daemon-reload
# check the install; it prints its report as JSON and exits 1 on any problem:
uv run --no-sync --project client-feed client-feed file-defects --config ~/.config/client-feed/<name>.yaml --check
systemctl --user enable --now client-feed-filer@<name>.service
journalctl --user -u client-feed-filer@<name>.service
```

A report Leo rules on in the portal arrives as a `defect_ruled` line
(decision 14). The filer then acts on its own fix and gate only. What it writes
on the fix's defect depends on where that defect stands:

- A defect still open is withdrawn as not a defect, and Leo's acceptance is
  recorded.
- A defect already proven is not withdrawn, and neither is one already exempted
  or pending on another closure. The state machine lets a closure leave only an
  open defect, and no closure may follow a proof
  (`shared/src/shared/defects.py::DEFECT_TRANSITIONS`). So the filer makes no
  defect write and logs a WARNING naming the ref.

In every case a pending fix is still cancelled, a started fix is left running,
and a done fix is left untouched. The gate is cancelled after the fix's step,
because cancelling a gate first would release the fix.

**A stalled ref.** Every refusal that a retry alone will not clear counts an
attempt against the ref in `cursor.json`'s `refs`, at whichever step it came,
filing or ruling. Transport, HTTP-status and reconciliation-backlog refusals
do not count; the loop backs off for those instead. The record names the
refusing tool (`last_tool`) and its code (`last_code`), and is dropped once
the ref converges. Its `restatements` counts only the refusals of the fix's
restatement: the typed-facts fallback is taken once those reach
`client-feed/src/client_feed/filer.py::FALLBACK_AFTER_RESTATEMENTS`, or at
once for a fallback-class code. Refusals at any other step move `attempts` and
the stall, never the fallback. At
`client-feed/src/client_feed/filer_state.py::STALLED_AFTER_ATTEMPTS` attempts
the ref is stalled. Each pass then logs it at ERROR rather than WARNING, and
still retries it at the normal interval, so it converges on the pass after its
cause is cleared. The ERROR line names that cause, the record's `last_tool` and
`last_code`, before the refusal of the pass itself: a transient refusal of a
stalled ref leaves its record, and so its cause, unchanged.

```bash
journalctl --user -u client-feed-filer@<name>.service -p err
```

With the instance stopped, `--check` names the stored stalled refs under
`stalled`, each with its last tool and code, and exits 1.

`FALLBACK_AFTER_RESTATEMENTS` and `STALLED_AFTER_ATTEMPTS` are equal, so a ref
refused only at its restatement reaches the stall on the pass that first takes
the fallback. If a later step of that pass is refused too, the ref is logged
as stalled before its fallback has had a pass of its own.

Two refusals stall a ref until an operator acts:

- `commit_planning` refused `deferral_invalid`: another hold, not the filer's
  planning hold, sits on the fix or its gate, and `commit_planning` releases
  only a planning hold. Check who holds it. Once it may go, release it with a
  plain `set_task_status pending`.
- `set_task_status` refused `FollowupHolderProtectedError`: the fix or gate is
  its project's follow-up holder. Cancelling it releases every held follow-up,
  which is a human act made with `release_holder`.

A report the filer has not filed in time shows as the `filer` source under
"Reading the heartbeat's degraded list" below.

#### Reading the heartbeat's degraded list

```bash
uv run --no-sync --project client-feed client-feed dump-state --out-dir <out>
```

prints the fold of the feed. Its `degraded` is the last heartbeat's list of
`{source, reason}`, and its `as_of` is that heartbeat's time. An empty list is
healthy; an `as_of` older than a few intervals means the publisher is not
running. The sources are `client-feed/src/client_feed/contract.py::Source`.
What a degraded source holds back is stated in `plans/client-feed-prd.md`
§12:

- `engagement`: reveals are disabled for the pass (δ entry (d)).
- `inbox`: the inbox offset is held (δ entry (e)), and so is the defect
  scan's `defect_scan_offset`. `pending_reports` gains no new report, but it
  still loses any report whose carrier appears.
- `filer`: a `defect_reported` line older than `filer_grace_seconds`
  (`client-feed/src/client_feed/policy.py::Policy`, default 600) still has no
  non-deferred carrier. The reason names each such ref, and the report waits
  in `cursor.json`'s `pending_reports` until its carrier appears or a
  `defect_ruled` line rules it. It is raised while the engagement is unusable,
  and while `tasks` is degraded, too. A second reason, `… waiting on a deferred
  gate past …`, names a filed report whose unfinished fix depends on its gate
  while that gate is still `deferred`, so the gate is never dispatched to Leo's
  L2 queue. Such a ref waits in `cursor.json`'s `deferred_gate_reports` from
  the first pass that saw it so, until the gate leaves `deferred` or the fix
  finishes. It too is kept while `tasks` is degraded (PRD §12, 2026-11-26,
  task 11885).
- `git`: a merge commit git cannot read holds the landing batch (γ entry (f)).
  Unparseable git output and a timed-out `git cat-file --batch` read degrade
  `git` too (task 7484 entry (c)).
- `archive`: only that run's archived details are lost (γ entry (f)).
- `tasks`, `events`: rows that cannot be projected are counted as
  `skipped N rows: …` (γ entry (f)).

The same failures are WARNING lines in the unit's journal.

#### Rolling back the publisher

1.0 code refuses a 1.1 `cursor.json`, because `Cursor` is `extra='forbid'`
(`client-feed/src/client_feed/feed_io.py::Cursor`), and then restarts every
source from the beginning. So before starting 1.0 code, stop the instance and
delete the `defect_scan_offset`, `pending_reports` and `deferred_gate_reports`
keys from `out/cursor.json`, keeping the file 0640. Rewriting it in place keeps
its mode and owner:

```bash
systemctl --user stop client-feed@<name>.service
python3 -c 'import json, sys; p = sys.argv[1]; c = json.load(open(p)); c.pop("defect_scan_offset", None); c.pop("pending_reports", None); c.pop("deferred_gate_reports", None); open(p, "w").write(json.dumps(c))' <out>/cursor.json
```

1.0 code refolds the `state.json` a 1.1 publisher wrote from the feed. A
`defect_filed` line is an unknown type to it and is skipped. A heartbeat whose
`degraded` names `filer` is not skipped: `filer` is not a 1.0 `Source`, so 1.0
code refuses to open a feed holding one, with a contract violation at that
line. Roll back only while `grep -c '"source":"filer"' <out>/feed.jsonl`
prints 0; once a heartbeat has named `filer`, fix forward instead.

Rolling back to a feed 1.1 build from before task 11885 needs the same stop and
one key popped. Every cursor a later build writes carries
`deferred_gate_reports`, as `{}` when nothing is held, and the earlier build's
`Cursor` refuses that key whatever it holds. The other two keys are 1.1 keys,
so they stay. The `filer` caveat above does not apply: `filer` is a `Source` in
every 1.1 build.

```bash
systemctl --user stop client-feed@<name>.service
python3 -c 'import json, sys; p = sys.argv[1]; c = json.load(open(p)); c.pop("deferred_gate_reports", None); open(p, "w").write(json.dumps(c))' <out>/cursor.json
```

#### The isolation check

The isolation gate is ζ's `client-feed/tests/test_isolation.py` (task 6973;
PRD §10 row ζ, B1, B2, B15 and B22). The deployment canary is the portal
repository's `deploy/README.md` §"Check": step 4 (the portal account cannot
list `/home/leo`) and step 7 (the canary feed).

#### What evidence exists

- Test and criteria evidence exists for pytest projects only: junit
  injection is pytest-only (PRD §2).
- Per-test results for merge runs exist unless the client project's
  `dark-factory-orchestrator.yaml` opts down to
  `merge_verify_breadth: scoped`. On such a project only task legs carry
  `test_results`.

---

## 4. Watching a run

### The standing `/escalation-watcher` session

For any project running unattended, keep one long-running
`/escalation-watcher` Claude Code session open per project. Its loop:

1. Claims a single-owner lease for that project (so two watcher sessions
   never fight over the same queue).
2. Re-arms a background watcher process, then drains
   `get_pending_escalations(level=2)` — only L2 items; L0/L1 are handled
   automatically inside the orchestrator itself.
3. Handles each pending escalation, dispatching by category:
   - `review_issues` / `task_failure` / `wip_conflict` / `unmerged_state` /
     `stash_failed` / unmatched `dependency_discovered` / blocking
     `cleanup_needed` → spawn an interactive `/unblock` session via `/spawn`.
   - `scope_violation` / matched `dependency_discovered` → resolve
     directly.
     - A `scope_violation` **cancel-children residue record** (one per
       cancelled parent whose children were never dispositioned;
       `cancel_children` lists them; `suggested_action`
       `/cancel-with-children <parent> --late`) is resolved by
       `/cancel-with-children <parent> --late` (a terminal-less session
       invokes it through the Skill tool), then
       `resolve_issue(action='close_only')`, never `abandon`. It is filed
       at L1, but the L1 `escalation-watcher-auto` rotation cannot run the
       skill (it holds no Skill tool and no `set_task_status`), so it must
       reach this session at L2: the rotation promotes it to a 1-member L2
       per parent. Close that L2 after the late run; its cascade closes the
       residue record.
   - `design_concern` / `risk_identified` → always a human judgment call —
     never auto-resolved.
4. Waits for the next escalation to fire (or for a spawned sub-agent to
   finish), heartbeats its lease, and repeats.

**Inspecting and repairing a watcher lease.** Use the `lease-show` verb, not
`cat` — the lease body carries the holder's slug/pid and an immutable
`start_ts`, but the heartbeat is the file's **mtime**, so `cat` alone cannot
tell you whether a holder is still beating:

```bash
python3 orchestrator/src/orchestrator/session_registry.py lease-show --name watcher-df
```

It prints `key=value` lines — `state`, `holder_slug`, `holder_pid`,
`holder_pid_alive`, `heartbeat_ts`, `heartbeat_age_secs`, `reclaimable`,
`holder_record`, and `holder_record_slug` when the body carries one —
computed by the same reader `lease-claim` decides with, and never touches the
lease. A lease is stale only when the holder pid is dead **and** the heartbeat
is past `LEASE_HEARTBEAT_TTL` (2h); a live holder is never reclaimable however
quiet it has been.

`lease-claim`'s `holder_liveness=<none|held|orphaned>` line is a **pid check
only** — `orphaned` means the pid recorded in the lease body is not running,
nothing more; `none` means the claim was acquired and there is no contending
holder at all. Treat `orphaned` as one diagnostic, never as grounds to
force-release on its own: a quiet-but-live holder that reads as dead is the
duplicate-spawn incident. `holder_record=<unlinked|absent|unreadable|active|exited>`
(printed by both `lease-claim` and `lease-show`) is the second, independent
axis: the state of the holder's session-registry record, found through the
`record_slug` the lease body carries. `exited`/`absent` corroborate an
`orphaned` pid, and `unlinked` (a lease claimed before that field existed) is no
evidence either way. `lease-claim` also prints `slug=<resolved>`: the slug the
CLI derived for **this caller**, never the holder's. It is a diagnostic to
compare against `lease-show`'s `holder_slug` when a later heartbeat comes back
`result=refused`, not a value to carry into a later verb, and it is printed on
the fail-open `decision=proceed` path too, where `holder_liveness=` is not
(`orchestrator/src/orchestrator/session_registry.py::_run_lease_claim`).

A holder whose lease body says `holder_pid=0` claimed it on the **degraded**
pid path: from a shared `claude agents` host, whose pid outlives every session
it hosts and so cannot vouch for one, or with `$CLAUDE_PID` unset, which since
4248 also needs an explicit `--slug` to claim at all. The CLI records 0, a
never-alive sentinel, and logs a WARNING
(`orchestrator/src/orchestrator/session_identity.py::lease_liveness_pid`).
Such a lease is protected only by its heartbeat and always reads `orphaned`;
that is deliberate, because recording some other durable pid (the shell)
instead would make it unreapable forever.

`lease-heartbeat` and `lease-release` act only for the lease's holder and
**refuse** anyone else (`result=refused`, nothing touched), so no session can
evict another's lease or keep a stranger's alive. The holder is identified by a
slug the CLI derives afresh on every lease verb
(`orchestrator/src/orchestrator/session_leases.py::default_lease_slug`;
`watcher-df-1430433` is a typical one, and `lease-claim`'s `slug=` line shows
yours). Pass `--slug` only as an operator override. When the slug cannot be
derived and no `--slug` is given, all three lease verbs exit 2 naming the
unusable variable, rather than invent a token that a second degraded session
would share. `--force` is the deliberate operator-recovery override: it acts
anyway and logs at WARNING naming both the forcing slug and the displaced
holder.

`result=absent` differs by verb: on a **release** it is plain idempotence, but
on a **heartbeat** it means that session's lease is gone (reaped, or
force-released by you) and the session is now running un-leased — a duplicate
can claim the name freely. Both watcher skills tell a heartbeating session to
re-claim on `absent` rather than continue; if you force-release a live
watcher's lease, expect it to re-claim on its next cycle.

**Rollout note (tasks 3994, 4248).** Between 3994 and 4248, a
`lease-heartbeat`/`lease-release` with no `--slug` exited 2 (argparse) instead
of mutating. Since 4248 such a call derives the slug, so it no longer exits 2
whenever the session's identity resolves, and exit 2 now means the slug is
underivable. A derived slug that does not match the holder's is still
`result=refused`. For the two watcher leases (`watcher-<project>`,
`recon-watcher-<project>`) the derived slug is byte-identical to the one the
skills used to build in shell, so an in-flight watcher keeps its lease.
`/unblock`'s slug changed shape, from `unblock-<project>-<TASK_ID>-<pid>` to
`unblock-<project>#<TASK_ID>-<pid>`, so a pre-4248 `/unblock` that releases
without a slug gets `result=refused`: loud and non-destructive. Its recovery is
the one-time rollout note in
`skills/unblock/SKILL.md`'s release step (pass the original `--slug`, or wait
for the lease to go stale). Any watcher session still running on the pre-3994
prescription must be **restarted** so it re-reads its skill. Nothing is
stranded — a lease that stops being heartbeated, or whose release is refused,
becomes reapable by the same rule as any other: once its holder pid is dead
**and** its heartbeat is past `LEASE_HEARTBEAT_TTL`. A pre-4248 `/unblock`
lease from a non-hosted session records that session's long-lived
`$CLAUDE_PID`, so a refused one lingers for as long as that claude process
lives, and up to the TTL after.

Its priority order when triaging is: infra stability first, software
quality second, task progress third. Clear-cut issues get acted on
immediately; ambiguous-but-consequential ones are left pending with a
recorded decision rationale and a digest entry rather than guessed at.

**Merges never block the watcher.** Merge requests it issues use the same
bounded `wait_secs=100` submit → poll protocol as everything else (§5) —
the watcher polls with backoff rather than sitting on an unbounded wait.

**AFK mode.** When you've told the watcher (or it's inferred) that no
human is at a terminal, `task_failure` / `review_issues` escalations route
through the **B3 low-risk gate** instead of spawning an interactive
`/unblock`:
- The gate first runs a read-only `unblock-auto` investigation, which
  returns a risk-labelled fix proposal (`risk_label`, `files_referenced`,
  proposal text).
- If the proposal is **fresh** and labelled **`low`** risk, the watcher
  launches `/unblock-low-risk` as a background sub-agent: it re-derives
  the fix, applies it scoped to the referenced files, runs the project's
  verify suite, and merges through the queue — aborting cleanly (leaving
  the escalation pending) on any doubt: non-low risk, a stale proposal,
  scope creep, a rebase conflict, a verify failure, or any merge-queue
  outcome other than `done`. A merge the worker has already picked up is
  never cancelled at the sub-agent's 20-minute polling ceiling: the
  sub-agent hands its `request_id` back to the watcher, which resumes
  polling it to terminal in a fresh background sub-agent. Only an entry
  still queued at the ceiling is cancelled. A submission superseded by a
  successor that has not resolved by the ceiling is handed back and
  resumed the same way, never cancelled.
- Anything else (drift, an aborted low-risk attempt, a capped budget) is
  left pending, written to the project's `afk-digest.md`, and recorded as
  a decision for the next human return-triage pass. A handed-off merge
  still live after the resume backstop is left pending the same way, with
  a decision record, and is never cancelled.
- `unblock-low-risk` never touches main directly, never skips verification,
  and never retries — one clean attempt or a pending escalation. A resume
  is not a retry: it never resubmits or re-charges.

### `/recon-escalation-watcher` for the reconciliation queue

fused-memory's own reconciliation harness runs a **separate** escalation
queue on port **8103** — integrity findings about the memory/task
reconciliation process itself (`recon_integrity_issue`, `recon_failure`,
`recon_stale_run`), not orchestrator task-pipeline escalations. Keep a
`/recon-escalation-watcher` session running per fleet (it watches the one
shared fused-memory instance, not per-project) — it is the **sole**
closer of this queue; the reconciliation harness never resolves its own
findings.

### Dashboard

The dashboard (typically `http://127.0.0.1:8080`, a shared process for the
whole fleet) covers every registered project. Every few seconds the browser
polls only the endpoints the open tab renders, plus an always-on set behind
the rail badges, the topbar and the filters, whose task counts come from
`/api/v2/dashboard/tasks?projection=census`. Switching tabs fetches the
newly-needed data at once. It presents these tabs: **Overview**, **Orchestrators**, **Tasks**, **Scheduler**,
**Curator**, **Performance**, **Memory**, **Reconciliation**, **Merge
Queue**, **Costs**, **Burndown**, **Escalations**, **Analytics**
(escalation analytics), and **Quality**. It's read-only situational awareness across the
whole fleet at a glance — reach for direct MCP reads (below) when you need
a specific answer right now.

#### Quality tab

The **Quality** tab shows one project at a time, over a window counted in landings (100, 300 or
all), not in days. Opening it, or changing the project, window or module, reads
`GET /api/v2/dashboard/quality?project=&window=&module=` once; the tab is never polled. The project
selector starts at the first configured project and remembers the last one chosen in the browser's
localStorage (`df.quality.project`). Every figure comes from `data/burndown/quality.db`, which the
dashboard's 600 s quality loop fills from each project's runs.db and git, its quality-metrics
snapshot files and `dashboard/regime-markers.yaml`
(`dashboard/src/dashboard/loops.py::quality_loop`; `plans/quality-dashboard-prd.md` decision 14 and
its β Correction).

Each section and where its rules live (decisions are in `plans/quality-dashboard-prd.md`):

- **Headline tiles**: always the last 100 measured landings, whatever the window (decision 13).
- **Outcomes**: decisions 3–4. **Change cost** and its cost model: decisions 5–8 and the served `cost_model`.
- **Before / after each marker**: decision 13. **Modules**: decision 6; a row click re-reads with `?module=`.
- **Snapshots**: decision 20 and its ι Correction. The files come from §"Nightly quality snapshot (03:45)".
- **Markers** on the charts: decisions 11–12 and §Contract → Markers, Correction (δ). Curated entries,
  artefact ranges among them, live in `dashboard/regime-markers.yaml`.

This runbook restates no counting rule. Each metric serves its own `rule` (decision 22), shown as the
panel caption and the tile tooltip. The producers are `shared/src/shared/quality_series/rows.py::Outcomes`
and `::Cost`.

Reading the states (decision 15, Correction (γ)):

- **stale** names its cause: "N landings not yet sampled" (cleared by the next tick), the reason of a
  gap sample that followed the newest value, or a value sample older than the freshness bound.
- **unknown** is never a zero. Either the source has not written for this project ("no producer has
  written here"), or the reason names too few measured landings, or the project has only gap
  samples. A root with no runs.db shows the gap's reason verbatim.
- The line under the headline tiles is decision 1's git first-parent cross-check. It reports the newest
  sample's counts, not the window's.

The PRD's "Boundary-test results" section holds the live evidence for each of these behaviours.

#### Payload budgets

Every dashboard API request has a byte budget, so payload growth fails a
check instead of a browser tab. The budgets live in one table,
`dashboard/src/dashboard/payload_budgets.json`. Each entry is one REQUEST
(a path plus its query), and its budget is the last entry of its `history`.

- **The history is append-only.** To raise OR lower a budget, append
  `{budget_bytes, task, reason}`. Never edit, reorder or delete a recorded
  entry: the verify lane compares the table against the merge base and
  refuses that. The table's `_README` states the headroom convention.
- **Exemptions are for templated routes only**, each with a reason. Today
  that is two routes, the per-task prose route and the per-escalation record
  route. Every literal GET route under `/api/v2/dashboard/` must carry an
  entry.

There are two enforcement points:

1. **Pre-merge**: `dashboard/tests/test_payload_budget_sweep.py` serves
   every entry through the real app over a synthetic fleet sized to the live
   census. It fails on an overage, and on a budget that is slack against the
   fleet.
2. **Live**: `scripts/check_dashboard_payload_budgets.sh`, a launcher for
   `dashboard/src/dashboard/payload_check.py`, measures the running
   dashboard. Exit codes: 0 means within budget; 1 means over budget; 2
   means the instrument failed (unreachable, timeout, non-200, a request not
   reached before the run deadline, unreadable table, or the checker itself
   raised). It runs daily as the `dashboard-payload-budgets` recurrence
   chain. The fixture sweep cannot see organic growth from more tasks
   existing; this check is what sees it.

**Reading a failed link.** A link that exits non-zero files a born-at-L2
`milestone_check_failed`. The checker prints one line per request, then each
overage with its largest leaf fields and the task and reason behind the
current budget, worst overage last, then a JSON summary. The detail keeps
only the last 2,000 characters of that output. So what reliably survives is
the summary and usually the worst overage just above it. The summary names
the worst ratio and the over-budget requests, as many as fit its
`dashboard/src/dashboard/payload_check.py::SUMMARY_MAX_CHARS` cap, then
`+N more`. One overage runs to 1,100-1,400 characters, so the per-request
lines and every other overage are usually cut. For the full report, run
`scripts/check_dashboard_payload_budgets.sh` by hand. The remedy is one of:

- shrink the payload; or
- merge a raise appended to that request's history, naming your task and
  why the larger size is right.

Then resolve the escalation. That re-runs the check, and the chain moves on
only when it passes.

**The seed link** is task 10120, filed by task 5835 on 2026-11-14 for a
first run at 18:15 UTC. It could only be filed once the script was on
main, because `deterministic_task_guard` rejects a `before_done.script`
that does not exist yet. The seed is only the first link: every link
carries the recurrence key `dashboard-payload-budgets`, and the `chains`
section of `/api/v2/dashboard/invariants` names the chain's current link
and its state. The hourly re-mint sweep repairs a broken chain, so file a
new seed only for a chain that has ended (its current link `cancelled`).
The link's metadata:

```
task_kind:   deterministic
milestone:   {mode: dated, at: <first run>}
before_done: {kind: predicate, script: scripts/check_dashboard_payload_budgets.sh, timeout_secs: <payload_check.py::PREDICATE_TIMEOUT_SECS>}
recurrence:  {key: dashboard-payload-budgets, interval_secs: 86400}
```

The checker bounds itself. Each request is bounded end to end, connect to
last byte, by `--timeout` (60 s by default). The whole run is bounded by
`--run-deadline`, whose default,
`dashboard/src/dashboard/payload_check.py::RUN_DEADLINE_SECONDS`, is
`PREDICATE_TIMEOUT_SECS` less a margin for start-up and one overage
breakdown. A request not reached before the run deadline is NOT MEASURED,
exit 2. So a stalled dashboard ends in the checker's own exit 2, never a
no-verdict `ScriptTimeout`, however many requests the table holds. Seed the
link with exactly
`dashboard/src/dashboard/payload_check.py::PREDICATE_TIMEOUT_SECS` as
merged: a smaller `timeout_secs` re-opens the no-verdict case. Minting renews
the chain every interval. See
`docs/task-authoring.md` §6 for the predicate contract and §6.1 for
recurring chains.

### Claimant-invariant gauge

`GET http://127.0.0.1:8080/api/v2/dashboard/invariants` returns one record
per root on the dashboard's roster, read directly and read-only from that
root's `tasks.db`. The record shape is
`dashboard/src/dashboard/data/root_invariants.py::RootInvariants.to_wire`,
with `terminal_tier`, `hygiene_tier` and `chains` sections, and the
per-project chip in the **Tasks** tab renders it. The contract is E-1 of
`docs/prds/claimant-invariant-detection.md`.

**Blind is never clean.** A `status: blind` root makes no count claim (its
tier sections are `null`), and its `error` names the cause: `tasks.db` not
found, could not be opened read-only, a scan error, or `scanned 0 rows`. A
curl or HTTP failure means there is no reading at all. Neither is ever a
zero (detection PRD D-2).

**What to act on.** A nonzero `terminal_tier.unledgered_count`, or a blind
root. Ledgered rows are sanctioned C4-E2 exceptions and need nothing;
neither does the hygiene tier. The digest to read, what counts as a
finding, and how to triage and file one are stated once, in
`skills/_shared/reading-the-invariants-gauge.md` — read them there.

To look at the rows behind a finding, run the ζ census from the main
checkout:

```bash
cd /home/leo/src/dark-factory
uv run --project fused-memory python scripts/clear_leaked_claimants.py --project-root <root> --json
```

The default dry run is read-only and never dials MCP. `--apply` clears the
terminal tier's claimants through `set_task_claimant` (`--repair-hygiene`
adds the hygiene tier). Exit 3 means nothing was read. Run the script
directly, never via `python -m`.

The census reports sanctioned C4-E2 exceptions separately: a terminal row
whose `metadata.claimant_exception` names its claimant is tier `ledgered`.
So the census `terminal` tier is the same set as the gauge's unledgered rows.
`--apply` never writes a ledgered row. A row that becomes ledgered between
the census and the write is skipped as `skipped_changed_under_us`.

**The mint-time tripwire.** A `set_task_claimant` write that stamps a
claimant onto a terminal row logs an ERROR whose discriminator is
`claimant_stamped_on_terminal`. Find it in the fused-memory journal with a
bounded window (`--grep` reads every line the unit logged in it, so a wide
window is slow):

```bash
journalctl --user -u fused-memory --since -1h --no-pager -o cat --grep claimant_stamped_on_terminal
```

Exit 1 means no matching line, which is an answer, not a failure. The stamp
is journal-only and retention is short; the gauge and the census stay
authoritative.

**The re-arm trigger.** There is deliberately no unattended alarm. Any
observation, after ζ's repair has cleared the pre-existing residue, of a
nonzero unledgered terminal tier mandates that the observer file ε.2, the
escalation-grade alarm, at observation time. Its shape is pre-chosen in
detection PRD D-7. The recorded downgrade is C4-E7 of
`docs/prds/claimant-invariant-enforcement.md`.

### A workflow that makes no progress (`workflow_progress_stalled`, task 3171)

The orchestrator's `progress-age` background service watches every held
workflow slot for progress. Every 15 minutes it reads the newest runs.db
event each slot's task wrote in the current run. It ignores the detector's
own `workflow_progress_stalled` rows. The age counts from that event, but
never from earlier than the slot's grant (`SlotLease.granted_at`), so a
re-dispatch does not inherit the last slot's silence. Nor does it count from
earlier than the end of a fleet-wide usage pause. While
`UsageGate.is_paused` holds, the service files nothing, and the first pass
after the pause floors every age at that pass. The phase is the newest
`phase_enter` inside the slot. A pause only postpones a filing: it
never resolves an open alarm. The service resolves one when the task's
silence is back under its threshold: the task wrote an event, or a reload
raised that phase's threshold above the silence. It also resolves one when the
task leaves its slot. The resolution states the silence it measured; it never
claims the task progressed.

A task whose agent call waits on the allowance reserve (`UsageGate.reserve_waits`)
is not silent: the usage gate owns that wait until the reserve's release time.
Its silence counts from the latest pass that saw it waiting, never later than
that release. Unlike a pause, seeing the wait resolves an open alarm, because it
is evidence about this one task; the resolution names the reserve account and
its release time. A wait still open more than a threshold past its release
files a stall that names the wait: the gate should have released it by then.
The all-capped park is the fleet pause above; a per-model scope park is not
excused. Slots held by reserve waiters are the `reserve_slot_wait`
escalation's concern (task 10431), not this detector's.

**Why not the claimant.** The detector never reads `claimant_run_id` or
`heartbeat_at`. The claimant lease
(`orchestrator/src/orchestrator/claimant_lease.py::ClaimantLease`) refreshes the
heartbeat from one per-process loop, so it stays fresh while the workflow body
waits forever. So a workflow can be alive, heartbeating and doing nothing. Every other stranded-work
sweep keys on liveness and calls that slot live: stranded reconcile and the
stranded-blocked redispatch check for a live claimant, and the orphan-L0 reaper
checks for a registered slot. This is the one signal for that quadrant.

**Thresholds.** Each is a green-tier knob, so a reload applies it from the next
pass:

| phase | knob | default |
|---|---|---|
| `escalated` | `progress_age.escalated_threshold_secs` | 6h |
| `verify`, `merge`, `merge-deferred` | `progress_age.queue_wait_threshold_secs` | 72h |
| every other phase, or no phase yet | `progress_age.threshold_secs` | 12h |

These figures come from in-slot event gaps measured on 2026-12-07: DF runs.db
since 2026-10-01 (160k gaps) and reify runs.db since 2026-07-01 (205k). A gap is
the time between consecutive events of one task in one run, inside its
`task_started`..`task_completed` window. Each gap is keyed by the phase of the
latest `phase_enter` before it. The table gives the count of gaps longer than N
hours:

| phase | DF | reify |
|---|---|---|
| plan | 4h:66 6h:53 8h:40 12h:3 16h:0 | 6h:20 12h:3 16h:0 |
| execute | 4h:24 6h:7 12h:0 | 6h:30 12h:5 24h:3 |
| review | 4h:27 6h:23 12h:2 16h:0 | 6h:90 12h:31 24h:4 |
| verify | 12h:22 16h:5 24h:0 | 24h:208 36h:62 48h:21 72h:1 |
| merge | 12h:177 24h:37 36h:4 48h:0 | 24h:57 36h:19 48h:9 72h:0 |
| escalated | 4h:2 6h:1 12h:0 | 4h:6 6h:4 8h:3 12h:2 24h:1 |

What the measurement found, and why each default sits where it does:

- **Escalated, 6h.** Four gaps ended in a `phase_exit` at a restart, the strand
  signature: reify 5321 (35.5h), 5189 (20.5h), 5583 (10.6h) and 5424 (7.6h).
  The longest benign escalated wait was 5.3h (DF 4899; reify 5017 waited 5.0h).
  6h catches all four strands and pages on no benign wait in either corpus.
- **Agent phases, 12h.** Every DF agent-phase gap over 6h falls in a few
  fleet-wide episodes. On 2026-11-10 at 23:49, for example, 17 tasks stalled in
  the same minute for about 11h, with no `invocation_end` anywhere in the fleet
  in that window. reify's long gaps cluster in the same hours (11-03, 11-07,
  11-24, 11-30). Hypothesis: these were shared-account usage-cap pauses. The
  journal for those windows has rotated, so this is not corroborated. The pause
  floor handles them. Isolated benign gaps reach 8.5h (long implementer
  invocations write nothing between `sandbox_applied` and `invocation_end`), so
  12h clears them by 3.5h.
- **Verify and merge, 72h.** These are queue waits with long legitimate tails,
  and they already have their own stall alarms: the verify admission-wait
  alarm, `merge_request_stuck` and the in-flight verify no-progress abort. At
  72h this detector is a quiet last-resort backstop, which fired once in reify
  in five months.

Retune from this table, and remeasure the same way before moving a default.

**The record.** A breach files one level-1 `blocking` L1 with category
`workflow_progress_stalled` and role `orchestrator-progress-age`, under the
sentinel task id `__progress_stall__<task_id>`. One `workflow_progress_stalled`
event goes with it, keyed on the real task id; its data carries
`reserve_account` and `reserve_release_at` when the task is still in an
allowance-reserve wait (both null otherwise). The sentinel is deliberate. An
L1 under the real id would be a queue hand-off that pins recovery (rule 3 of
`escalation/src/escalation/pins.py`), so after a restart the startup sweep
would leave the task stranded until a human resolved the alarm. The role is in
`escalation/src/escalation/authority.py::PROMOTE_SENTINEL_BOUND_ROLES`, so an
L2 over the record stays under the sentinel too. The first line of `detail` is
the slot's `Culprit:` line, the same shape as a `workflow_slot_wedged` L1. The
detector only escalates: it never cancels, re-pends or pins the task, which may
hold uncommitted work. A separate service acts on the same measurement once the
silence runs on past a further grace: see §"Reclaiming an idle workflow"
below. It resolves its own record when the task writes an event
or leaves its slot, then discharges any L2 that wraps only settled progress-age
records, so a shared fleet-cluster L2 closes when its last member task recovers
(the rule is in `orchestrator/src/orchestrator/sentinel_alarm_wrappers.py`).
If the condition still holds after a human resolves the
record, the next pass files a fresh one.

**Ruling on the record.** The record carries `target_task_id`, the real task
(task 14098). A `restart` or `abandon` ruled on it, or on an L2 over it, acts
on that task: it re-pends or cancels the task, then soft-cancels its live
workflow. A `park` is refused with `park_on_sentinel_subject`, because a record
under a sentinel cannot hold its task; defer the task instead. A record filed
before task 14098 has no `target_task_id`, and `resolve_issue` refuses
`restart` or `abandon` on it with `ruling_names_no_task`. Close it with
`close_only`; while the task stays silent, the detector files a fresh record
that carries the target. The rule is
`escalation/src/escalation/ruling_target.py::ruling_target`.

**Unreadable store.** The service reads runs.db through
`orchestrator/src/orchestrator/strict_event_reads.py::latest_task_event`, which
raises rather than answering "no rows". A pass that cannot read files nothing
and resolves nothing. After three consecutive unreadable passes it files one
`infra_issue` L1 under `__progress_age_unreadable__`, same role. The next pass
that reads runs.db resolves it and discharges any L2 over it, by the same rule
as a stall record. A pass with no held slot reads nothing, so it neither breaks
the streak nor resolves this record; it only resolves the stall records of
slots that were released.

**Knobs.** `progress_age.enabled` is the kill switch, read on every pass.
Together with the three thresholds it is green-tier: reload it with
`mcp__escalation__reload_config` and no restart. `progress_age.interval_secs`
(default 900) is read once, when the service is registered, so changing it
needs a restart.

### Reclaiming an idle workflow (`idle-workflow-reaper`, `evict_workflow`, task 5153)

A workflow that stays registered and `in-progress` while it records nothing
holds its slot and module locks until a restart: no older reaper sees it. The
`idle-workflow-reaper` background service (every 15 minutes, registered right
after `progress-age`) reclaims it. It reads the same progress age as the
detector above, and evicts a slot once that age passes the slot's phase
threshold plus `idle_workflow_reaper.evict_grace_secs` (default 6h). With the
default thresholds that is 12h in `escalated`, 18h in agent phases and 78h in
`verify`/`merge`/`merge-deferred`. So the `workflow_progress_stalled` alarm has
been open for the whole grace before anything is evicted. Why it exists, and
why it reuses that measurement: the module docstring of
`orchestrator/src/orchestrator/idle_workflow_reaper.py`.

**What an eviction does.** `orchestrator/src/orchestrator/harness.py::Harness.evict_workflow`
acts only on a live workflow whose row reads exactly `in-progress`. It writes
the target status first (`pending` to re-dispatch, or `infra-hold` to park),
then soft-cancels the workflow. If the slot has not ended after
`soft_cancel_grace_secs` it hard-cancels, and if it still has not ended after
`hard_cancel_grace_secs` it force-releases the slot, module locks and warm
lane. It never writes a terminal status, and emits one
`workflow_evicted` event per eviction, whose `cause` field separates reaper
evictions (`idle_eviction`) from operator ones (`operator_eviction`).

**Exemptions.** The reaper leaves a slot alone, however silent, when:

- the task's current attempt is sealed (a live merge request, or a merge-entry
  wait with every edge in order);
- the task is in phase `merge` and waits on a live attempt it is built on, a
  wait that time alone never ends;
- a pending escalation of the task can only be disposed of by a human
  (`escalation/src/escalation/pins.py::needs_human`). A steward wait alone does
  not exempt it.

It also evicts nothing while the fleet's usage pause holds, and ages restart
from the first pass after the pause ends. It measures the same reserve-excused
age as the detector, so a task waiting on the allowance reserve keeps its slot
and module locks until the reserve's release, as
`plans/allowance-reserve-by-account-prd.md` §9 rules; task 13387 holds the open
ruling on giving them back. A wait overrunning its release by the threshold
plus the grace is evicted as usual. Nor does it evict when runs.db is
unreadable or the escalation queue cannot be read.

**Retry once, then hold.** The first idle eviction of a task re-pends it. The
next (after `retries_before_hold` of them, default 1) parks it on `infra-hold`
and files one `workflow_slot_wedged` L1 on the real task id, deduped on an open
L1 of that category. That L1 is filed as soon as the row is written, before the
slot is cleared, so a stop mid-eviction cannot leave the row held with nothing
to release it. An eviction that had to force-release the slot files that
L1 too. To release a held task, resolve that L1: resolution re-pends an
infra-held task. The count is kept in memory, so a restart starts it again.

**Knobs.** `idle_workflow_reaper.enabled` (the kill switch),
`evict_grace_secs`, `soft_cancel_grace_secs`, `hard_cancel_grace_secs` and
`retries_before_hold` are all green-tier and read on every pass, so
`mcp__escalation__reload_config` applies them with no restart. They have code
defaults only.

**Operator eviction.** `mcp__escalation__evict_workflow(task_id, reason,
target='pending')` runs the same eviction now, without a fleet restart. It is
the restart-free way to unwedge a saturated fleet, one held slot at a time.
Pass `target='infra-hold'` to park the task instead of re-dispatching it.
`reason` is required and lands on the event. The answer names the stage that
cleared the slot (`cleared_by`), the released modules, and the culprit await.
When nothing was done it names a `refusal` instead: `no_live_workflow`,
`status_not_in_progress`, `status_write_rejected` or `invalid_target`. Unlike
`release_workflow`, which soft-cancels and parks the task `blocked` for a
human takeover, this re-pends or holds it. No reconciliation stage may call it.

The operator path applies none of the reaper's exemptions above. It will evict
a task whose attempt is sealed, for example one with a live merge request, and
that merge can still land after the row reads `pending`. Before evicting a task
in the merge phase, check `mcp__escalation__get_merge_queue` and
`mcp__escalation__get_task_runtime_state`.

### Useful MCP reads

These are read-only and safe to call at any time from an interactive
session:

| Tool | Use for |
|---|---|
| `mcp__escalation__get_pending_escalations` | List open escalations (filter by `level`) |
| `mcp__escalation__get_escalation` | One full escalation record by id, archive included |
| `mcp__escalation__get_task_escalation_history` | Every escalation ever filed for one task, archive included; its `count: 0` is attributable to the query, and it answers for this server's queue only |
| `mcp__escalation__get_merge_queue` | Live merge-queue snapshot: in-flight/queued items, conflict graph, frozen verify prefix |
| `mcp__escalation__merge_status` | One merge request's state, by `request_id` / `task_id` / `branch` |
| `mcp__escalation__get_merge_halt_status` | Whether the merge queue is currently halted (`halted`): by a lane halt (`lane_halted`, owning escalation `owner_esc_id`) or by the restart drain's admission halt (`admission_halt`: `holder`, `since_ts`, `reason`). `lane_halt_kind` says why the lane is halted: `escalation` (resolve `owner_esc_id`), `operator` (a sanctioned halt, `operator_halt`: `reason`, `holder`, `since_ts`; lifted by `unhalt_merge_queue`, and kept across a restart) or `unowned` (the orphan) |
| `mcp__escalation__get_task_runtime_state` | Live per-task phase/loop/attempt projection (what a task is doing *right now*) |
| `mcp__escalation__get_warm_lane_status` | The task-dispatch warm-lane pool: its census (`size` / `n_free` / `n_assigned_dispatched` / `n_pinned_non_dispatched` / `n_unknown_dispatch` / `n_quarantined`) plus one row per lane, giving the in-memory `state`, the assigned `task_id`, whether that task is `dispatched`, and the durable `.lane-state` record (`record_state`, `record_task_id`). For PINNED triage, read the rows whose `dispatched` is `false`; `null` there means unknown or not assigned. A row with `state` null is a record-only lane. A set `records_error` means the durable records were unreadable: every `record_*` and `census.n_quarantined` is then null. `enabled: false` with `unavailable_reason` means the pool is off |
| `mcp__fused-memory__get_tasks` / `get_task` | Full task tree, or one task's full record |
| `mcp__fused-memory__get_statuses` | Compact `{id: status}` map — cheap when you only need status, not full records |
| `mcp__fused-memory__get_status_counts` | Per-status task counts plus total in one request — use for a census instead of paging get_statuses |
| `mcp__fused-memory__find_tasks_by_metadata` | Which tasks carry metadata key K (with value V), every status incl. deferred/cancelled — paged |
| `mcp__fused-memory__get_status` | Backend health, plus `reconciliation_halt` — whether reconciliation is halted, why, since when, and whether the cooldown has expired. Pass no `project_id` for the fleet-wide `halted_projects` list |
| `mcp__fused-memory__get_queue_stats` | Durable-write-queue counts, plus (per-project) `reconciliation_backlog` **and** `reconciliation_halt` — read both together, see below |

An orchestrator-spawned agent's escalation tools are the ones its grant
names: the steward's in
`orchestrator/src/orchestrator/agents/roles.py::STEWARD`, the L1
rotation's in `orchestrator/src/orchestrator/harness.py::_WATCHER_ALLOWED_TOOLS`.

### Is reconciliation halted, or just behind?

A large `reconciliation_backlog` has two causes with **opposite remedies**,
and they look identical from the number alone — that ambiguity cost two days
of mis-triage on 2026-07-20.

- Read `reconciliation_halt.halted` from the **same** `get_queue_stats` /
  `get_status` probe; `halt_reason` and `halted_at` say why and since when.
- **Halted** → `mcp__fused-memory__unhalt_reconciliation(project_id=...)`.
- **Not halted** → it's capacity; the backlog is draining too slowly (task 3049).

`trigger_reconciliation` on a halted project now answers `status='halted'`
(with the reason and remedy) instead of `'requested'` — it used to report
success while the harness skipped every cycle.

This deployment runs `reconciliation.auto_unhalt_after_cooldown: true`
(`fused-memory/config/config.yaml`, where the rationale sits next to the
knob): a halt auto-resumes once its cooldown expires, and the judge re-halts
if the pipeline is still sick. So a halt you find with an already-expired
cooldown is about to clear itself on the next ~5s tick — in that one window a
manual trigger IS consumed, and the tool says so.

### Has the reconciliation judge hit its turn cap?

Any retune of the judge's `max_turns` waits for the first production
`error_max_turns` (esc-4344-6, option C; task 6573). Every `claude_cli` judge
invocation records one row in the `judge_invocations` table of
`data/reconciliation/reconciliation.db`. That path is this deployment's
`reconciliation.data_dir` in `fused-memory/config/config.yaml`; a relative
value is anchored at the checkout by
`fused-memory/src/fused_memory/config/checkout_anchor.py::anchor_at_checkout`.

- **Is the tripwire armed?** Check this first:

      sqlite3 -readonly data/reconciliation/reconciliation.db "SELECT COUNT(*), MAX(completed_at) FROM judge_invocations;"

  Zero rows means no judge invocation has ever been recorded: the judge is
  disabled, its provider is not `claude_cli`, or fused-memory has not
  restarted onto this code. The tripwire is then NOT armed, which is a
  different state from "no hit".
- **Has it fired?** Any row means the trigger has fired:

      sqlite3 -readonly data/reconciliation/reconciliation.db "SELECT ji.completed_at, ji.run_id, r.project_id, ji.schema_salvaged, ji.num_turns, ji.rejected_tool_calls FROM judge_invocations ji LEFT JOIN runs r ON r.id = ji.run_id WHERE ji.ended_error_max_turns = 1 ORDER BY ji.completed_at LIMIT 1;"

  A schema-salvaged run counts too: the turn cap ended it, even though its
  verdict was recovered. The `schema_salvaged` column tells the two apart: 1
  is a run whose verdict was recovered, 0 is a verdict-less one, which also
  shows up as a `JUDGE_INFRA_FAILURE` no-verdict. A NULL `num_turns` means
  the CLI reported no turn count (a timed-out or killed run), not zero turns,
  so leave those rows out of any turn distribution.
- **Rejected tool calls.** The judge registers no tool but `StructuredOutput`,
  so the CLI rejects every other call it makes:

      sqlite3 -readonly data/reconciliation/reconciliation.db "SELECT COUNT(*), SUM(rejected_tool_calls), SUM(rejected_tool_calls IS NULL) FROM judge_invocations;"

  NULL means the transcript was unreadable, not zero.
- **Live signals.** Grep the fused-memory journal with a bounded window:

      journalctl --user -u fused-memory --since -1h --no-pager -o cat --grep 'reconciliation.judge_(turn_cap_hit|invocation_record_failed)'

  The user journal is tens of GB, so widen `--since` with care; the table,
  not the journal, is the durable record. Each WARNING's message reads
  `reconciliation.judge_turn_cap_hit run_id='…' num_turns=… max_turns=… rejected_tool_calls=… schema_salvaged=…`,
  logged on every hit even when the row write fails, or
  `reconciliation.judge_invocation_record_failed run_id='…' ended_error_max_turns=…`,
  logged when a row was lost. So the table is a lower bound, and the log is
  the backstop. String values print quoted, so no value can split into
  further `key=value` fields.
- **Next action on a hit.** Re-run
  `fused-memory/scripts/probe_schema_max_turns.py --shape judge` before
  changing `_JUDGE_CLI_MAX_TURNS`
  (`fused-memory/src/fused_memory/reconciliation/judge.py`).

### Is the curator deduping, or just creating?

The ticket janitor files a dedup-outage escalation when a window shows that
the curator is creating tasks with no curator verdict behind them, so semantic
dedup is off. The escalation is `infra_issue` / `blocking`, from agent role
`fused-memory/ticket-janitor` with task id `task-curator`. Its summary reads
`curator dedup outage signature for project …: F of N tickets created with no
curator verdict (<modes>), C combined`. It means that in the last
`curator.janitor.dedup_outage.window_seconds`, at least `min_samples` tickets
resolved and at least `min_fail_open_share` of them were created with no
curator verdict behind them, as recorded in `tickets.fail_open_mode`. The
detail's `fail_open_modes` lists which: `zero-output-hang`,
`degraded-decision`, `no-curator-decision` or `curator-unavailable`.
`no-curator-decision` is a submission with no title, which the curator cannot
read and so never judges: a share of those means some caller is filing past
dedup, not that the curator is down. Latency is not part of the signature
(task 11620; `plans/curator-dedup-outage-2026-08-15-rca.md` §10).

The janitor records each filing in `tickets.db` (table
`dedup_outage_filings`), so it does not refile a signature it already
reported, across restarts or after the record is closed, benign or not. It
refiles only when the window turns over, when a fail-open mode appears that
the last filing did not name, or when the curator makes a real (model-verdict)
combine and a fresh signature then builds among the tickets resolved after it.
The detail's `evidence_since` says where the filed evidence begins.

- **First look.** The detail's `fail_open_modes` names the failure family, and
  its `top_create_reasons` names the path directly: `create: parse-failed: …`,
  `create: llm-error-escalated` or `create: curator-failed: <ExcType>: …` (a
  zero-output hang),
  `create: curator-unavailable: construction-failed: <ExcType>: <first line>`,
  and so on. A raising LLM call and an open zero-output breaker create
  nothing: their tickets park as `awaiting_curation`, and the janitor's
  curation-backlog escalation reports them
  (`curation_deferral.py::backlog_severity`), not this record.
  Then look for task 4448's
  `curator_consecutive_degraded` escalation from `fused-memory/task-curator`,
  one pending record per project whose `dedupe_count` counts later runs. The
  record shows the first run's cause; each later run's is in the fused-memory
  log at ERROR, as `consecutive-degraded run for project … folded into <id>`.
  If it is absent while this one fires, suspect the `curator-unavailable` path,
  where no curator exists to count its own failures.
- **Corroborate.** First check whether, and when, the curator last really
  called the model, by role (`task_curator`, `task_curator_batch`; the same
  rows appear in the dashboard **Costs** tab):

      sqlite3 -readonly data/reconciliation/curator_events.db "SELECT role, COUNT(*), MAX(completed_at) FROM invocations WHERE completed_at >= strftime('%Y-%m-%dT%H:%M:%S','now','-1 day') GROUP BY role;"

  Then check the signature itself, the last 6h of created tickets by
  fail-open mode (an empty mode is a create a curator verdict stands behind):

      sqlite3 -readonly data/reconciliation/tickets.db "SELECT fail_open_mode, COUNT(*) FROM tickets WHERE status='created' AND resolved_at >= strftime('%Y-%m-%dT%H:%M:%S','now','-6 hours') GROUP BY 1;"

  And the daily mix, created vs combined per day, with mean resolve seconds:

      sqlite3 -readonly data/reconciliation/tickets.db "SELECT substr(resolved_at,1,10) d, SUM(status='created'), SUM(status='combined'), ROUND(AVG((julianday(resolved_at)-julianday(created_at))*86400.0),1) FROM tickets WHERE resolved_at >= date('now','-7 days') AND status IN ('created','combined') GROUP BY d;"

  A missing CLI binary raises before any call is recorded. So no
  `invocations` rows next to a steady ticket rate is itself the signal. The
  ledger is written only while `usage_cap.enabled`; without it the table
  stays empty whatever the curator does, so skip this check. The same table
  also carries `recon_stage_memory_consolidator`,
  `recon_stage_task_knowledge_sync`, `recon_stage_integrity_check`,
  `recon_judge`, `recon_verify` and `link_adjudicator` rows (task 10414). The
  recon roles are written by the server, under the same `usage_cap.enabled`
  caveat; `link_adjudicator` rows come from the operator-run
  `fused-memory/scripts/link_heal.py`, which opens the file itself.
- **It does not fire during an all-accounts-capped period, by design.** Capped
  tickets park as `awaiting_curation` (outside the window), and a later
  verdict's latency includes the parked time. Caps show in `get_curator_state` and on
  the dashboard. A project filing fewer than `min_samples` tickets per window
  is below the detector's floor. Nor is the detector wired while
  `curator.enabled` is false: a disabled curator creates every ticket fast
  with no combine, and its tickets read `create: curator-unavailable: disabled`.

Incident, back-test and residual risks:
[`plans/curator-dedup-outage-2026-08-15-rca.md`](plans/curator-dedup-outage-2026-08-15-rca.md).

### Is a curator guard registry loaded?

The curator's three pre-LLM guards (the cancelled-premise `blocklist`, the
`recon-premise` registry and the `operational-ask` registry) each read a YAML
list named by a `curator.*_path` setting. `get_curator_state`'s `registries`
list gives each one's `state`, with `path`, `entry_count`, `error` and
`failures`:

- `failed` means that guard fails open: its curations look exactly like a
  healthy curator with an empty registry. While an orchestrator is running
  for the project, the curator's startup self-check also files a
  `curator_registry_load_failed` escalation from `fused-memory/task-curator`,
  one pending record per project and registry label that folds across
  restarts
  (`fused-memory/src/fused_memory/middleware/curator_escalator.py::CuratorEscalator.report_registry_load_failed`).
  With no orchestrator running it only logs an ERROR, so a missing
  escalation does not prove the registries loaded.
- A fix to the file at the reported `path` is picked up, with no restart, by
  the first curation at least `curator.registry_load_retry_seconds`
  (default 300) after the failed attempt. A change to the configured path
  itself needs a fused-memory restart.
- `loaded` with `entry_count: 0` is a registry that loaded empty, not a
  failure. `unconfigured` means its path is unset, which disables that
  guard on purpose. `not_loaded` means it has not been used yet.

The load contract lives in
`fused-memory/src/fused_memory/middleware/curator_registry.py::CuratorRegistry`.

### Which resolutions are absorbing refiles?

A resolved or dismissed escalation gains one `refiles_suppressed` each time its
resolution suppresses an identical refile. What the counter means, and why it
never escalates, is in
`escalation/src/escalation/queue.py::EscalationQueue.note_suppressed_refile`.
Two producers bump it, both on the per-project orchestrator queue
`<project_root>/data/escalations`, not the reconciliation queue:

- `orchestrator/src/orchestrator/merge_lane/landing_evidence.py::file_unattributed_landing_escalation`:
  `provenance_unattributed`, keyed on `citation_sha`.
- `fused-memory/src/fused_memory/reconciliation/harness.py::ReconciliationHarness._file_finding_task_escalation`:
  `recon_task_finding`, with no `citation_sha`.

List them from the repo root. The command is read-only; add `--json` for
machine output:

    uv run --directory escalation python -m escalation.refile_absorption --queue-dir <project_root>/data/escalations

Each project has its own queue, so for the fleet:

    for q in /home/leo/src/*/data/escalations; do echo "== $q"; uv run --directory escalation python -m escalation.refile_absorption --queue-dir "$q"; done

- **Reading it.** Rows come largest count first. The last line,
  `total_absorbed=… records=… scanned=… skipped_vanished=… skipped_unreadable=… skipped_unparsable=…`,
  always prints. A non-zero `skipped_*` is records the scan lost, not noise;
  stderr names each unreadable or unparsable file. Open a row with
  `mcp__escalation__get_escalation(<id>)` for the full record. Exit 2 means
  `--queue-dir` is not a directory.
- **Limits.** The counter is a lifetime total per record, not windowed. It is
  deliberately unthresholded, so nothing pages on it and this query is how you
  hear about it. A record whose dated archive subdir has been pruned
  (`escalation/src/escalation/archive.py::prune_archive`) is gone, so the
  listing covers only what the archive still holds.

---

## 5. Unblocking work

### `/unblock` flow

`/unblock <task-id>` is the standard interactive path for a stuck task
(blocked on review issues, a merge failure, or an open escalation):

1. Gathers context in parallel — the task's worktree artifacts
   (`.task/plan.json`, `iterations.jsonl`, review verdicts), any open
   escalation record, the task record itself, and the worktree's git state
   (diff, rebase state).
2. Runs parallel investigation sub-agents per distinct issue found,
   classifying each as a real blocker or safely deferrable, consulting
   memory for prior similar issues.
3. **Presents findings to you and waits** — this is the human decision
   point; a stop instruction from you at this point hard-aborts the flow.
4. Once you've approved a direction: for a blocked task, it releases the
   workflow, rebases, runs the full verify loop, submits through the merge
   queue with `verified_green=True`, polls to a terminal outcome, then
   marks the task `done` with provenance and cleans up. For an escalated
   task, it resolves the escalation with `action='resume'` (the fix
   addresses the concern) or `action='restart'` (a redesign is needed), or
   does a manual fix-and-merge.
5. Ends with a mandatory `/reflect` — decisions and discoveries from the
   unblock session get written to memory before the session closes.

### The unblock_auto per-task cap

A task that keeps blocking buys one `unblock_auto` investigation per block. Two
green-tier keys stop the runaway: `unblock_auto.per_task_max_investigations_24h`
(default 15, rolling 24 h) and `unblock_auto.per_task_budget_usd` (default 12.0,
counted since the cap was last cleared, or else over the task's lifetime). A
task that reaches either gets no NEW investigation; one already running is never
touched. Why the stop is a latch is in
`orchestrator/src/orchestrator/unblock_auto_cap.py`.

A trip leaves four things:

- `metadata.x_unblock_auto_cap`, the latch: `latched`, the count and USD at the
  trip, the last block reason and the `escalation_id`;
- a `cap_exceeded` entry in `metadata.dry_run_proposals`, labelled
  `human-review-required`, so `b3_gate` never acts on it;
- one blocking L1, `unblock_auto_cap_exceeded`. Later refusals file nothing;
- a `phase_skipped` row in `runs.db` with `data.reason='dry_run_cap_exceeded'`.
  Every later refusal adds one too, so they count a loop that now costs nothing.
  A latched task's usage is not read again, so those rows omit the count and USD.

Find out why the task keeps blocking, then clear the cap in one of two ways:

- resolve the trip's escalation with `resume` or `restart`, from a human seat or
  at L2. `close_only` and `abandon` dismiss the record, which keeps the latch,
  and so does an automated close at L1;
- write the key whole with `update_task(..., metadata_mode='merge')`:
  `{"x_unblock_auto_cap": {"latched": false, "cleared_at": "<now, ISO-8601 UTC>", "cleared_by": "human:<who>"}}`.
  A `cleared_at` that is missing, has no UTC offset or is in the future counts
  lifetime USD, so the cap can trip again at once.

Both counts restart from the clearance, which takes effect at the task's next
block. Until then the metadata still shows `latched: true` after a resolution.

### A task waiting on a peer's park (`park_refused`, task 6328)

Only the scored scan's top candidate earns skips. A task
below it that is refused its locks by a same-tier (or lower-tier) park earns
nothing and waits as long as that park's owner does, which can be days when
the owner itself waits on a holder. The scheduler reports that wait as
`park_refused`: a dispatch candidate refused by parks alone, none of which
outranks it. The first event comes once the refusal has lasted
`park_refused_emit_interval_secs` (default 1800 s, green tier, hot-reloadable),
then at most once per interval. A dispatch, a refusal by anything else, or the
task leaving the dispatch candidates ends the episode.

Read it with
`mcp__fused-memory__get_scheduler_events(project_root=..., event_types=['park_refused'])`.
The payload is `{task_id, priority, episode_secs, blockers, park_owners}`:

- `blockers` — `[{module, owner, kind: 'parked'}]`, every park that refused
  the acquire;
- `park_owners` — one entry per blocking owner: `owner`, its park priority
  (`source` plus `tier`, or `pin_order`), `park_age_secs`, and `waiting_on`,
  the owner's own blockers (`null` when the owner is not in the tick's task
  list).

The lever is to pin the waiting task B:

1. `set_task_priority_override(project_root, task_id=<B>, pinned=True, ttl_secs=<a few hours>)`.
2. If other pins exist, `reorder_pin_queue` with B first. A pin reaches every
   unfinished prerequisite of the pinned task, so the pinned tier holds the
   pinned tasks and their unfinished prerequisites, each at its pin order (its
   own, or the smallest among its pinned dependents'). Only the first
   `pin_reservation_max_active` (default 1) eligible lock-blocked pinned-tier
   candidates reserve, in pin order, whether a pinned task or an unfinished
   prerequisite of one; inside one pin order the candidate already holding
   the reservation keeps it. `get_pin_queue`, and `pin_queue` in
   `get_scheduler_state()`, list stored pins only. In `get_scheduler_state()`,
   `effective_priorities` shows inherited prerequisites at `pinned`, too;
   `pin_orders` gives each pinned-tier task's order, and `base_tiers` its tier
   with pins ignored.
3. On the next tick B's pin reservation shadows the peer's park on the shared
   keys and B dispatches.

What the lever leaves alone: the peer's park comes back the moment B
dispatches, its park on keys B does not need is never touched, and a held lock
is never taken. So pinning does not help while any blocker reads
`kind: 'held'`: B then waits on that holder, and `park_refused` stops naming
it. Clear the pin afterwards with
`clear_task_priority_override(project_root, task_id=<B>, field='pinned')` if
you set no ttl.

The heavier alternative is to defer the park owner. Since task 6518 a deferred
owner drops its whole footprint, including keys B never needed.

The automatic backstop is the starvation watchdog's `lock_refused` gate (knobs
`starvation_watchdog.skip_threshold` and `starvation_watchdog.idle_only_secs`;
`dark-factory-orchestrator.yaml` overrides them). It auto-pins the starving
task, but only while an auto-pin slot (`starvation_watchdog.auto_pin_max_concurrent`)
is free.

No skip earns a park (task 12326, Leo's ruling on gate task 10128): tier-ranked
parks now come only from `reserve_now`, including a main-health fix's
`reserve_now` pin, and those can produce this event. A `reserve_now`
reservation survives an orchestrator restart (task 15761): its override row
reads `reserve_now: true` for as long as it holds, and the first pass after the
restart installs the parks again. It ends when the owner starts or may no
longer hold parks. To end it yourself, call
`clear_task_priority_override(project_root, task_id, field='reserve_now')`; the
next pass releases the parks. An override TTL that passes does the same.

### Merging: the submit → poll protocol

**Never** `git merge --no-ff` directly into a project's main while its
orchestrator might be running — you'll race the orchestrator's own merge
worker for the same ref. Always go through `/merge-queue`:

1. Rebase your branch on main and run verification (test/lint/typecheck)
   first — this reduces conflict odds and lets you honestly pass
   `verified_green=True`.
2. Confirm the escalation MCP is reachable with any lightweight read (e.g.
   `get_pending_escalations`). If it errors or times out, the orchestrator
   isn't running — fall back to a direct merge (step 4 below) as the
   **only** sanctioned exception to "always use the queue."
3. Submit:
   ```
   mcp__escalation__merge_request(
     task_id="<id>", branch="<id>", worktree="<worktree path>",
     wait_secs=100, verified_green=True
   )
   ```
   `wait_secs=100` is always passed explicitly — it's the server's maximum
   bounded wait, so a fast or idle-queue merge often resolves terminally in
   this same call. The result is one of two kinds:

   <!-- merge-state-vocab:begin partition=SUBMIT_TERMINAL
        Mirrors shared/src/shared/merge_state.py::SUBMIT_TERMINAL. Pinned by
        scripts/tests/test_merge_state_vocabulary_consistency.py. -->
   - A **terminal** result (`done`, `already_merged`, `done_wip_recovery`,
     `conflict`, `blocked`, `unknown_branch`, `unmerged_state`,
     `stash_failed`, `wip_halted`, `wip_recovery_no_advance`, `error`,
     `superseded`) needs no further polling (except `superseded` — see below).
   <!-- merge-state-vocab:end -->
     The worker-internal outcomes among them are rare; handle all of them
     but `done_wip_recovery` (which landed — treat it as `done`) as
     `blocked`, per `/merge-queue` step 3.
   <!-- merge-state-vocab:begin partition=SUBMIT_NON_TERMINAL
        Mirrors shared/src/shared/merge_state.py::SUBMIT_NON_TERMINAL. Pinned by
        scripts/tests/test_merge_state_vocabulary_consistency.py. -->
   - A **non-terminal** result (`queued`, `attached`) means the request was
     accepted as durable intent; poll for it.
   <!-- merge-state-vocab:end -->
4. Poll `merge_status(request_id)` on a 15s→60s backoff (or the server's
   `eta_seconds` if given) until terminal. `state: "superseded"` means your
   request was replaced by a successor — poll `superseded_by` instead of
   falling back to a direct merge, which would race the successor.
5. **Direct-merge fallback** is only for the escalation MCP being
   genuinely unreachable (orchestrator not running) — never as a shortcut
   when the queue is merely slow.

### Landing a file change from another project's script

A target project's own script, such as a cadence job, lands a file change on
its main through its own merge queue with `scripts/merge_queue_landing_cli.py`.
The script runs under this checkout's venv:

```
uv run --no-sync --project /home/leo/src/dark-factory/shared python \
  /home/leo/src/dark-factory/scripts/merge_queue_landing_cli.py <op> ...
```

Both operations take `--repo <target checkout>`, `--port <its escalation MCP
port>`, `--label <label>` and `--main-branch` (default `main`).

- **`submit`** `--base <sha> --message <msg> --file PATH CONTENT_FILE`
  (`--file` repeats) commits every pair as one commit on
  `task/deploy-<label>-<UTC stamp>`, in a worktree outside the checkout. It
  submits that branch to the normal lane, unverified, with `wait_secs=0`, and
  returns at once. The request is left in flight with its deploy kept; the
  command never waits for it and never cancels it. Before it submits, it
  tears down every earlier deploy of the label that can no longer land, and
  does not report them, so call `status` first to collect their results.
  The outcomes:
  - `submitted`, with `request_id`, `branch`, `tip_sha` and `state`. When the
    submit's reply was lost, `request_id` is null and `state` is `unknown`.
  - `landed`, with `landed_as`, when the queue settled the request within the
    call.
  - `refused`, with a `failure` tag. The tags are `invalid_change` (an
    unreadable content file among them), `checkout_dirty`, `submit_rejected`
    (with the queue's `reason`), and `deploy_in_flight`. `deploy_in_flight`
    means an earlier deploy of the label may still land: `in_flight` lists
    those deploys' statuses, and no second request is submitted. The other
    tags are `scripts/_merge_queue_landing.py::LandingFailure`'s.
- **`status`** answers `{"deploys": [...]}`, one entry per deploy of the
  label, each with `branch`, `tip_sha`, `outcome`, `state`, `request_id`,
  `landed_as` and `reason`. The outcomes:
  - `landed`: main carries the deploy. `landed_as` is read from git: the
    merge that brought it in, the fast-forwarded tip, or a rebased copy.
  - `in_flight`: the queue reports the request live, or the poll was dropped.
    The deploy is kept.
  - `not_landed`: the request settled without landing. It carries the
    queue's `state` and `reason`.

  `status` tears down only deploys that can no longer land.

Stdout carries exactly one JSON object; stderr carries the operator
narration. Exit 0 means the operation answered. Exit 1 means it was refused,
and the object is `{"outcome": "refused", "failure", "state", "reason",
"detail"}`. Exit 2 is a usage error. Exit 3 means the command crashed: the
object is `{"outcome": "crashed", "error"}`, and the traceback is on stderr.
A run that prints no object never reached an answer, whatever its exit
status, so read stdout before branching on the code. Branch on `outcome` and
`failure`; `detail` is for the operator.

The cadence pattern is to call `status` first. While any deploy of the label
is `in_flight`, skip the run; a `submit` would be refused as
`deploy_in_flight` anyway. A `landed` or `not_landed` entry is an earlier
run's result to report.

This repo's own scripts keep the waiting form,
`scripts/_merge_queue_landing.py::land_files`. It polls the request until it
settles and cancels it at its ceiling (see "Deploying a knob flip" below).

### Deep merge-ahead chains (`merge_deep.chain_cap`)

Ordinarily one merge verify covers one item. When the queue holds **two or
more** mergeable items and `merge_deep.chain_cap > 0`, the second verify
slot instead builds a **chain**: it claims one pooled `_spec-N` lane, merges
the members the batch rule chose onto the head in pool order inside that single lane
(truncating at the first textual conflict), verifies only the resulting
**tip**, and on a pass CAS-lands the whole verified prefix in that same
(pool) order. One passing verify can therefore land k items — and it is not a
statistical bet, because the suite that passed ran on the exact cumulative
tree being landed.

**The knob.** `merge_deep.chain_cap` is the **kill switch** and nothing
more: `0` is off, and any positive value is on. It no longer bounds how deep
a chain goes. The stock default is `0`. At `0` the gate can never open, so
no chain code executes on any dispatch path and merging is byte-identical to
pre-feature behaviour.
Every `merge_deep` leaf is green-tier hot-reloadable (see
[§6](#6-config-reload-vs-restart)), so enabling and killing the feature are
each one `reload_config` away — no restart, no drained queue.

**Which hosts run a tip.** `merge_deep.chain_tip_hosts` is `any` (the
default: a chain goes to whichever host lease the dispatch holds) or
`remote_only`. Under `remote_only` a dispatch holding the LOCAL lease builds
no chain and takes the ordinary adjacent verify, logged at INFO; it pays no
queue scan, lane or seed. With every remote host quarantined or parked,
`remote_only` means no chains at all, by design. The lease is taken before
this check, under `verify_host_policy`. Under the code default
`prefer_local` the local slot is taken whenever it is free, so `remote_only`
chains only when verifies overflow to a remote, even with the laptop idle.
Pair it with `verify_host_policy: prefer_remote` or `local_last_resort` if
chains should normally run remotely (see "Which host a merge verify takes"
below). It is green-tier: a
`reload_config` takes effect at the next dispatch. The motive: a project whose
local tips run far longer than its remote ones (reify) keeps long tips off the
warm lanes. The field is
`orchestrator/src/orchestrator/config.py::MergeDeepConfig.chain_tip_hosts` (task 7825).

**Batch size comes from the cost rule.** The depth table and its
pass-estimate window are removed (task 11055). The batch rule of
`plans/merge-pool-batches-prd.md` 6.5
(`orchestrator/src/orchestrator/merge_lane/batch_rule.py::plan_members`)
sizes and fills each batch from the defect rates the lane fits to its own
outcome rows (`merge_evidence.fit_rates`; `false` keeps the `start_*`
rates), within `merge_evidence.max_fresh` new members and
`merge_evidence.max_total` in all (12 and 24). Requests cleared by a culprit
scan ride beside new ones, and the members keep pool order without being
adjacent in it; a train, a request in scan or one that verifies alone is
never a member. With scanning off (every project but dark_factory) the rule
gives 7, 5, 4 and 3 new members at defect rates 0.05, 0.08, 0.14 and 0.20
(D15). To pin a size, as a test or a canary may, set both start defect rates
to 0, `fit_rates: false` and `max_fresh` = `max_total` = the size (B2): the
batch is then that size, or what the queue holds, before and after a red
batch.
To learn whether chains are live on a unit, read that project's
`dark-factory-orchestrator.yaml`.

**Scanning a project whose suite is one run-all script.** A red that names
failed run-all members, and no pytest id, can be scanned only when
`merge_evidence.scan_member_command` is set: the shell command that runs one
named member in a scanned tree, with `{member}` standing unquoted for its
name. The command must run only that member and write the run-all records
(`run_start`, `member_finish`, `run_finish`) to the verify event channel; the
scan reads the member's own `member_finish`, and a run without one that it
can trust convicts nobody. It is hot-reloadable. Unset (the default), such a
red takes the fallback and its `merge_observation` row says
`no_member_command`. For reify the value is:

```yaml
merge_evidence:
  scan_member_command: 'REIFY_RUN_ALL_MEMBER_SUBSET={member} bash tests/infra/run_all.sh'
```

A scanned tree is provisioned as a merge worktree is and nothing more, so
members that drive a prebuilt binary need that build in the command. Without
it they fail on the root too, and the scan releases everyone. A project whose
verify is one global script never has a complete red, so its scans convict
and release but never clear (`plans/merge-pool-batches-prd.md` D15).

**Failure policy: each member verifies alone.** A tip failure says nothing
about *which* item broke, so the failed tip lands nothing, its owner is
requeued, and the owner and every link are marked. A marked task is neither
chained nor offered as a link: its next verify covers its own tree alone. A
passer lands and the bad item is blocked with its findings. The mark lasts
until the task's request leaves the lane (landed, blocked or dropped), so a
verify the cascade cancels or voids does not clear it. Requests that are not
marked keep riding batches the rule sizes. A chain verify that RAISES is not
a verdict: it marks its owner the same way (task 3185). Each `merge_verify`
row's `chain_depth_reason` records basis `cost_rule`, `pass_estimate`
(1 − the defect rate the rule sized at), `row` (always null, kept for the
retired table's readers) and the queue depth; it is null when the rule did
not size the round (a marked task, a dispatch that may not chain, the kill
switch, a local lease under `chain_tip_hosts: remote_only`, a rule that
raised).

**What you do with it.** To stop chains on a live unit, set `chain_cap: 0`
and `reload_config`; that is the whole intervention, and it takes effect on
the next dispatch round. To judge how the batches the rule sizes perform,
read the `--chains` report (see
[§"Reading the merge-lane throughput baseline"](#reading-the-merge-lane-throughput-baseline)).
The authoritative contracts are `plans/merge-pool-batches-prd.md` 6.5 for
batch size and members, `plans/merge-lane-policy-prd.md` D6 for the failure policy, and `plans/deep-merge-ahead-prd.md` for the dispatch and
landing invariants, truncate-at-conflict semantics and the stale-CAS abort;
this section is the operator's summary of them, not a second copy.

**Deploying a knob flip.** `scripts/merge-deep-set-cap.sh`, like its sibling
`scripts/merge-pytest-n-ab-switch.sh`, lands its yaml edit through the
**target project's own merge queue** (`scripts/_merge_queue_landing.py`) and
hot-reloads only once that landing is confirmed on main. It never commits to
the target's main directly. Such a commit is drift that queue never verified,
so every merge in flight there re-verifies in full
(`orchestrator/src/orchestrator/merge_lane/gates.py::_disjoint_skip_blockers`).
The landing pays one full merge verify of its own, so it can take hours.
`MERGE_QUEUE_LANDING_TIMEOUT_SECS` (default 10800) bounds the wait. A
request still in flight at that ceiling, or when the script is stopped, is
cancelled. Every outcome short of a confirmed landing exits non-zero, naming
the request's merge state.

Set a calling deploy task's `before_done.timeout_secs` to at least the
ceiling plus 300 s, not merely above it. The ceiling is checked only between
polls, so a queue call in flight when it passes runs to its own reply
timeout (130 s for the submit, 30 s for a poll), and the cancel after it can
take 30 s more. The landing step can therefore end about 190 s past the
ceiling (`scripts/_merge_queue_landing.py::land_file`), and the reload comes
after a landing. A `before_done` timeout SIGKILLs the process group, so too
tight a margin kills the script mid-cancel and leaves a live request that
nothing reports.

### `resolve_issue` actions

Resolving an L2 escalation takes an `action`, which maps to a specific
task-status effect:

| Action | Task effect | Use when |
|---|---|---|
| `resume` | → `pending` (resumes in place) | Your fix addresses the concern; let the task continue from here |
| `restart` | → `pending` (restart from scratch) | The approach needs a redesign, not a patch |
| `park` | → `blocked`; the L2 stays **open** | You need to leave it blocked but haven't resolved the underlying issue yet. Refused on an `info` record (code `park_on_info`, nothing changed), because an info record never pins its task |
| `abandon` | → `cancelled` | The task should not be pursued |
| `close_only` | no task effect | The escalation itself is stale/moot but the task's own status is already correct — closes the escalation record without touching the task |

Always read the returned `resolution_action` back to confirm it matches
what you intended — the parameter ordering matters (`action` before a long
free-text `resolution`) and a mis-ordered call can silently record the
wrong action.

### Info notes, deliberate holds, and the info-L0 router

An `info` record is a note with a consumer, never a hold: only a non-info
record can keep a task from merging. The design home is
[plans/info-l0-disposition-router-prd.md](plans/info-l0-disposition-router-prd.md).

- **Holds are explicit.** To hold a task deliberately, `park` a non-info
  record (the L2 stays open and the row stays `blocked`), or leave an open
  non-info record on the task. An info record at any level never gates a
  merge (`orchestrator/src/orchestrator/workflow.py::_is_gating_escalation`,
  via `escalation/src/escalation/pins.py::needs_human`), never vetoes
  recovery, never pins, and cannot be parked. For a task whose only records
  are info, defer the task instead. A green, reviewed branch whose only open
  records are info merges. A `blocked` row whose reason reads 'Gated by open
  L2 <ids>; no steward applicable' was held by a non-info record that no
  steward acted on; 'Steward re-escalated to human' appears only when a
  steward actually filed the hand-off.
- **Who consumes an info note.** In order: the reviewer (its verdict's
  `note_dispositions`), then a steward already running for the task, then
  the router at the workflow's exit. A requeued exit leaves the note pending
  for the next incarnation. The orphan reaper and the startup amnesty route
  whatever is left. The chain is described in ARCHITECTURE.md §3.6 and §6,
  and the decision table lives in
  `escalation/src/escalation/disposition.py::route_info_l0`.
- **Reading a routed note.** A dispositioned note is closed under one of
  four `resolution_class` values:

  | `resolution_class` | What happened | Task exists? |
  |---|---|---|
  | `addressed` | The reviewer verified it fixed on this branch; resolved_by `reviewer-comprehensive/workflow` | No |
  | `observation-consumed` | A pure observation: the reviewer said `no_action`, or the author's `suggested_action` opened with a no-action declaration | No |
  | `converted` | The curator created or combined a follow-up task. The resolution text carries `converted:<task id>` and the curator ticket; the submit carried `metadata.escalation_id=<source id>`, so `find_tasks_by_metadata` finds a task it created | Yes |
  | `status-info` | A mechanical harness notice (filer listed in `escalation/src/escalation/classify.py::INFO_L0_MECHANICAL_ROLES`) or a done-step-commit orphan. It is listed in its class's aggregate L1: sentinel task id `__info_l0_status_info_<class>__`, agent_role `harness-info-l0-router`, suggested_action `acknowledge_status_info`, one per class per sweep, amended rather than re-filed while open | No |

  A pending info note stamped `triaged_by='info-l0-router'`, whose triage
  note starts 'info-l0-router hold: ', is waiting on a curator ticket. The
  orphan reaper owns it and finishes it within
  `info_l0_router_ticket_timeout_secs`, so leave it alone.
- **The `convert_to_task` fallback L1.** A note the router could not convert
  is dismissed and promoted to one L1 under agent_role
  `harness-info-l0-router` with suggested_action `convert_to_task`. Its
  summary reads 'Info note not converted to a task (<reason>): …' and its
  `detail` starts with the author's original text. The reason is one of
  `escalation/src/escalation/disposition.py::PromoteReason`:
  `ticket_refused`, `ticket_failed`, `ticket_timeout`, `conversion_cap`,
  `router_error`, `no_convertible_content`. It is never
  `manual_intervention`. The instruction to file the task with
  `metadata.escalation_id=<source id>` or close the L1 with a rationale
  lives in the L1's own `detail`
  (`orchestrator/src/orchestrator/escalation_router.py::_fallback_detail`);
  `skills/escalation-watcher-auto/SKILL.md` has no rung for
  `convert_to_task` or `acknowledge_status_info`. The consumer of both L1
  kinds is owned by task 3726 (router PRD D5). Overflow past the per-sweep
  conversion cap is listed in one aggregate under
  `__info_l0_conversion_overflow__`.
- **The auto-watcher's info-only-cluster rung.** `promote_to_l2` with
  `severity` omitted over an all-info cluster returns
  `{'status': 'refused', 'code': 'info_only_cluster', 'members': […], 'unusable': […], 'derived_severity': 'info'}`.
  Nothing is minted and nothing is folded into a pending L2. The watcher
  closes `members` at L1 with a digest line, or re-issues with an explicit
  blocking severity when it judges the cluster collectively blocking; it
  never re-issues with `severity='info'`. The recipe is
  `skills/escalation-watcher-auto/SKILL.md`, section "Info-only cluster". So
  the L2 queue the standing `/escalation-watcher` drains holds no
  inherited-info records.
- **Telemetry and knobs.** Every disposition is one `info_l0_dispositioned`
  event, whose payload fields are defined by
  `orchestrator/src/orchestrator/escalation_router.py::_emit`, and the
  dashboard's Analytics tab counts the four classes
  above under `dispositioned`. The four `info_l0_*` config keys
  (`info_l0_router_enabled`, `info_l0_router_ticket_timeout_secs`,
  `info_l0_router_max_conversions_per_sweep`, `info_l0_note_detail_chars`)
  are green-tier hot-reloadable; `info_l0_router_enabled` is the kill switch.
  Their defaults live in
  `orchestrator/src/orchestrator/config.py::OrchestratorConfig`.

### Merge-halt semantics (`wip_conflict` / `unmerged_state` / `stash_failed`)

These three escalation categories mean the **entire merge queue is halted**
— no other task can merge until the one escalation that owns the halt is
resolved. The orchestrator tracks exactly one "halt owner" escalation
internally; resolving any *other* escalation, even another `wip_conflict`,
does **not** release the halt.

- `wip_conflict` — the merge queue tripped over uncommitted work sitting in
  the project's main checkout (`project_root`). A recovery branch
  preserving that WIP is named in the escalation detail.
- `unmerged_state` — `project_root` already had unresolved merge markers
  (`UU`/`AA`/`DD`) *before* the merge queue tried to advance — pre-existing
  corruption, not caused by the attempted merge. Needs `git mergetool`,
  manual resolution, or `git reset`, depending on intent.
- `stash_failed` — the merge queue could not park `project_root`'s dirty
  tracked WIP before advancing (task 2758). Like the other two this is a
  shared main-checkout-hygiene fault rather than a fault of the merging task,
  so the queue halts once instead of failing task after task. Inspect the main
  checkout's uncommitted work and commit it — or get its owner to. **Do not
  reach for `git stash`**: it is forbidden in *any* dark-factory checkout,
  `project_root` or task worktree, for the reasons stated canonically in
  CLAUDE.md § "Working in the main checkout" (incident 13674d3c68). Park WIP as
  commits on a branch instead.
- Contrast `worktree_rebase_conflict` — a conflict inside one task's worktree
  (a requeue or inter-iteration `git merge main` stopped on conflicts in
  `.worktrees/<id>`). It owns **no** halt and blocks only that task; it is
  outside
  `orchestrator/src/orchestrator/merge_halt_escalation.py::MERGE_HALT_CATEGORIES`,
  so restart rehydration never sees it (task 4838).

Resolve the halt-owner escalation specifically (check `get_merge_halt_status`
if unsure which one owns it) — `resolve_issue` on it un-halts the whole
queue. If the log shows the halt cleared but the escalation record still
shows `pending`, that's a genuine bug, not something to dismiss.

**Across a restart.** A pending halt-owner record survives an orchestrator
restart, but its halt is re-asserted only while `project_root` still has
tracked uncommitted WIP or unmerged (`UU`/`AA`/`DD`) entries, or while that
predicate cannot be measured
(`orchestrator/src/orchestrator/merge_halt_rehydration.py::rehydrate_merge_halt`,
task 3876). A record measured clean does **not** halt the queue: the journal
carries a WARNING beginning `Merge halt NOT rehydrated`, and the record is
stamped `halt_released_at` / `halt_release_note`, so it never re-owns a halt at
any later restart. Conflicts confined to a task worktree are now filed as
`worktree_rebase_conflict`, which is never a rehydration candidate. Records
filed as `wip_conflict` for such a conflict before task 4838 remain
candidates, subject to the same `project_root` re-test. A released record still
needs its human disposition (for example, a WIP recovery branch to reapply),
but it no longer appears as `owner_esc_id` in `get_merge_halt_status`.

**What the lane keeps across a restart** (task 11061, PRD
`plans/merge-pool-batches-prd.md` ruling L12). An operator halt from
`halt_merge_queue` is kept in
`data/orchestrator/guards/merge_lane/operator_halt.json` and restored at the
next start with its reason, holder and `since_ts`: it still reads as
`lane_halt_kind: operator` and has no age bound. It is lifted by
`unhalt_merge_queue`, or by resolving an escalation halt raised on top of it,
since that resolution's `unhalt_wip` clears every halt
(`orchestrator/src/orchestrator/merge_lane/halt.py::HaltState.lane_halt_kind`).
The cross-check divergence halt ("suspected red main",
`orchestrator/src/orchestrator/merge_lane/verify_cross_check.py`) is the same
record with holder null: it is also kept, reads as `operator` after a restart,
and lifts the same way. The lane's budgets sit in
`data/orchestrator/guards/merge_lane/lane_state.json`: the per-task verify
timeout and full-disk counters, the per-request landing
retries (lost CASes and gate re-verifies, docs-lane landings included), and
the per-branch conflict bounces. They keep today's
clear points (a requeue still starts a request's landing retries afresh) and
drop after 7 days untouched, so a restart never refunds a spent budget.
`get_merge_queue` shows a waiting entry's `bounces`.

Nothing but a clear point or the 7-day bound resets a budget now. A task abandoned at
dequeue after `MAX_POST_MERGE_VERIFY_TIMEOUTS` stays abandoned at every later
submission until its `verify_timeout` row is 7 days untouched, and the abandon
itself does not touch the row. Once its hang is fixed, give it a fresh budget
by hand: stop the orchestrator, delete from `lane_state.json` the entry whose
`value` reads `"kind": "verify_timeout", "subject": "<task id>"` (the entry's
key is opaque; deleting the whole file refunds every budget), then start it.
The other budgets reset the same way.
Edit the file only while the orchestrator is stopped: a running process merges
its own cached rows back over the file at its next write.

#### `park_lock_contended` — a blocked merge, **not** a halt

Contrast the two categories above, and `stash_failed` (which *does* halt:
`project_root` carries dirty tracked files that could not be parked — a
shared hygiene fault that recurs identically for every subsequent task).
`park_lock_contended` is the opposite and **never halts the queue**: a
foreign git process held `project_root`'s `.git/index.lock` — typically a
red-main fix's `git commit --only`, or any other foreign git commit, holding it
across its pre-commit hook (see CLAUDE.md §"Working in the main checkout"). `advance_main` stands off for up to
`git.merge_park_lock_grace_seconds` (default 300s) and, if the lock is
still held, gives up having modified **nothing** — no ref move, no tree
write, no park, and the foreign lock left strictly alone.

That one merge is reported as a per-task **blocked** merge whose reason
names the lock path, how long it had been held, and how long we waited.
This is the ordinary, self-clearing shape — note that it ends there, with
**no** recovery sentence:

> `advance_main deferred: a foreign git process held /…/.git/index.lock
> for 301s (waited 300s). The merge did NOT land and NOTHING in
> project_root was modified. … transient and will be retried on
> re-dispatch.`

If the foreign lock appeared *mid-park* — after the pre-snapshot gate
probed it clear — `advance_main` already knew which uncommitted tracked
files it was about to park, and the reason names them so you can see
whether real WIP is implicated:

> `… Uncommitted tracked WIP in project_root at the moment of contention:
> CLAUDE.md, docs/task-authoring.md.`

That clause is absent on the ordinary gate path, where the dirty snapshot
has not been taken yet and no WIP is known to be at risk.

A foreign `git commit --only` (a red-main fix, say) whose pre-commit hook
outlives the 300s grace produces exactly that: a blocked merge, **no** destructive advice,
and **nothing for you to do** — it is retried on re-dispatch.

The reason's last sentence comes from a holder check on the lock
(`orchestrator/src/orchestrator/index_lock_liveness.py::diagnose_index_lock`),
which has three outcomes:

- **A live git process may hold it.** The merge worker looks for
  processes named `git` whose cwd is in `project_root`'s own work tree
  (nested worktrees excluded) **and** which started before the lock was
  last written, and the reason names each one by pid and command:

  > … A live git process that started before the lock was written is
  > running in project_root's work tree and may hold it: pid 728900
  > (`git commit --only plans/x.md -m …`). A long pre-commit hook is
  > normal, so do NOT remove the lock: wait for that process to exit,
  > then re-submit the merge.

  When it names several processes it says "wait for those processes to
  exit".

  A `git` that started *after* the lock was written cannot have created
  it and is ignored. The common case is the merge worker's own read-only
  `git cherry` / `git log` children, which sit in `project_root` much of
  the time; they never mask a crashed leftover.

  A listed process wins **whatever the lock's age**: it may hold the
  lock, so wait and re-submit; never `rm -f` it. A reify pre-commit runs
  `verify.sh` for 10-60+ minutes, so a lock an hour old with a live
  holder is a healthy commit, not a crash (task 5229).
- **A complete scan found no live git process, and the lock was already
  older than the staleness floor when the merge worker first observed
  it.** This is the only case that gets the `rm -f` sentence:

  > `… The lock was ALREADY 3600s old when the merge worker FIRST
  > observed it, past the 300s staleness floor, and a complete /proc scan
  > found no git process in project_root's work tree, so it is likely a
  > crashed-git leftover: confirm no git process is running in
  > project_root, then clear it with rm -f /…/.git/index.lock and
  > re-submit the merge.`
- **Anything else** gets no recovery sentence: a young lock, or a scan
  that could not place a `git` that started before the lock was written
  (another user's, say, whose cwd it may not read). Unknown is never read
  as "nobody holds it". A `git` it cannot place that started *after* the
  lock cannot have written it, so it does not block the proof.

The age that counts is the one at the merge worker's **first
observation**, not the age in the line above. That post-wait age
necessarily exceeds the grace whenever we waited the grace out (it is the
initial age *plus* the wait), so the 301s example above is a perfectly
live commit. The floor is `max(git.merge_park_lock_grace_seconds, 300s)`,
**not** the configured grace alone. Tuning the grace *down* (including to
`0`, the probe-only fail-fast off-switch) shortens how long the worker
**waits**; it must never widen what counts as a crashed leftover. Tuning
the grace *up* does raise the bar. And the floor is only the second
condition: age alone never earns `rm -f`.

Do not check for a holder with `lsof` or `fuser` on the lock. git closes
the lockfile's descriptor before it runs hooks, so for the whole of a
pre-commit hook **no process has `index.lock` open**, and those tools
report nobody for a perfectly live commit. Look for the `git` process
itself: the pid the reason names, or any `git` whose cwd is
`project_root`. A candidate must also have started before the lock's
mtime: compare `ps -o lstart= -p <pid>` with `stat -c %y <lock>`. Removing a live commit's index lock corrupts that
in-flight commit, which is also why `advance_main` never removes the lock
itself.

A proven crashed leftover **skips the wait entirely**: it is reported
immediately, with the same `rm -f` sentence, and its reason reads
`waited 0s`, which is correct, not a mis-report. That reason is rendered
from the same scan that skipped the wait, so a `git` that appears a moment
later cannot turn it into "wait for that process". After a full wait, the
reason instead names whoever held the lock at the deadline. Waiting cannot clear a
lock nobody holds, and the merge worker is serialized, so burning the
full grace on every queued task until you clear the file would just be a
slow-motion version of the stall this whole mechanism removes. A lock
with a live holder, or one the scan cannot prove unowned, always gets the
full wait, however old it is.

One window the gate cannot cover: it is a *probe*, so a foreign process
can still grab the index between it and the post-advance
`read-tree -u --reset HEAD` that syncs `project_root` to the new HEAD. By
then main has already landed, so this is **not** reported as
`park_lock_contended`; instead the sync stands off for the same grace and
**retries in place**. If both attempts fail you get a
`read-tree failed after advancing main — working tree is stale` ERROR in
the log with the merge still reported as `advanced` — at which point
`project_root`'s tree is genuinely out of sync with `main` and a manual
`git -C <project_root> read-tree -u --reset HEAD` (after confirming no
git process is running there) is the fix. Left alone, the next advance
reads the whole old-main→new-main delta as dirty WIP.

The stand-off budget is **green tier** — retune it live with
`mcp__escalation__reload_config`, no restart (the value is re-read per
advance).

### Abandoned merge-deferred members (task 4737)

A task parks at `merge-deferred` to wait for a train. Train state lives only
in the merge worker's memory, so a restart, or a train derail that raced the
member's own park write, can leave members parked with nothing that will ever
move them again. The generic stranded reconcile still never touches
`merge-deferred`. This sweep owns that status instead. It runs as the last
step of every stranded-reconcile pass (`stranded_reconcile_interval_secs`,
default 900s). It has no config knob of its own.

**What counts as abandoned.** A `merge-deferred` member with **none** of
these owners:

- a train the merge worker still holds lists it;
- a live `merge_request` or workflow submit under the member's own task id
  holds it, from the submit until the request resolves (task 7022);
- a live workflow holds it;
- a live claimant holds it (`claimant_run_id` with a heartbeat inside
  `claimant_liveness_ttl_secs`);
- an open escalation pins it;
- it carries a carrier hold, the `metadata.merge_carrier_hold` record (task
  13019; its shape is under "The carrier-hold record" below);
- a peer of its declared train (`metadata.train`) is still active in any
  other non-terminal status (`pending`, `in-progress`, `blocked`,
  `infra-hold`, …), or is itself held.

A member must be abandoned on **two consecutive passes** before anything
happens. A failed task listing resets that count.

**What recovery does.** It runs through the merge lane's own re-drive, so the
outcomes match a train derail:

- **Branch already on main, landing attributable** → `done`, provenance kind
  `found_on_main`.
- **Branch already on main, landing not attributable** (no commit cites the
  task) → a `provenance_unattributed` escalation, and the member is
  re-pended rather than credited with a landing nobody can attribute.
- **Branch already on main, but a `metadata.delivered_checks` capability
  check withholds the done-write** → the member is reverted to `pending` and
  re-dispatched normally.
- **Branch not on main** → un-stacked off any unlanded train base (from the
  durable stack-base ledger refs) and re-pended.
- **Declared train** → re-driven through its **tip** (the last member by
  train order), **not** un-stacked, because only the tip's branch carries
  every member's commits. If the tip is not on main it is re-pended and the
  other members stay parked: when the re-dispatched tip parks again, it finds
  every member `merge-deferred` and enqueues the train's group merge itself.
  If the tip is already on main, the train landed, so the other members are
  re-driven in the same pass, each settled from git by the outcomes above.

**A re-pended member resumes at the merge phase (task 6658).** A member
re-pended because its branch is not on main (or is on main but unattributed)
first gets `metadata.merge_retry_pending` stamped with its branch tip. Its
re-dispatch then goes straight to the merge phase, skipping plan, execute,
verify and review, as long as that tip is unchanged, still merges cleanly
onto main, and the task has a plan with files. Otherwise it runs the full
pipeline.

"Unchanged" is checked after the re-dispatch reuses the worktree, and that
reuse moves the branch first:

- A member with no train, or a train's order-0 member, is rebased onto
  current main. It resumes at the merge phase only if main has not moved
  since the re-drive. Main usually has moved by then, so such a member
  usually runs the full pipeline.
- A declared train's tip (order > 0) is rebased onto its predecessor's tip.
  That leaves its SHA unchanged while the predecessors are unchanged and the
  merge lane has not already rebased the tip onto main.

When the SHA moved, the stamp is cleared and the full pipeline runs. So the
stamp pays off mainly for a declared train's tip parked before any lane
rebase (`TRAIN_INCOMPLETE`, for one): it parks `merge-deferred` again at once
and enqueues the group merge. A solo member that re-runs plan, verify and
review after a re-pend is therefore expected, not a fault.

A stamp that cannot be written (the branch does not resolve, or the task
store rejects the write) is logged at WARNING and the flip to `pending`
still happens.

**The escalation.** Each target the sweep acted on gets one
`merge_deferred_abandoned` record from `harness-merge-deferred-recovery`
(on the tip, for a declared train), deduped only against an open record of
the same category **and** severity, so an open receipt never hides a later
failure:

- an `info` L0 (`close_only`) when every member was recovered. It is a
  receipt: it never pins, and at L0 it is invisible to the open-L1 checks a
  workflow treats as a human hand-off, so the re-dispatched member runs
  normally.
- a `blocking` L1 (`investigate_stranded_merge_deferred`) when any member was
  not: a re-drive error, stale done-evidence, or a memoized provenance
  conflict. That record pins the member, so the sweep leaves it alone until
  you resolve it. Inspect the branch against main, settle the member's status
  by hand, then close the escalation.

**A carrier is marked done when its request lands (task 13019).** No
workflow awaits a request submitted with `merge_request`. The merge lane
therefore reports each such single request that settles on main, and the
harness writes the done itself as the request settles
(`orchestrator/src/orchestrator/carrier_landing.py::CarrierLandingCloser`).
It acts only on a task that is still `merge-deferred` and that no workflow
holds (`Scheduler.is_workflow_held`). The file hold the carrier's own merge
took at submit (see "File holds for a merge no workflow awaits" below) is not
a workflow, so it does not stop the close:

- **The lane landed it** → `done`, provenance kind `merged`, at the commit
  the lane advanced main to. This holds for a rebased landing too.
- **The lane found it already landed** → `done`, provenance kind
  `found_on_main`, at the commit on main that patch-id evidence attributes
  the work to. When the work is on main but nothing attributes it
  (`no_attribution`), the closer files a blocking `provenance_unattributed`
  L1 from `harness-carrier-landing` instead, and the task stays parked: that
  open record pins it, so nothing dispatches it. One example is a branch
  fast-forwarded onto main whose commits cite no task.

Neither write files a `merge_deferred_abandoned` record. A done task is not
`merge-deferred`, so the sweep never lists it.

**A landing the closer could not settle yet is retried (task 15904).** Three
outcomes say nothing final: the task's status could not be read, git could not
answer the landing evidence (`git_error`), or the done-write raised. The closer
journals each landing before it first tries to settle it, in
`data/orchestrator/guards/unsettled_landings.json`
(`orchestrator/src/orchestrator/unsettled_landings.py::UnsettledLandings`).
The `carrier-landing-retry` service settles whatever is still there every
7.5 minutes (`carrier_landing.py::RETRY_INTERVAL_SECS`), and a restarted
orchestrator does so at startup. So a carrier that landed during a fused-memory
outage is marked done within minutes of its end, with nothing for you to do.
A done-write can also be applied while its reply is lost. The next pass then
finds the task already `done` by that landing, repeats the same write, and so
still releases `merge_carrier_hold` and consumes the landed-outbox row.

A landing still unsettled after 30 minutes (`carrier_landing.py::ALARM_AFTER`)
files one `info` L1 `merge_deferred_abandoned` record from
`harness-carrier-landing` (`check_task_store_and_git_health`), whose detail
names the last outcome. The closer keeps trying, and resolves that record
itself once the landing settles. If the task store and git are healthy and the
record stays open, for example because the branch's ref is gone, stamp the task
done by hand with the commit that carries its work, and set
`merge_carrier_hold` to `false` in the same sitting. The next pass then closes
the record.

**A landed carrier the closer did not close.** Two outcomes are final, are not
retried, and leave the task as it was. The landing evidence found none of the
branch's work on main, or a `metadata.delivered_checks` check withheld the
done-write. Each files one `info` L1 `merge_deferred_abandoned` record from
`harness-carrier-landing` (`stamp_carrier_done_by_hand`) at once, whose detail
names the outcome. A stale done-evidence refusal goes to
`provenance_conflict` instead. The info record never pins, so an unheld
carrier is still re-driven by the sweep. A carrier under a
`metadata.merge_carrier_hold` is closed by nothing else, so act on that record:
if the carrier is still `merge-deferred` and its work is on main, stamp it done
by hand with the commit that carries it, and set `merge_carrier_hold` to
`false` in the same sitting.

A request whose `task_id` is not a task id, such as a deploy branch name, or
names no task, has no carrier: its landing settles quietly and files nothing.

One gap: if a carrier's branch is already on main when you submit it, as an
ancestor of main or by patch-id, `merge_request` answers `already_merged` at
the door and never enqueues it. The closer never sees that carrier, so stamp
it done by hand.

A hand-stamped done goes through `set_task_status`, not
`Scheduler.mark_done`, so it does not reset the hold. Set
`metadata.merge_carrier_hold` to `false` yourself whenever you stamp a carrier
done by hand or cancel it. A hold left in place holds the task again if it is
ever reopened and parked `merge-deferred`: the sweep then never re-drives it,
and alarms once the old `since` is more than 24 h back.

**The carrier-hold record.** A hold says who holds the carrier, since when and
why. Set it with `update_task`, taking `since` from
`date -u +%Y-%m-%dT%H:%M:%SZ`:

```
update_task(
  id="<carrier id>", project_root="<project root>", metadata_mode="merge",
  metadata={"merge_carrier_hold": {
    "holder": "prd-session merge-carrier-alarm",
    "since": "2026-12-31T09:00:00Z",
    "reason": "lands the merge-carrier-alarm PRD family"}})
```

- `metadata_mode="merge"` replaces the whole value under the key, so every
  write, a re-stamp included, sends all three fields.
- A malformed value does **not** hold: a missing or blank field, a `since`
  with no UTC offset, or anything that is not a record. The sweep logs a
  WARNING naming the task and the defect, and re-drives the task after two
  passes like any unheld member.
- A bare `true` is the legacy form. It still holds, but it alarms on the next
  pass, because its age is unknown.
- `false` releases the member.
- An orchestrator process started before task 15758 landed honours only a bare
  `true`: to it a record is no hold, so it re-drives the carrier. Before you
  rely on a record, check that the project's unit started after the landing
  (`systemctl --user show -p ActiveEnterTimestamp orchestrator-<project>.service`).
  If it did not, set a bare `true`, and replace it with the record once the unit
  has restarted.

**The 24 h carrier-hold alarm (task 15758).** Once a hold's `since` is more
than 24 h back (or, for a mistyped one, more than 24 h ahead), the sweep files
one `blocking` L1 `merge_carrier_hold_overdue` on the carrier, naming its
holder, `since` and reason. The sweep never re-drives a held carrier, however
old the hold, and the alarm never pins the task for the sweep. Do one of
these, then close the record:

- land the carrier;
- if it is still being carried, re-stamp the record with a new `since`;
- if nobody carries it, release it with `false`.

Closing the record without one of those re-files it on the next pass. Leaving
it open after a release makes the re-dispatched workflow treat the open L1 as
a human hand-off.

**Parking a carrier before you submit it.** A `/prd` decompose lands its PRD
family through one carrier task, parked `merge-deferred` under
`merge_carrier_hold` before any root task depends on it; this is the walk's one
home. While the carrier is still `deferred` in the planning batch, give it a
guard dependency on a task that stays `deferred` through the walk (a
not-yet-committed task of the same batch works), so the scheduler cannot
dispatch it in the moment it is `pending`. Then `commit_planning` the carrier
alone to `pending`, and `set_task_status` it `pending` → `in-progress` →
`merge-deferred` (all three edges are in
`shared/src/shared/task_transitions.py::_UNION`, which `ActorClass.HUMAN`
uses; `deferred` → `in-progress` is not). Set the
`metadata.merge_carrier_hold` record (above), and remove the guard
dependency. When the
carrier's branch lands, the closer above marks it done, kind `merged`, at the
landed commit, and `Scheduler.mark_done` resets the hold.

**Holding a member during a hand-carry.** `merge-deferred` is no longer a
hold the sweep ignores, and Table A still refuses `merge-deferred → deferred`.
To keep the sweep off a member you are carrying by hand, do one of these:

- set the `metadata.merge_carrier_hold` record (above), and set the key to
  `false` to release the member. `Scheduler.mark_done` resets it to `false`
  when the task goes done through the closer or a workflow. A done stamped
  by hand with `set_task_status`, and a cancel, do not reset it, so set it to
  `false` yourself then;
- set a live claimant with `set_task_claimant` and keep its heartbeat fresh;
- keep a non-`info` escalation at L1 or above open on it. An `info` record
  never pins, and neither does an L0 whose filing incarnation is dead.

A carrier walked to `merge-deferred` and submitted with `merge_request` is
held for as long as its request is live. The two-pass count starts only once
the request resolves without landing (blocked, cancelled, or superseded into
a train that derailed). A carrier hold covers that gap as well. Re-read the
task after any non-landed outcome.

### Deferral sweep: releasing lapsed holds (task 6526)

Every running orchestrator runs a `deferral-sweep` background service
(`orchestrator/src/orchestrator/deferral_sweep.py`). It is the only thing
that releases a `deferred` task on its own. It keeps running while the
scheduler is halted. Each pass reads every `deferred` row and acts on its
`metadata.deferral` kind (kinds: `docs/task-authoring.md` §9 "Deferring a
task"):

- **`until_condition` past its `expires_at`** → released to `pending`, cause
  `expired`.
- **`held_by_session` whose holder process is dead** → one informational
  notice the first time the sweep sees it dead (below). After the hold's
  `grace_secs` of observed death the row is released to `pending`, cause
  `holder_lost`. A live holder is never notified or released, however long it
  waits. A holder on another host, or one whose liveness cannot be read, is
  held and surfaced.
- **Every other kind** is never released. A missing or invalid record is
  surfaced.

Guards on a release:

- A row with a live claimant is skipped.
- A `holder_lost` release waits while the merge lane holds the task, or while
  the merge lane cannot be read.
- No dead holder's row is released before its notice is on file.
- While the scheduler is paused nothing is written. The pass counts the row
  as `would_flip`, and the notice says the release waits for the resume.
- Each release is a compare-and-set on the record the sweep read
  (`expected_stamped_at`). A session that re-stamps the hold first wins.
- A write that echoes no `deferral_cleared` means fused-memory predates the
  deferral gate. The sweep surfaces the row and stops releasing for that pass.

Death is timed from when this process first saw the holder dead, in memory,
so an orchestrator restart starts the grace again. The notice is not filed
twice: the sweep looks for an existing one, in any status, before filing.

**Holder notices.** A notice is a level-2, severity `info` record, category
`deferral_holder_lost`, role `orchestrator-deferral-sweep`, filed on the
sentinel `task_id` `deferral-holder:<host>:<boot_id[:8]>:<pid>:<start_ticks>`.
It names the held tasks with their worktrees and branches, and when they will
be released. Nothing waits on it. The L2 watcher closes it with action
`close_only` once read (`skills/escalation-watcher/SKILL.md`
"`deferral_holder_lost`"), and never re-pends the tasks from it. To keep the
hold, `/resume` the session and re-stamp the hold with the new pid within the
grace.

**A release that keeps failing.** When the write to `pending` fails on
`deferral_flip_failure_streak` passes in a row against the same record, the
sweep files one born-at-L2 `urgent` record, category `deferral_flip_stuck`,
task id `deferral-flip:<task id>`. Once that record is on file, it stops
retrying that task until the task's deferral record changes. Until then (no
escalation queue, or a filing that failed) it keeps retrying both the release
and the filing on every pass.

**Keys** (restart-only: read once when the service registers, so a
`reload_config` edit takes effect only after a restart):

| Key | Default | Meaning |
|---|---|---|
| `deferral_sweep_enabled` | `true` | register the service at all |
| `deferral_sweep_interval_secs` | 60 | seconds between passes; at most `shared/src/shared/task_deferral.py::LAPSE_OVERDUE_AFTER_SECS` / 2, so an expiry cannot go overdue between passes |
| `deferral_flip_failure_streak` | 5 | consecutive failed releases of one record before `deferral_flip_stuck` |

**Events.** `deferral_sweep_pass` (`evaluated`, `flipped`, `would_flip`,
`notified`, `surfaced`, `failed`) is edge-triggered. It is written only for
a pass that released, would have released, notified or failed, or whose
surfaced set changed. A quiet stretch with no such event is normal, not a
stopped service. Each release also writes one `deferral_expired` event
(`task_id`, `kind`, `cause`, `record`). A newly surfaced hold is logged at
WARNING as `deferral sweep: newly surfaced holds`.

### Follow-up riders (task 8440)

A held low follow-up can ride on a medium-or-higher task that is about to touch
the same files. The host's plan does its work, and the two land together.
Design: `plans/followup-riders-prd.md`. The fields on the tasks
(`rider_of`, `rider_ledger`): `docs/task-authoring.md` §8.

**Modes.** `riders.mode` in a project's `dark-factory-orchestrator.yaml`, hot
through `reload_config`. No code flips it: each change is the operator's decision.

| Mode | What a host dispatch does |
|---|---|
| `observe` (default) | records which follow-ups it could carry, on their `rider_ledger` |
| `shadow` | also runs one architect pass over the offers, on the `riders.shadow_sample` share of hosts, records its verdicts and cost, and applies nothing |
| `offer` | runs that pass on every host with offers and carries what the architect accepts |

**Switching it off.** The observation report (task 8441) prints a `KILL` line
when hosts with riders pay too many extra verifies. The answer is a config
edit: `riders.mode: observe`, or `riders.enabled: false`. Both stop new carries
only. Riders already carried still close or are released as below.

**How a carry ends.** With no action from anyone:

- **The host lands `done` by a commit on main.** Each rider whose steps were
  all done is closed `done` in the same write, with
  `done_provenance {kind: merged, commit: <the host's>}`. This holds for a
  `done` stamped by hand too, as in the `/merge-queue` procedure.
- **The host is cancelled, or finishes any other way.** Each rider goes back to
  the held pool, still held, and can be offered again. A cancel needs no
  `children` entry for it: the reply lists it in `defaulted_keep`.
- **The host's own workflow lets the rider go**, when it is dispatched again, at
  its review, at a re-plan or at its merge, because its plan did not or
  will not do the rider's work.

A close never holds up its host: one that cannot be written becomes a release.
There is one thing about a rider that does hold a host, before it merges: the
store has not confirmed what the host's plan says of its riders. See "A host
that waits for the store" below.

| `last_release_reason` | Meaning |
|---|---|
| `steps_undone` | the host reached review with a step of the rider not done |
| `step_removed` | a re-plan left the rider no step |
| `file_dropped` | the plan no longer declares any file of the rider |
| `records_lost` | the plan has no record of accepting the rider |
| `not_deliverable` | the host landed, but nothing had recorded the rider's steps as done |
| `host_not_merged` | the host is `done` without a commit on main |
| `host_cancelled` | the host was cancelled, or its row is gone |
| `host_stalled` | the carry is over 14 days old and the host is not at work |
| `close_failed` | the host landed, but the rider's own close was refused, for example because someone had deferred the rider |
| `human` | an operator called `release_rider` |

**Releasing a rider by hand.** `mcp__fused-memory__release_rider(project_root,
host_id, rider_id)` puts a carried rider back in the held pool. The operator or
the escalation watcher uses it when the rider must not wait for its host: its
work is wanted now, or an escalation about the host turns out to be about the
rider's steps. It answers `released: false` and writes nothing when that host
does not carry the rider. To dispatch the rider at once, also remove its edge
on the follow-up holder (`remove_dependency`).

Prefer a host that is not running. A running host learns of the release only at
its next review or merge, so its session may still do the rider's steps, and the
follow-up may then be done twice. The release also rewrites the host's `details`, so
that host's merge entry requeues it once, with cause `task_text_amended`, to
revalidate its plan.

**The carry sweep.** fused-memory runs `reconcile_carries` for every known
project at startup and then every `riders.carry_sweep_interval_secs` (default
3600, restart-only, in `fused-memory/config/config.yaml`; absent there means
the default). It settles the riders of a host that finished while no rider code
ran, releases the `host_stalled` ones, and returns a rider to `pending` if the
cancel of its own host had blocked it. A host that is `in-progress` or
`merge-deferred` keeps its riders at any age.

**What to grep.** In the fused-memory log:

- `Rider carry sweep: at startup, then every` — the loop started.
- `rider_carry_sweep_failed: project_root=` — a whole pass failed for one project.
- `rider_carry: the sweep could not settle the riders of host` — one host failed; the next pass retries it.
- `rider_carry: host <id> lands without one of its patches` — a close or release was refused, and the host landed anyway.
- `rider_carry: .* but was not journaled` — a rider closed or was released, and only its event is missing. A closed rider may also lack its landed-files entry, which `fused-memory/scripts/rebuild_task_landed_files.py` adds.

In the orchestrator log, `release_rider failed for`,
`stamp_rider_deliverability failed for`, `find_tasks_by_metadata failed for` and
`its rider carries were not reconciled` each name the host.

**A host that waits for the store.** A failed release, stamp or lookup is tried
again the next time the host settles its riders, and the host does not merge
until the store has confirmed them. Once a host is done, a rider still stamped
deliverable is closed as `done`, so a merge on an unconfirmed rider could close
work nobody did. The same holds when the workflow marks its host done without a
merge, because the work is already on main. The workflow sends such a host back to
`pending` with requeue cause `rider_carries_unsettled`, and its next dispatch tries again. A failed
lookup holds only a host whose plan names a rider, or whose `details` hold a
`Riders:` block. The block counts because a replan or recut ruling retires the
plan and leaves its riders carried.

The requeue counts toward `requeue_cap`, so a store that keeps refusing ends in a
blocked host with an escalation. The log lines above say which call is refused and
for which rider. Mend that fault and the next dispatch goes on. When the refusal is
about one rider, calling `release_rider` for it by hand also lets the host go on. It
does not help against a lookup that fails.

Do not land or stamp such a host by hand until its riders are settled: no workflow
check runs on that route, so a rider still stamped deliverable is closed as `done`
undelivered. First call `release_rider` for each rider the log lines name, or let a
dispatch settle them.

A stamp can still be missing when a host lands outside its own workflow, for
example by a `done` stamped by hand. That costs a `not_deliverable` release: the
follow-up is held again although its work landed, so close it by hand.

**Counting.** `rider_ledger.releases` and `last_release_reason` on the task, and
`followup_hold.promoted.by: rider` on one that landed with its host, are the
lasting record. `runs.db` has a `rider_released` row for each release a workflow
decided. fused-memory's own events (`rider_closed`, `rider_released`,
`rider_close_failed`, `rider_reconciled`) are deleted after about an hour.

### Restart rejoin: a recovered merge request that failed fixably (task 10216)

A merge request recovered from the journal at startup has no workflow
awaiting it. When it fails in a way the task's own workflow can fix, the
task is sent back to that workflow at the merge phase instead of being
blocked. The outcomes that rejoin are the keys of
`orchestrator/src/orchestrator/recovered_merge_owner.py::REJOIN_ON`; read the
table there. In short: a content conflict with main, and a red merge verify.
Every other outcome keeps the task-7277 behaviour: the task is blocked and
one L1 is filed.

**The record.** A rejoin writes the task's `merge_rejoin` metadata record
(`shared/src/shared/merge_rejoin_record.py::MergeRejoinRecord`): a `stamp`
naming the request, its outcome kind, reason, branch tip, files and
`stamped_at`, and a `count` of rejoins since the task last landed. The stamp
is written before the task is moved to `pending`. The count is bounded at 2;
a third fixable failure before a landing blocks the task and files the L1
instead. A stamp that does not reach the store also blocks the task and files
the L1. A pend that fails after the stamp landed does not: the task has
rejoined, its hold passes to the stamp, and the stranded sweep pends the
stamped `in-progress` row. The record is reset when the task goes `done`.

**The workflow side.** On its next start the workflow consumes the stamp
(the count is kept) before it takes any path. A consume the task store does
not land (the write is refused or raises) requeues the task with cause
`rejoin_stamp_unconsumed`, the stamp kept, and takes no path. That requeue
counts against the requeue cap, so a store that keeps refusing ends at the
cap's block.

After a landed consume, the task skips planning, execution and review when
its work and its plan are both there. The work is there when the worktree's
HEAD carries the stamped tip's changes, compared by patch content
(`git cherry`), not by commit id. So the rebase onto main at the start does
not hide the work when main has moved. An edit on main inside the context
lines of one of the task's hunks changes the patch and reads as
`work_missing`. That errs safe: the full pipeline runs review again. When git
cannot answer (an unknown tip commit, a missing worktree, a lock or I/O error)
the cause is `work_unreadable`, and the full pipeline runs too. The plan is
there when `plan.json` lists files. Without either, the full pipeline runs.

With both, the stamp's kind picks the path:

- A content conflict, or a branch that needed a rebase (stored as
  `content_conflict`), goes straight to the merge phase.
- A red merge verify is repaired first. The merge phase's first attempt hands
  the recorded failure to the handling a live red verify gets: the
  `post_merge_verify` L0 to the steward, `reviews/merge.json` and the
  `merge_blocked` event. An integration-skew failure goes to the same human
  L1 it would get live. Nothing is submitted until the steward resolves the
  L0, and then the task submits one fresh merge request.

**The event.** Each step emits `task_rejoined_merge` with `step`:
`stamped` (the owner wrote the stamp), `entered_merge_phase`,
`repair_then_merge`, or `fell_through` with a `cause` of `no_plan`,
`plan_has_no_files`, `tip_unrecorded` (the stamp carries no tip),
`work_missing` or `work_unreadable`.

To follow a `repair_then_merge`, look for the task's `post_merge_verify` L0
and the steward's resolution of it, then for the one fresh merge request the
task submitted after that.

**The held files.** The task keeps the files its recovered request held
from startup until it is dispatched again, so no other task takes them in
between. The stamp owns that hold, and a restart restores it from the stamp
(`lock_acquired` with reason `rejoin_stamp`). At dispatch the task's own
files are added to the held ones; nothing is released. A dispatch the
allowance reserve puts back before its run slot is kept gives back only the
files it added (`lock_released` with reason `put_back`); the stamp's hold
stays and waits for the next start (task 13826). One status rule
decides the hold, in a running process and across a restart alike: it is
kept while the task is anything but `done` or `cancelled`.

A hold a stamp owns waits for a start, and everywhere counts as nobody being
on the task: `Scheduler.held_task_ids` and `Scheduler.is_actively_held` leave
it out (ruling esc-10216-5). So the claimant lease does not stamp the row, the
dispatch gate does not refuse it, and the stranded sweep may set a stamped
`in-progress` row `pending` once no live claimant remains. Its locks stay in
the lock table. A hold restored for a request still in the queue counts as
held, as before. A request that finishes while a dispatch of its task is
still being confirmed cannot release its hold under that claim. If the
confirmation then refuses the task, the next `rejoin-wait` pass releases the
hold (`lock_released`); until that pass, up to
`stranded_reconcile_interval_secs` later, the task, even one its request left
`blocked`, still holds its files and carries this process's claimant. If the
dispatch is confirmed, its workflow keeps the files (task 13870).

**The wait bound.** `merge_rejoin.max_wait_secs` (default 21600, six hours;
green tier, read at each pass) bounds how long a stamped task may wait for
its dispatch. The `rejoin-wait` service runs on
`stranded_reconcile_interval_secs` and files one `merge_request_stuck` L1
from `harness-rejoin-wait` per overdue stamp. The L1 states the row's live
status and its claimant (run id and heartbeat, or none), read just before
filing. The hold is kept. The key is
deliberately absent from project yaml until every orchestrator has restarted
on this code.

**What you do with that L1.** Find out why the task is not dispatching: its
dependencies, run-slot pressure, the host-load hold, the allowance reserve
hold, or a status that is no longer `pending`. A pin does not hold it back:
it starts ahead of every pin but the main-health-fix pin (§"Start-first step"). If the work should not land,
cancel the task; that releases the hold. If it should, clear what blocks the
dispatch. The task's start closes the L1: once the start consumes the stamp,
`harness-rejoin-wait` resolves it, naming the stamp's request.

### Start-first step: a waiting rejoin task starts ahead of everything but the main-health-fix pin (tasks 13821, 13854)

Leo's ruling of 2026-12-13, shared with
`plans/resume-interrupted-tasks-prd.md` §5.3 and §6 choice 2: a task that
waits to be started again is started before any other task, pins and
critical tasks included.

Leo's second ruling, 2026-12-13, at the restart-resume decompose gate
(esc-10301-1; `plans/resume-interrupted-tasks-prd.md` §4 and §7 invariant
10): the main-health-fix pin stays ahead of the step. With the 10 to 20
resumed tasks a restart adds, the red-main repair would otherwise wait about
10 to 30 minutes for a free run slot. When every other slot is taken, the fix
still has its reserved slot: a MAIN_HEALTH_FIX-scoped pass skips both phases.

**Where it sits.** Phase `select_start_first` in
`orchestrator/src/orchestrator/scheduler.py::Scheduler._TICK_PHASE_ORDER`,
after the host-load hold is computed (`psi_gate`), immediately after
`select_main_health_fix`, and before every operator and watchdog pin, and so
before critical tasks.

**The main-health-fix pin goes first.** Phase `select_main_health_fix` starts
a pass candidate that is a main-health fix
(`orchestrator/src/orchestrator/main_health_fix_owner.py::is_main_health_fix`)
and that `OverrideStore.pin_main_health_fix` pinned. An operator's pin of the
same task is an operator pin and not a member. Several such pins are tried in
pin order, through the same dispatch loop and gates (the host-load hold with
the fix's existing exemption, lock admission, the store re-read). A refusal
records nothing, and the pin phase later in the pass handles the fix as
before, its reservation and `pin_blocked` report included.

**Members.** The pass's candidates whose restored hold waits for a start;
today that is a hold a rejoin stamp owns. Order: oldest wait first (the
stamp's `stamped_at`), then task id. One function decides both:
`orchestrator/src/orchestrator/restored_hold.py::start_first_order`.

**What it obeys.** Pause; the host-load hold, with no exemption of its own (a
main-health fix is exempt by its own predicate); the allowance reserve hold;
dependency and delivered-check verdicts; lock admission; the store re-read
at claim confirmation; the run-slot limit; and the dispatch scope (a pass
scoped to the main-health-fix reserve skips it). A member that cannot start
is passed over, and the step itself records nothing against it: no run slot,
park, reservation or skip count. It keeps its files, and the next member is
tried. When no member starts, pins and the rest of the pass run as before,
and the scored phase later in that pass treats a member as an ordinary
candidate, so a member can show a skip count or a park from that phase.

**How to read it.**

- A `scheduler_tick` event with `terminal_phase: select_start_first` names a
  start this step made.
- A `scheduler_tick` event with `terminal_phase: select_main_health_fix`
  names a start of the main-health-fix pin.
- `get_scheduler_state` field `start_first_queue` lists the waiting members
  in start order, each with `task_id`, `kind` and `waiting_since`. A member
  the next pass's gates would refuse is still listed.
- A host-load deferral of a member shows as `dispatch_deferred` naming it.

### Starts on queued work (`early_start`, plans/start-on-queued-work-prd.md)

A start on queued work starts a pending task although some of its files are
held, because every holder that would refuse it has finished and is waiting to
merge. Its branch starts from main merged with those holders' branch tips. The
design, its terms and its rulings live in `plans/start-on-queued-work-prd.md`;
this section is only how to read and steer it.

**Writer and sealed** (PRD §1, §5.2). An attempt is one run of a task from a
start until its slot ends. An attempt is **sealed** while it has a live merge
request, or while it waits at merge entry with every edge in order; any other
holder is a **writer**. A sealed holder is not changing its branch, so a task
can start on top of it: the task is then **built on** that attempt, through a
`lock` edge (they share a file) or a `dependency` edge (it is an unfinished
dependency). A writer still refuses the key as before. The register of
attempts is `orchestrator/src/orchestrator/attempt_register.py`; the edges are
in the lock table and, durably, in the stack-base ledger keyed by the base
commit.

**The events** (`shared/src/shared/run_events.py`, which documents each
payload):

- `lock_acquired` carries `built_on` (`[{task_id, kind}]`) when the start was
  built on other work; an ordinary start has no such key.
- `early_start_dispatched`: the branch was started on a base built from main
  and the tips (`base`, `main`, `edges`).
- `early_start_base_refused`: the start was abandoned before its first agent
  ran, back to `pending` without a count. `reason` is a value of
  `orchestrator/src/orchestrator/queued_work_launch.py::LaunchRefusal`, which
  lists them all.
- `early_start_waiting`: the task reached merge entry and is sealed, waiting
  for the attempts it names to land.
- `early_start_settled`: its own work was moved onto main and its ledger
  record dropped; it now submits like any task. `own_work` says how:
  `replayed` (its own commits), or `carried` (see "A branch that merged main"
  below), with `carried_from` naming the original tip.
- `early_start_returned`: a dependency it was built on dropped out, so it went
  back to `pending` with its branch and record.
- `early_start_paused`: the self-pause below.
- `early_start_main_conflict`: a `replay_conflicts` refusal was confirmed on
  main alone (`commit` is the first own commit that conflicts, `paths` its
  conflicted paths, `retry_at` the epoch second it lapses); see "Replay
  conflicts on main" below. `recorded: false` means its ref could not be
  written, so this restriction will not survive a restart.
- `early_start_main_conflict_lifted`: that restriction ended; `reason` is
  `resolved`, `branch_gone` or `window_elapsed`.

**Reading the live state.**

- `get_scheduler_state` field `holder_roles` maps each held key to its
  `writers` and `sealed` holders; field `built_on` maps each task to the edges
  of its live attempt (`task_id`, `kind`); `held_by_task` names every holder.
- `get_task_runtime_state` gives each in-flight task an optional `queued_work`
  facet (`shared/src/shared/task_runtime_state.py::QueuedWorkEntry`), absent
  when there is nothing to show: `built_on` lists each edge with the built-on
  task, its attempt serial, the kind and that attempt's state (`working`,
  `sealed`, `ended`); `sealed_holders` maps each of the task's files to the
  other tasks that hold it sealed; `merge_entry_wait` lists the live attempts
  the task waits on at merge entry, empty when it is not waiting. The rule for
  that wait has one home,
  `orchestrator/src/orchestrator/queued_work_view.py::merge_entry_waits`,
  shared with the idle-workflow reaper.
- The dashboard's Task Detail shows the same facet as a **Built on** section:
  one chip per edge, the sealed holders per file, and the attempts it waits
  on.

**Escalations.** A wait at merge entry holds the task's slot and files, and
its owners are the live attempts it waits on. After
`early_start.merge_entry_alert_secs` (its default: `uv run --project
orchestrator orchestrator describe-config-key
early_start.merge_entry_alert_secs`) one L1 escalation, category
`merge_request_stuck`, agent role `harness-queued-work-settle`, names them; it
stays open while the wait lasts and is resolved when the wait ends. For a
main-health fix (`metadata.main_health_signature`) the same escalation is
filed at once when a task it waits on has its merge request waiting,
undecided, in a halted merge lane, and it names that request and lane. If
that lane was halted for the fix's heal, it is unhalted only when the fix
lands, so cancel or requeue the named request; the fix then cuts that lock
edge and replays onto main. After
`early_start.unknown_streak_alert` unknown answers in a row to "where is that
work?" (git failed), one escalation of category `landing_detector_git_error`.
Neither gates the task; it keeps asking every `early_start.settle_poll_secs`.
To unstick a long wait, unstick the attempt it names: the waiting task moves
when that one lands, is submitted again or drops out.

**A branch that merged main** (PRD §5.6 step 3, task 14699). A task's agent
may merge main into its stacked branch. The settle cannot replay such a
branch onto main without losing the merge resolutions, so it carries the
resolved tree instead: one commit holding the tip's tree, whose only parent is
the main the branch merged, so the stack base never lands. The carry runs only
on the evidence the PRD lists. Otherwise the task is blocked, and the reason
starts "The settle at merge entry stopped: task/<id> merged main, ..." and
names the condition that failed; that reason appears only when the settle
found a merge of main above the base. A reason "... the own work of
task/<id> above its recorded base could not be read ..." means the settle
could not tell whether the branch merged main, and its tail names the read
that failed (`orchestrator/src/orchestrator/own_work_replay.py::read_carry_evidence`).
A branch that never merged main keeps the replay's own reasons ("the replay
of task/<id> onto main ended ..."). When the evidence held but the carry
itself failed, the reason is "... the carry of task/<id> onto main ended
refused: ..." (nothing moved) or "... ended check_failed: ..." (the branch
moved, then a read-back or the record drop failed): read the tail of a
check_failed detail, which says whether the branch was put back on its old tip
or that putting it back FAILED; in the FAILED case the branch may still sit on
the carried commit and needs a look before the task is resumed. Nothing
switches it on: it arrives with the
normal merge-landed fleet redeploy. To check that it ran:

- the task has an `early_start_settled` row with `own_work` `carried`;
- `git for-each-ref refs/dark-factory/settle-carried/` lists
  `refs/dark-factory/settle-carried/task/<id>/<tip>`, which keeps the original
  tip. That ref lives only as long as its branch: a later carry prunes the
  refs of branches that no longer exist, so once the task branch is deleted
  after landing it may already be gone;
- after the task lands, `git merge-base --is-ancestor <recorded base> main`
  exits 1, because the base did not land. The recorded base is the `base` of
  the task's `early_start_dispatched` row.

**The switch.** `early_start.enabled` gates new starts on queued work only; a
task that already has edges finishes its settle whatever it says. Check its
tier with `uv run --project orchestrator orchestrator describe-config-key
early_start.enabled` (green: an edit hot-reloads), then edit
`dark-factory-orchestrator.yaml` and call `reload_config`, reading `applied`.
With it off, everything this section describes is a read: no scheduling
decision changes.

**The self-pause.** When `early_start.refusal_streak_pause` starts on queued
work in a row, across tasks, are abandoned for a fault (a refusal whose
`orchestrator/src/orchestrator/queued_work_launch.py::RefusalPolicy` has
`fault` set; the other refusals are expected and do not count), the feature
pauses itself: it emits `early_start_paused` with the reasons and files one
`infra_issue` escalation (sentinel `__queued_work_paused__`). Ordinary starts
go on. To resume, fix the fault, then switch `early_start.enabled` off and
reload, leave it off for at least one scheduler pass, then switch it on and
reload: a switch turned off and on again before a pass reads it off does not
end the pause. The pause escalation is resolved when the switch is seen off. A restart also ends
the pause, since it is kept in memory only, and closes an orphaned pause
escalation.

**The storm escape.** A task that goes back to `pending` without a count (an
abandoned start, a widening, a return) `early_start.requeue_streak_alert`
times in a row is offered only ordinary starts until it next starts, and one
`risk_identified` escalation says so (sentinel prefix
`__queued_work_requeue_storm__:`). It is resolved when the escape ends: at
the task's next start, when its requeue history is cleared, when it is done or
cancelled, and at a restart. Logic:
`orchestrator/src/orchestrator/queued_work_claim.py::StormEscapes`.

**Replay conflicts on main** (PRD §5.4 and §5.5, task 14698). When a start
is abandoned as `replay_conflicts`, the task's own commits are replayed onto
main alone, in the object store. If they conflict there, no other set of
holders can help, so the task is offered only ordinary starts: one
`early_start_main_conflict` row, and the scheduler logs "Task <id> not
started on queued work: main_replay_conflict" when it refuses one. Holder
changes do not end this, and it survives a restart unless its row says
`recorded: false`. At start-up the refs are read at the first pass with a
sealed task; if that read fails, a WARNING "Could not load the main replay
conflict ledger" is logged and it is retried at the next such pass. It is lifted, with an
`early_start_main_conflict_lifted` row, when the conflict is gone (the
branch, its stack-base record or main at the conflicted paths changed and the
replay is now clean), when the branch is deleted, or
`early_start.main_conflict_retry_secs` after the refusal that confirmed it
(its default and tier: `uv run --project orchestrator orchestrator
describe-config-key early_start.main_conflict_retry_secs`). The re-check runs
at most once per `early_start.settle_poll_secs`, in a pass that has a sealed
task. A probe that cannot answer, or a conflict only with the work the start
was built on, changes nothing. The record is a ref,
`refs/dark-factory/main-replay-conflict/task/<id>`, which
`git for-each-ref refs/dark-factory/main-replay-conflict/` lists. To lift it
by hand, delete that ref with `git update-ref -d` and restart the
orchestrator, since the running scheduler also keeps it in memory. Logic:
`orchestrator/src/orchestrator/queued_work_main_conflicts.py::MainConflicts`.

**The wait report.** `scripts/start_wait_report.py` prints the wait from ready
to first start, by priority and by declared-file class, plus the tasks still
waiting at the window's end; its docstring defines every term. It opens
`runs.db` and `tasks.db` read-only. Run it with the checkout's own
interpreter:

```bash
.venv/bin/python scripts/start_wait_report.py --days 14 --project-root /home/leo/src/dark-factory
.venv/bin/python scripts/start_wait_report.py --days 14 --priority high,critical
```

PRD §2 item 5 (Gate 2) compares a fortnight before the switch is turned on
with one after; `--since`/`--until` pin a window and `--json` dumps the rows.

### File holds for a merge no workflow awaits (tasks 10093, 10214)

A merge submitted for a task no workflow holds would otherwise leave that
task's files free while the merge waits in the queue. Two doors submit such a
merge: the `merge_request` MCP tool (a hand carry) and the stranded
verified-green reaper. At either, the merge takes the task's files that are
free, and holds them until the merge resolves.

**What it takes.** The keys of the task's declared files (`metadata.files`)
plus the files its branch changes, derived as every start derives them. They
are taken through the same count every start uses
(`orchestrator/src/orchestrator/recovered_merge_holds.py::RecoveredMergeHolds.take_for_merge`).
A key another task holds or parks is named, not taken. The take never refuses
the merge and never waits. It is taken just before the request is journalled,
so the journal records the keys taken (`held_lock_keys`). "No workflow holds"
means the task is not dispatched and holds no locks, or holds only another
merge request's hold, which the new request inherits.

**The holder.** The task becomes a sealed hand-carry holder: a restored hold
of kind `submitted_request`. With `early_start` on, a start that takes one of
its files is built on it (see "Starts on queued work" above). With
`early_start` off, that start waits. A held task in `blocked`, `deferred` or
`merge-deferred` is never started by the hold. A `pending` holder is refused
a start of its own while its merge is queued only with `early_start` on (its
own attempt is sealed). With it off, the task can be dispatched while its
merge is queued: its workflow's claim takes over the hold, and the owner then
leaves the merge's outcome to that workflow.

**How to read it.**

- The `merge_request` response carries `held_for_merge` (the keys taken) and
  `held_by_others` (each contested key with its holders: `task_id` and
  `kind`). Both are `[]` when nothing was taken.
- The `merge_queued` event carries the same two lists, and `source` names the
  door: `mcp` or `stranded-reaper`.
- A `lock_acquired` event with `reason: submitted_merge` is the take.
  After a restart, the re-take carries `reason: recovered_merge`.
- `get_scheduler_state` field `held_by_task` lists the task with its keys.

**When the hold ends.** At the request's outcome, through the one owner of
outcomes no workflow awaits,
`orchestrator/src/orchestrator/recovered_merge_owner.py::RecoveredMergeOwner`:

- A landing: a `pending` or `in-progress` task is marked done through the
  landed-outbox reconcile, and a `merge-deferred` carrier by
  `orchestrator/src/orchestrator/carrier_landing.py::CarrierLandingCloser`.
  `blocked` and `deferred` tasks keep their status.
- A fixable failure of a `pending` or `in-progress` task rejoins its
  workflow, and the hold passes to the rejoin stamp (see "Restart rejoin"
  above).
- A durable failure blocks a `pending` or `in-progress` task with one L1 from
  `harness-recovered-merge-owner`, whose detail names the door. Other
  statuses are left as they are. The reaper's own born-at-L2
  `stranded_merge_failed` record is filed as before.
- A cancel (`merge_cancel`) releases the hold.

**At a restart.** A journalled request that recorded `held_lock_keys` re-takes
exactly those keys, whatever its task's status. A request that recorded none
re-takes its journalled task files' keys only for an `in-progress` task
(task 10093).

**The accepted residual** (Leo's ruling of 2026-11-15). When another task
holds one of the files, the merge still proceeds and lands, and that holder
then builds on a changed base. The safety net is the re-verify of a merge
rebased onto overlapping changes
(`orchestrator/src/orchestrator/merge_lane/gates.py::_disjoint_skip_blockers`).

**Not covered.** A branch that is not a task, a task that was mid-work at a
stop, reservations, and architect-desync submissions (their workflow holds
the files).

### A merge phase stranded before enqueue (`merge_phase_stranded`, task 4589)

A workflow in the merge phase can stall before it ever enqueues a merge
request. Its task stays `in-progress`, its heartbeat stays fresh (the claimant
lease beats from one per-process loop), and the merge lane holds nothing for
it, so every liveness sweep calls it healthy. The specimen, task 4471, sat
three hours in that window with no event.

**The signal.** The scheduler keeps an in-memory stamp per task for the
pre-enqueue window. The workflow writes it at merge entry and again at the top
of each merge attempt. It is cleared when the merge request is durably
enqueued, and when the workflow slot exits. A task built on queued work also
clears it at its settle's first wait or verify at merge entry
(`orchestrator/src/orchestrator/queued_work_settle.py::QueuedWorkSettle`, task
15057), so the timed window holds no task-role verify unless
`pre_merge_reverify` is on, which is why that switch alone stands the sweep
down. The self-redeploy coordinator reads the same stamp for its merge-phase
grace.

**What holds a task.** A stamp past the threshold is recovered only if
**none** of these holds the task:

- no live workflow slot holds it (the stamp outlived its slot);
- its task status is anything but `in-progress`, or cannot be read, so a
  task you deferred or blocked by hand stays as you left it;
- a merge request or a train in the merge lane holds it;
- an open escalation pins it, such as an in-slot steward wait's L0.

**When the age starts.** The age starts no earlier than the last resume from a
fleet-wide usage pause. It also starts no earlier than the task's latest
escalation resolution, so a steward wait that has just ended, whose workflow
has not yet re-stamped, is not read as a strand. While `UsageGate.is_paused`
holds, the sweep does nothing. It learns of a pause only from the passes that
see one, so a pause that starts and ends between two passes is not floored and
counts toward the age. Such a pause is shorter than one interval, and the
threshold leaves room for one on top of the worst measured window
(364s + 900s < 1800s).

**When it runs.** As the last step of every stranded-reconcile pass
(`stranded_reconcile_interval_secs`, default 900s), so a strand is recovered
within about threshold plus one interval. It runs only while
`stranded_reconcile_enabled` is true: `false` turns it off with the rest of
the pass. No pass acts while `pre_merge_reverify` is on, because that rollback
switch puts a full task-role verify inside the stamped window, which the
threshold's basis below excludes.

**What recovery does.** Each task is judged at its own turn. Its open
escalations are read first, from the queue root alone. Only when none pins it
is its full history read, archive included, for its latest resolution and its
strand count. The record is filed before anything is done, and a failed read
or filing means no action.

- **First strand** → an `info` L0 (`close_only`) receipt from
  `harness-merge-phase-strand`, then the task is re-pended and its workflow
  cancelled (soft, then hard), as an escalation `restart` would.
- **Repeat strand** (any earlier record from `harness-merge-phase-strand`) →
  a `blocking` L1 (`investigate_merge_phase_strand`), then the task is parked
  `blocked`. The L1 pins it, so it waits for you. Find where the merge phase
  hung (the task's runs.db events and the orchestrator log around the stamp
  age the record gives), fix the cause, settle the task's status by hand,
  then close the escalation.

**Knobs.** Both are green-tier, so a reload applies them from the next pass:

| knob | default | meaning |
|---|---|---|
| `merge_phase_strand.enabled` | `true` | kill switch |
| `merge_phase_strand.threshold_secs` | 1800 | seconds a live workflow may hold the stamp |

To hold one task by hand, keep a non-info escalation at L1 or above open on
it. A `blocking` L0 also pins it, but it is routed to a steward, which may
resolve it and so release the hold. `stranded_reconcile_enabled: false` and
`pre_merge_reverify: true` also stand the sweep down (see "When it runs").

**The threshold's basis.** Measured 2026-12-10 from `phase_enter merge` to
the first `merge_queued` or `merge_coalesced` of the same run and task: DF
runs.db since 2026-11-20, n=872, p99 212s, max 349s; reify runs.db since
2026-11-20, n=479, p99 198s, max 364s. No window exceeded 600s. 1800s is
about 5x the worst of the 1351 samples.

**Relation to progress-age.** The progress-age detector (§"A workflow that
makes no progress") sees the same quadrant, but for the merge phase it waits
`progress_age.queue_wait_threshold_secs` (72h), shared with post-enqueue queue
waits, and only escalates. This sweep is the pre-enqueue-specific edge, and the
only one that recovers.

### Bringing up or checking a verify host (roster file, task 11733)

The roster file, the contract and both scripts are described in SETUP.md §12;
this is the order to run them in. `<host>` is the host's name in the roster.

1. **Write its roster entry** in `~/.config/orchestrator/verify-hosts.yaml`
   (or the file `ORCH_VERIFY_HOSTS_FILE` names), shaped like
   `config/verify-hosts.example.yaml`. Add the ssh alias first: the scripts
   reach the host only through it. A project's hosts have one home, so before
   the entry names a project under `projects:`, remove that project's inline
   `verify_runners` block and any `ORCH_VERIFY_RUNNERS` entry. In the other
   order every load of its config fails and names both: its orchestrator's
   start, restart and reload, and the pre-commit hook in each of its
   checkouts. Removing the inline list first costs at most a restart that
   verifies locally.
2. **Provision:** `scripts/deploy/provision_verify_host.sh <host>`. Run it
   with `--dry-run` first to see each step and the parameters it resolved
   without touching the host. A full run ends with the checker and returns
   its exit code.
3. **Check:** `scripts/deploy/check_verify_host.py <host>` on its own, at any
   later time; `--json` for a record.
4. **Reload each orchestrator whose project the entry names**
   (`mcp__escalation__reload_config` on each). The host joins benched in
   class `admission` until a reprobe sweep finds it ready; see "Taking a
   verify host in or out of service by reload" below. An orchestrator started
   without a deployed sha refuses the host as `restart_required`: restart it.
5. **Preflight** with `orchestrator verify-host-preflight --runner <host>`
   once task β has landed: it runs the project's full gate on the host
   through the production dispatch path.
6. **After a `host_config` edit**, run
   `provision_verify_host.sh <host> --sync-config`, which installs only the
   re-rendered per-host YAML files. Never edit them on the host: the next
   sync overwrites the edit, and the checker fails it until then.

**Reading a row.** `observed` says what was found and `needed` what the
contract wants. A `fail` makes the check exit 1. Most are fixed by
re-running the provisioning script, whose steps are idempotent and named
after the rows. Three rows have no step that can fix them, so fix those on
the host by hand: `kernel` (Landlock off in the host's kernel), `disk` (too
little free space) and `no_credentials` (a credential file in the verify
user's home, which no script deletes). A `network` fail means the dispatcher
could not reach the host either: add or repair the ssh alias and pin its host
key. An `observed` of `not observed: <reason>` means the observation itself
failed, not the requirement. A `warn` does not fail the check: `memory` warns
when no project states `verify_cgroup_memory.max_gib`, and `disk` when no
project states `disk_footprint_gib` or a synchronous write is slower than
the contract's provisional threshold. A `waived` row failed its requirement,
but the host's roster entry records a ruled exception for it (SETUP.md §12);
it prints the reason and does not fail the check. A `not observed` row is
never waived. Re-read the reason when its `observed` value changes.

**The disk floor** (task 7038). `min_free_disk_gib` on a roster project
entry, or on an inline `verify_runners` entry, is the free space a host must
keep for that project's verifies. `0`, the default, turns the refusal off:
the verify command line is unchanged and no verify is refused. A host benched
`disk` for a disk-full red is still re-probed with `host-disk`, but against
a floor of 0 that reading measures nothing and readmits it at the next sweep;
so its next disk bench on the same deployed code is sticky (see the `disk`
bullet below). Task 13252 sets the real floors. It is restart-tier. The
host measures its own `worktree_base` volume as the verify user, which gives
the non-root figure. The ext4 reserve makes that smaller than root's `df`.
It is distinct from `disk_footprint_gib`, the provision-time check that sums
every project's footprint. Below the floor a host refuses each verify before
building and is benched in the `disk` class (see "Reading a verify-host
bench" below). While it is benched, its verifies go to the other hosts; when
the workstation takes them is under "Which host a merge verify takes" below.
Example values: reify on leo-laptop at least one `Cargo.lock` generation of
test binaries, about 66 GiB; DF about 10 GiB.

### Which host a merge verify takes (`verify_host_policy`)

`verify_host_policy` decides which host the next merge verify leases:

- **`prefer_local`** (the code default): the workstation when its slot is
  free, else the first eligible remote.
- **`prefer_remote`**: the first eligible remote, else the workstation.
- **`local_last_resort`** (task 15764): the first eligible remote. The
  workstation takes the verify only once no remote has been within reach for
  `verify_host_local_last_resort_after_secs`; until then the verify waits.
  The ruling behind it is item 3 of
  `plans/merge-batches-phase2-decision-2026-12-31.md`.

One remote within reach keeps the workstation back. This table is the rule's
one home; the code is
`orchestrator/src/orchestrator/verify_runner.py::HostAllocator.withholds_local`.

| State of a remote | Keeps the workstation back | Why |
|---|---|---|
| free or busy | always | It can take the verify now, or will when the one it runs ends. |
| benched `ru` or `skew` | for the grace, from its first bench since it last gave a verdict | Most such benches are short blips; one that outlasts the grace is an outage. |
| benched `power` or `disk` | the same | A laptop on battery for hours, or a full disk, stops counting after one grace. |
| benched `admission` | the same | About the time a newly admitted host needs to pass `ensure-gate`. |
| benched `divergence` | the same | Only an operator brings it back, so it stops counting after one grace. |
| PARKED (a cancel failed) | for the grace, from the failed cancel | It usually frees as soon as a probe finds it clean. |
| draining | never | An operator is taking it out of service. |
| benched, with no recorded start | never | A missing record may send work to the workstation, but must never stall the lane. |

A bench that changes class keeps its first start time, except that a
`divergence` bench is dated from the cross-check that made it. A readmission
does not restart the grace by itself, because a probe does not show that the
host can finish a verify: a host benched again before a queued request's verify
gave a verdict on it still counts from its first bench. So a remote that
answers `ssh true` but loses every verify holds the workstation back for about
one grace, not for ever. After a verdict, or an operator clear, the next bench
starts a new grace.

**The grace.** `verify_host_local_last_resort_after_secs` defaults to 600.
Without it, each bench of about a minute would start an hour-long workstation
run. The cost is one wait: when every remote really is down, merges wait up
to the grace once, and then run on the workstation. An orchestrator restart
during the outage costs that wait again, because a restart forgets every
bench. `0` removes the grace but still waits for a busy remote.

**A request that waits.** In `get_merge_queue()` the workstation's slot reads
`free` while the request reads `awaiting_verify` (another verify is in
flight) or `awaiting_host` (none is). That is the policy at work, not a
stuck lane. It is dispatched within 10 s of a remote becoming free or of the
grace running out, and requests that arrive behind it can join its batch.

**When the workstation did take one**, its `merge_verify` row has `runner`
`local` and `runner_reason` `local_last_resort`.

**Trains and idle-lane docs landings** follow the rule when they lease their
host (`orchestrator/src/orchestrator/merge_lane/inline_host.py::lease_inline_host`).
The merger is held while one waits. A docs landing's rows carry no
`runner_reason`. An operator halt, or a restart drain's admission halt, ends
either wait for a remote within one 10 s poll, and the request goes back to the
queue with nothing verified: neither starts a verify under a halt. A halted
docs landing takes the workstation slot before it goes back, so while that slot
is held (by the drift check's local leg, say) it waits for it first. Cancelling a waiting
train drops it, and stopping the lane ends it with the shutdown outcome.

**Work that uses the workstation whatever the policy says:**

- A train or a docs landing whose leased remote gives no verdict re-runs on
  the workstation: waiting for another remote could repeat without end. It is
  rare. Measured 2026-12-31: dark-factory had run no train since 2026-11-01,
  and none of the 7 idle-lane docs landings on dark-factory and reify since
  2026-12-22 ran on the workstation.
- The land-time cross-check of a remote green, a parked gate's inline
  re-verify, the culprit scans and the drift check's local leg: these do not
  choose a host.

Both keys are green tier, read at every decision: a `reload_config` reaches a
request that is already waiting, and rollback is one reload to
`prefer_remote`.

### Reading a verify-host bench (`quarantine_class`, task 6565)

A remote verify host leaves the pool in one of five classes, shown per host
as `quarantine_class` in the `get_merge_queue()` snapshot (with `kind`,
`sticky` and `identity`):

- **`ru`**: unreachable (`kind` `transport`): the ssh client itself failed
  (rc 255), or a push could not connect to the host or lost it mid-push (a
  laptop going to sleep). Re-probed by `ssh <host> true`; a pass re-admits it.
  Its L1 is category `verify_host_unreachable`, sentinel
  `__verify_host_unreachable__<host>`, filed once the host has benched 3
  consecutive times or stayed out for 600 s
  (`verify_host_unreachable_escalate_after_n` / `_secs`), and resolved on
  re-admission.
- **`skew`**: reached, but it could not run this dispatcher's gate, or a
  verify there produced no usable verdict (`kind` is `gate`, `unparseable`,
  `no_verdict` or `wire_shape`); a push the host refused, a push still
  running after the 600 s bound (the host was reached and its receive-pack
  hung), or any non-zero exit of a command it ran, is `gate`. Re-probed by the
  full `ensure-gate`
  (publish the deployed commit, build or reuse the gate checkout, identity
  handshake); a pass re-admits it. A `wire_shape` bench carries both gate
  identities (`code_sha` and wire fingerprint, local and remote) in
  `identity`. Its L1 is category `verify_host_skew`, sentinel
  `__verify_host_skew__<host>` (the deployed commit is in its detail), and is
  resolved on re-admission.
- **`power`** (task 9050): reached, but its battery (BAT* only, never AC
  online) reads Discharging below `verify_host_battery.floor_percent`
  (default 40), checked on every reprobe sweep. It takes no new task or merge
  verify, and work goes to the other hosts (the workstation by "Which host a
  merge verify takes" above); a verify already running there is
  not cancelled. It is readmitted at `readmit_percent` (default 60), or once
  Charging/Full at the floor or above. Every automatic readmission, `ru`,
  `skew` and `disk` included, passes the same check, so a host back on ssh but still low
  stays out as `power` with its current reading in `reason`. It files no L1,
  even when the host then goes dark: a draining laptop that stops answering
  is the expected end of the 9051 guard's poweroff. Its `reason` then reads
  `unreachable since <UTC time> (...); last reading: ...`, so a dead or
  removed laptop shows as gone, not as still draining. An operator clear of
  a host still Discharging below the floor is benched again by the next
  sweep. It shows in `get_merge_queue()`'s hosts block, the merge heartbeat and
  `--report`'s `VERIFY-HOST-BENCHES` line. A host with no battery, or one
  whose battery cannot be read, is unaffected. `0`/`0` turns the gate off;
  both knobs are restart-only. The hard floor is the laptop's own low-battery
  guard (task 9051, below).
- **`disk`** (task 7038): below its disk floor (`kind` `host_disk_pressure`).
  Raised when the host's verify CLI refuses to start below its runner's
  `min_free_disk_gib` floor, when a remote merge verify's red bears a
  disk-full OS error, or when a remote task verify's red is classed
  `disk_full`. It takes no new verify, and work goes to the other hosts,
  as under `power`. Re-probed by `orchestrator host-disk` through the gate; it is readmitted once free
  space is at least the runner's floor, then through the battery check like
  every automatic readmission. A skew bench is never downgraded to it. A disk
  bench is sticky when the host was last readmitted on a floor-0 reading on
  the same deployed sha: that probe measured nothing, so a host that really
  is full would otherwise come back every sweep, fail one more remote verify
  and never alarm. A sticky disk bench is not re-probed and files its L1 at
  once, like a second skew bench. With a floor a repeat bench is not sticky.
  If the reprobe gets no reading and `ssh true` fails too, the bench stays
  `disk` (the host must still read its floor to come back), but its `reason`
  says since when the host is unreachable, and so does its L1. Its L1 is
  category `verify_host_low_disk`, sentinel `__verify_host_low_disk__<host>`,
  filed only after the host has been below its floor for
  `verify_host_low_disk_escalate_after_secs` (default 1800 s, `0` = never),
  or at once when sticky, and resolved on re-admission or at a restart.
- **`divergence`**: held after the land-time cross-check found a local/remote
  verdict divergence (the drift check never benches a host). Its `reason`
  names the cross-check that benched it (merge commit, task, and both arms'
  categories), and `unavailable_since` / `unavailable_secs` say when (task
  7267). It shows in `get_merge_queue()`'s hosts block, the merge heartbeat
  and `--report`'s `VERIFY-HOST-BENCHES` line, as the other classes do. A
  host's first bench wins. `reason` is None for a host held over from an
  earlier merge worker of the same process. Only an operator clears it.

A restart clears every bench. So when a restarted orchestrator's merge worker
starts, it resolves the unreachability, skew and low-disk L1s, and any L2
promoted from them, that its predecessor left open for every host in its `verify_runners`
config (task 7275). The resolution names the restart, and no
`verify_host_recovered` event is emitted, since nothing observed the host
recover. If the host is still unreachable, skewed or below its disk floor,
this process benches it again and files a fresh L1 on that class's own
timing: the ladder for unreachability and skew, the low-disk knob for a disk
bench. A host no longer in this
project's runner list is not covered, whether the host was dropped from the
roster or only this project's entry under it was removed.

A skew bench is **sticky** once a host benches a second time on the same
deployed commit after a passing probe: it is then never re-probed or
re-admitted automatically, and files its L1 at once. It returns at the next
orchestrator restart, or via the operator clear. A transport failure never
makes a bench sticky and never downgrades a skew bench.

The operator clear is the escalation MCP tool
`clear_verify_host_quarantine(host)`. It frees the host without probing its health
(use it once the cause is fixed), resolves the open unreachability, skew and
low-disk L1s, and returns `{host, cleared, quarantine_class, was_sticky, bench_reason,
benched_since}`, plus `reason` only when nothing was cleared. `bench_reason`
and `benched_since` describe the bench the clear found, even when it did not
clear it (None when the host was not benched), and a clear drops a divergence bench's stored reason. A PARKED
slot is still freed only after a clean probe shows no stale verify running
there, and an `admission` bench only once `ensure-gate` passes on the host and
no verify whose cancel failed before the host was retired still runs there. Like a restart, a clear resets the host's per-commit sticky count, so
its next skew bench is a first one again.

**When a drift check runs** (task 11001). Every
`verify_drift_check_every_n_lands`-th counted landing makes one drift check
owed (`drift_check_owed`); a check already owed is never owed twice. The next
landing that rests on a remote host's passing merge verify, whose commit is
already on main, settles it: the check samples that verify's commit
(`drift_check_sampled`, naming the commit, the vouching request, the remote,
and the legs still to run). A chain head is not sampled, because its tip is
not on main yet; the tip link's landing is. When the gate breadth is full, the
remote verdict is accepted as that host's leg; otherwise that leg runs too.
Each leg that runs takes its host's next free slot, ahead of queued merges. It
honours the operator halt and the restart drain, and while it holds the slot
it shows in `merge_heartbeat` `occupancy.leases` with activity `drift_check`.
A remote leg whose host is quarantined, retiring (task 11735) or no longer a
verify host moves to an eligible remote (logged at INFO) and stays there across
a restart (task 7316).
A leg held by a halt, by a remote it cannot claim when no other remote is
eligible, by a remote that retired while the leg waited for it, by a warm lane
that cannot be seeded, or by a busy persistent merge-verify lane runs nothing,
logs why at INFO, and stays owed until a later landing re-arms it.
The owed check, its sample and each recorded leg persist in
`data/orchestrator/drift_check_state.json`, so a restart resumes a killed leg
on the same commit. The env probes run once, at the tick that makes a check
owed, and hold no slot. `drift_check_deferred` is no longer emitted.

Two WARNINGs on the `orchestrator.merge_lane` logger report a starved check
(task 7316); neither is an event or an escalation. `Drift check starved` comes
each time an owed check has stayed owed for another
`verify_drift_check_every_n_lands` counted landings, so with every_n 20 the
first comes 20 counted landings after the check fell owed, and the count
survives a restart. It says either that the check is unsampled (no landing has
rested on a remote host's verdict on main since it fell owed: every remote
quarantined, or the lane verifying locally), or which commit and legs it waits
on, the remote leg's host, and whether a leg is verifying now (naming the
hosts whose slot it holds) or no leg holds a slot. Either way it ends with
every host's slot state and quarantine. A leg
whose slot claim outlasts one merge verify's per-command budget logs one
WARNING naming the commit, the leg, its host and that host's slot state. The
budget is the longest command timeout a merge verify can be granted, the same
figure the restart drain uses for in-flight deadlines
(`orchestrator/src/orchestrator/verify.py::merge_verify_command_budget_secs`),
so a wait that long means the slot's holder is past its own timeout or the
host is parked or quarantined.

**The local leg promotes the warm base** (task 13703). On a project with a
warm-lane pool and `git.persistent_merge_worktree`, the drift check's local
leg verifies in the persistent `_merge-verify` lane: it is reset to the
sampled commit and held under the merge-verify lease. Every other local run in
that check (the same-commit re-run, the descendant-tip run) uses the same
lane. A local run that passes first records its result. Then, still holding
the local slot and the lease, it offers the commit it built to the warm base
under the unchanged promote-by-need rule. Under `verify_host_policy`
`prefer_remote` or `local_last_resort` this is the warm base's promote
source, because no landing verifies in `_merge-verify`; a landing verified there still promotes as
before. A replayed, failing or held leg offers nothing. A busy lane
(`MergeVerifyLeaseContended` or `MergeVerifyLeaseHeld` from the reset or the
lease) holds the leg at INFO, and it stays owed. A `_merge-verify` with no
`target/` is built there cold by the leg, and its pass promotes it.

Its accepted costs, measured on reify on 2026-12-13 by the task-13703 `/team`
session:

- Warm-lane GC reclaim (`_run_warm_lane_gc_reclaim`) defers for each whole
  leg, 46 to 149 min per passing leg. That is the wait task 4189 removed for
  ephemeral lanes, and a local merge verify on this lane has always imposed
  it. Reclaim is the only relief `_warm_lane_disk_admission_blocked` has, so
  under hard disk pressure during a leg, warm-lane admission blocks until the
  leg releases `_merge-verify` (reclaim returns 127). Under `prefer_remote`
  that exposure is new, about once per drift check, where before only a rare
  local verify raised it.
- The local host slot is held about 8 to 10 min longer per promote, for the
  copy and prune (task 6696 ruling 2).
- Promote cadence now follows the drift cadence and drift passes. A replay of
  2026-12-04 to 2026-12-13 gives 6 promotes and a maximum lag of 82 landings;
  two failed checks in a row are what let the lag reach 82.
- The promote runs in the drift legs' own task, never on the landing path.
- The warm base can step back to older build inputs. A drift leg offers its
  sample, which can be older than the base's stamp when a landing verified in
  `_merge-verify` promoted the base while the leg waited for its slot. The
  promote-by-need rule compares stamp and built commit by difference, not by
  order, and `refresh-warm-base.sh` checks only that the commit is on main. So
  if `Cargo.lock`, the toolchain file or cargo config changed between the two,
  the base holds the sample's older build until the next promote. It needs a
  local landing in that window and a build-input change, so it is rare under
  `prefer_remote`.

**Drift-check outcomes** (task 11000). The drift check runs one landed
commit's full gate on the dispatching host and on a remote. It benches no host
and never halts the queue. Each check writes one event to `runs.db`:
`verdict_parity_ok` (the hosts agree), `drift_check_flaked` (the failing leg
passed its same-commit re-run on its own host), `drift_check_fixed_since`
(it failed again but passed at main's descendant tip), `drift_check_diverged`
(it failed both, so one deduplicated L1 `verify_drift_divergence` is filed,
task `__drift__`), or `drift_check_no_result` (a leg or re-run ended without a
verdict, or could not get its host; `reason` says which, and the check stays
owed and samples afresh). Every `drift_check_*` event carries each run's leg, host,
sha, verdict, category and completion. A diverged escalation's detail holds two
failing runs of the same leg and names the host that failed; its suggested
action re-proves the remote only when the remote is the host that failed.

**When an L1 names the shim** ("the orchestrator shim on the verify host does
not honour ORCH_GATE_BIN"): the host's `/usr/local/bin/orchestrator` wrapper
runs the shared tree instead of the gate. Run
`scripts/deploy/install_laptop_gate_shim.sh` (add `--check` to only verify),
then clear the bench. Other skew reasons name the failing step (uv, disk, the
gate root, the remote config): fix it on the host and let the reprobe re-admit
it.

**Low-battery guard on leo-laptop** (task 9051):
`scripts/deploy/install_laptop_battery_guard.sh` installs a root
`laptop-battery-guard.timer` (add `--check` to only print the current reading),
then runs the service once and requires `Result=success`, so a broken drop-in
fails the install rather than the guard. Every 30 s it reads BAT* and ignores AC online, which stays 1 on a weak USB-C
supply. At Discharging <= 10 % it stops `df-verify-*.scope` and powers off; at
11–15 % it warns in the journal and on the desktop. Tune with `systemctl edit`
drop-ins (`BATTERY_GUARD_FLOOR_PERCENT`, `BATTERY_GUARD_WARN_MARGIN_PERCENT`,
or the timer's `OnUnitActiveSec`), which the installer never overwrites. After
an unexpected poweroff, `journalctl -b -1 -u laptop-battery-guard.service`
shows the reading that triggered it.

`scripts/orchestrator-watchdog.py --report` shows a `CODE-SHA` column per
unit: the commit each unit's verify wire path was imported from, read from
its fleet heartbeat. Units at different commits build different gate
directories; they never share or overwrite one.

### Taking a verify host in or out of service by reload (task 11735)

A verify host joins or leaves a running orchestrator with no commit and no
restart (`plans/verify-host-roster-and-rented-trial-prd.md` §6.3). Edit the
roster file (or an inline `verify_runners` entry), then call
`mcp__escalation__reload_config` on **every** orchestrator whose project uses
the host: each process has its own pool, and nothing reloads the others for
you.

- **Out of service, or benched on purpose:** set `enabled: false` on the host
  (or remove it) and reload. A host no merge verify holds leaves at once. A
  host whose slot a merge or drift verify holds is **draining**: it takes no
  new merge, drift or task verify, the running verify finishes to its verdict,
  and the host leaves when that lease is released. A task verify already
  running there finishes too; the host's task gate grants no new turn.
- **Into service:** set `enabled: true` (or add the host) and reload. The host
  joins benched in class `admission` and takes no verify until a reprobe sweep
  (at most `verify_host_reprobe_interval_s`, default 120 s, later) finds
  `ensure-gate` passing and, when a cancel failed on the host before it was
  retired, that cancelled verify no longer running there. A bench for another
  reason in the meantime skips neither check.
  `clear_verify_host_quarantine(host)` runs the same two checks at once. While
  it is not admitted, the row's bench reason names the last refusal, and it
  alarms on the unreachable ladder (`verify_host_unreachable`). Enabling a draining
  host again (`undrain`) keeps its running lease, but only when it was
  disabled with `enabled: false`: a host removed from the roster while it
  drains is refused until it has left, even when it is put back disabled.
- **Live fields** are `enabled` and `task_slots`. A host's `task_slots` is how
  many task-verify turns it takes: unset means `verify_admission_task_slots`,
  `0` means merge verifies only. A changed value applies at the next grant,
  and queued task legs are re-offered in the same reload.
- **Identity fields** are every other runner field (`ssh_host`, `git_remote`,
  `config_path`, `df_checkout_path`, `gate_checkouts_path`,
  `project_checkout_path`, `watchdog_heartbeat_timeout_secs`,
  `min_free_disk_gib`). The host's runner is built from them, so a change is
  refused for that host as `restart_required` and its running entry is kept.
  To change one without a restart, add the host under a new name and disable
  the old one.

**Reading the reload's `verify_hosts` rows.** There is one row per host the
reload moved, `{name, action, disposition, reason, speculation_headroom}`;
`action` is `admit`, `undrain`, `retire`, `retune` or `refused`.

- `applied`: the change took effect.
- `restart_required`: the action is `refused`, and `reason` says why: this
  orchestrator has no deployed sha (no gate to push to the host), an identity
  field changed, or the host is still draining, under its old identity or
  after its removal (reload again once it has left). The running entry is kept.
- `refused`: the whole reload rolled back (`reloaded: false`), so no host
  change was applied; `reason` carries the reload's error.

A roster or yaml that fails to load fails the whole reload closed:
`reloaded: false`, `error` names the file, `verify_hosts` is `[]`, and the
running hosts are untouched. A roster that fails to parse is never read as
"no hosts". `speculation_headroom` is the remote hosts declared at start,
enabled or not, less the hosts enabled after the reload. The merge lane's
speculation depth is sized once at start from the declared count, so below 0
an admitted host may idle until the next restart; declare a future host with
`enabled: false` to keep its room.

**Reading `get_merge_queue()` host rows.** Each row carries `membership`
(`active` or `draining`), `draining_since` (when the host was retired, else
null) and `task_slots` (its declared task-verify turns). An admitted host shows
`quarantined: true` with `quarantine_class: 'admission'` until it is
readmitted. A draining host's row goes when it leaves.

**Events** (runs.db; every payload carries `host`): `verify_host_admitted`
(`action` `admit` or `undrain`), `verify_host_retiring` (a busy host began
draining), `verify_host_retired` (`drained_secs`, `parked_at_retire`, and
`resolved_alarms`: its open unreachable, skew, low-disk and gate-reaper alarms are resolved
on evidence `host_retired`), `verify_host_retuned` (`changed_fields`) and
`verify_host_bench_ignored` (a bench requested for a draining host, or for one
the lane no longer manages, recorded nothing). Every reload also writes a
`config_reload` row holding the whole report.

**At a restart** membership is rebuilt from the roster: every enabled host
starts free and unbenched, draining is forgotten and the admission bench is
dropped. Bench alarms an earlier process left open are resolved as for any
restart (see "Reading a verify-host bench" above).

### The remote gate reaper and its `gate_reaper_stale` L1 (task 8520)

The merge lane's reprobe sweep launches
`orchestrator/src/orchestrator/remote_gate/reap-gates.sh` over ssh on each
in-pool remote, at most hourly
(`orchestrator/src/orchestrator/merge_lane/host_quarantine.py::HostQuarantine._reap_idle_gates`);
a benched host is skipped. No systemd timer or cron runs it on the host, and
none should be installed: the dispatcher sends the script text inline, and the
host keeps no copy of it. The same launch also starts
`orchestrator reap-verify-worktrees` detached through the gate binary, with the
runner's config ("Verify-host disk hygiene" below, task 9949); the stamp and the
L1 watch described here cover only `reap-gates.sh`.

The rule: a sha dir idle more than 7 days by mtime, measured to the minute, is
reaped; every ensure refreshes that mtime. A reaped sha's `.build-<sha>.lock`
is unlinked with it, under that lock, by the protocol whose one home is the
`reap-gates.sh` header. `.trash-*` older than a day is removed too. A run that
completes touches `<gate_checkouts_path>/.last-reap` as its last step. To check
it on leo-laptop:

```bash
ssh leo-laptop stat -c %y /home/leo/src/dark-factory-gate/.last-reap
```

Each launch first reads that stamp in the same ssh round trip
(`orchestrator/src/orchestrator/remote_gate/reap-stamp.sh`), so each reading
judges the run the previous launch started
(`orchestrator/src/orchestrator/merge_lane/gate_reaper_watch.py::GateReaperWatch`).
After two consecutive launches whose previous run never completed, it files one
L1: category `gate_reaper_stale`, sentinel `__gate_reaper_stale__<host>`. The
L1 resolves itself at the next completed run. A reply the host gave but that
does not parse counts as a launch with no completed run, so a probe that keeps
failing raises the same L1; its detail carries the parse error and ssh's
stderr, since ssh exits with the launch's status rather than the probe's. A
launch that failed to reach the host neither counts nor resets the streak (an
unreachable host has its own `verify_host_unreachable` alarm), and the first
reading after an orchestrator restart is not judged. A failure of the
escalation queue itself is logged and retried at the next launch; it never
stops another host's reaper launch.

To see why a run fails, run the script in the foreground, from a dark-factory
checkout, with the `bash -s <` recipe the L1's detail gives:

```bash
ssh leo-laptop env GATE_ROOT=/home/leo/src/dark-factory-gate bash -s < orchestrator/src/orchestrator/remote_gate/reap-gates.sh
```

Never delete sha dirs or lock files by hand.

### Remote task verifies (`verify_task_*`, task 6670)

An implement-phase task verify can run on a `verify_runners` host instead of
locally. The orchestrator keeps one quarantine set and one queue per remote
host for its whole process life. A host either lane benches is benched for
both, as the same `ru`/`skew`/`divergence` bench above. A readmission on the
merge lane (reprobe or operator clear) re-offers the host to its waiting
task verifies at once, in `verify_admission_order`. While a task holds a host, that host's
`get_merge_queue()` row carries `task_held_by: 'task:<id>'`. A task hold
takes no merge slot. Four keys, all green tier, read per dispatch and at each
remote grant (contract: `plans/remote-task-leg-verify-prd.md` §5.7):

- `verify_task_host_policy` (default `local`): `local` runs every task
  verify locally, byte-identical to before, and writes no dispatch record.
  `data/verify-logs` is unchanged. `remote_modules` makes a verify eligible
  when its executed module set intersects `verify_task_remote_modules`.
  `remote_all` makes every verify eligible.
- `verify_task_remote_modules` (default `[]`): the module prefixes eligible
  under `remote_modules`. An empty list there is rejected at load and at
  reload, naming both keys.
- `verify_task_remote_red_confirms_locally` (default `false`): a remote red
  re-runs the ordinary local verify, and the local verdict is returned.
- `verify_task_remote_cross_check_every_n` (default `0`, off): every n-th
  verify that returns a remote verdict, green or red, is re-run locally, with
  the local verdict authoritative. The count is per orchestrator process and
  covers exactly the verifies whose dispatch record has `reason` `remote`,
  `cross_check` or `red_confirm`. A verify that ran local for any other
  reason does not advance it.

Off `local`, each verify the dispatcher considers leaves
`data/verify-logs/<task>/attempt-N.dispatch-<stamp>.json`. Its `decision`
(`remote`/`local`), `runner` and `reason` say where the verdict came from,
and a remote run's streams sit beside it as `attempt-N.remote-<host>.*`.
Every parsed remote verdict, task or merge, also leaves
`attempt-N.remote-<host>[.<module>][.<segment>].timings-<stamp>.json`: its test
legs' per-test rows at or above
`shared/src/shared/testing_ceiling_anchors.py::evidence_floor_secs`, plus every
timed-out or crashed row, which `scripts/timeout_headroom_selfcheck.py` judges
beside the local junits and reports per runner.
The workflow's `workflow_verify` row records the same `runner`. **Rollback**
is one edit, `verify_task_host_policy: local`, then
`mcp__escalation__reload_config`. The next dispatch runs locally, and a leg
already running finishes where it is.

### Task-verify lanes on a verify host (task 10738)

Design: `plans/task-verify-lanes-prd.md`. With `git.task_verify_lanes` above 0
in a host's per-project YAML, a remote task verify runs in a persistent lane
under `git.task_verify_lane_root` and keeps its build directories from one run
to the next. With it at 0 (the default) the verify runs in a throwaway
`_merge-*` tree. Lanes are a host-side setting: nothing changes on the
workstation's orchestrator.

**Enabling.** Run `scripts/deploy/install_laptop_task_verify_lanes.sh` on the
workstation. It reads the host's ssh alias, its per-project YAML path, the
project checkout and the worktree base from the roster entry. On the host it
then refuses unless three things hold: the lane root lies outside the worktree
base, its nearest existing directory is on the filesystem mounted at
`LANE_MOUNT`, and any marker already there names this checkout. An unmounted
disk leaves the mount point an empty directory on `/`, and the mount check
catches that. It creates the lane root and its `.task-verify-lane-root`
marker. It then writes `task_verify_lanes`, `task_verify_lane_root` and
`task_verify_lane_min_free_gib` into the roster entry's `host_config.git`,
backing the roster up to `<roster>.bak-<label>` first. Last, it runs
`provision_verify_host.sh <host> --sync-config` to install the render.

The keys go in the roster, not the host file, because the host file is a
render of that entry. An edit on the host fails `check_verify_host.py` until
the next sync overwrites it. Once overwritten, lanes are off with no alarm:
a result with every lane field at its default counts as healthy.

The env inputs and their defaults (the laptop's reify values) are in the
script's header: `ROSTER_HOST`, `ROSTER_PROJECT`, `LANE_ROOT`, `LANE_MOUNT`,
`LANE_COUNT`, `LANE_MIN_FREE_GIB` and `BACKUP_LABEL`.

```bash
scripts/deploy/install_laptop_task_verify_lanes.sh --check   # read-only; exit 0 when all is in place
scripts/deploy/install_laptop_task_verify_lanes.sh           # apply; idempotent
```

The roster is rewritten from its parsed data, so comments are dropped. The
script says so when the roster had any, and the backup keeps them. Nothing is
restarted: `verify-task` reads the host YAML on every run, so the next remote
task verify uses the lanes. **Rollback:** set `task_verify_lanes: 0` in the
roster entry's `host_config.git`, then run
`scripts/deploy/provision_verify_host.sh <host> --sync-config`. The lane
directories stay where they are.

**Running `verify-lanes` on a host.** Run the command through the gate binary
for the project's running commit. This is the dispatcher's own remote shape
(`orchestrator/src/orchestrator/verify_runner.py::RemoteRunner._gate_command`):

```bash
ssh leo-laptop env ORCH_GATE_BIN=/home/leo/src/dark-factory-gate/<code-sha>/.venv/bin/orchestrator \
    orchestrator verify-lanes status --config /home/leo/.config/orchestrator/reify-laptop.yaml
ssh leo-laptop env ORCH_GATE_BIN=/home/leo/src/dark-factory-gate/<code-sha>/.venv/bin/orchestrator \
    orchestrator verify-lanes reset --config /home/leo/.config/orchestrator/reify-laptop.yaml
```

`<code-sha>` is the full 40-digit sha of the commit reify's orchestrator
runs, which names its gate directory. The CODE-SHA column of
`scripts/orchestrator-watchdog.py --report` shows only its first 12 digits,
sometimes followed by a `?` or `*` flag, so pasting CODE-SHA in as it stands
gives a path that does not exist. Drop any flag and list the full name:
`ssh leo-laptop ls -d '/home/leo/src/dark-factory-gate/<CODE-SHA>*'`. The
gate directory exists only once that orchestrator has run a remote verify on
that commit, so `No such file or directory` means none has yet. A plain
`orchestrator` with no `ORCH_GATE_BIN` runs the shared `df_checkout_path`
tree instead. That tree is not the code that runs verifies and may lack the
command. `status` is read-only and prints one JSON object: the lane root,
whether the marker is valid, and per lane whether it exists, is locked, is
in use by a live process and has kept directories. `reset` drops each free
lane's kept build directories and stops no process. It exits 0 when every
lane was reset, 3 when a busy lane was skipped (re-run it when that lane is
idle), and 1, touching nothing, when the lane root is unusable.

**Reading lane facts.** Each dispatch record,
`data/verify-logs/<task>/attempt-N.dispatch-<stamp>.json`, carries
`host_lane`, `host_lane_kept`, `host_lane_note`, `remote_runner` and
`recorded_at` (UTC). `remote_runner` names the host whose remote verdict the
attempt obtained. `runner` names the host whose verdict was returned, which
is the workstation on a cross-check or a red-confirm. `remote_runner` is null
when there was no remote verdict. The lane fields show one of three states:

- **Off:** `host_lane` empty, `host_lane_kept` false and `host_lane_note`
  empty. Lanes are switched off, or the host's gate predates lanes.
- **In a lane:** `host_lane` names the lane, for example `_task-verify-0`.
  `host_lane_kept` is true when the run reused the lane's kept build
  directories. It is false on the lane's first run, and when the note says
  they were recreated or dropped.
- **Configured but throwaway:** `host_lane` empty with a note. The run fell
  back to a `_merge-*` tree.

The note values are those of
`orchestrator/src/orchestrator/task_verify_lane.py::LaneNote`.

**The in-service check.** Run it against the project's verify-log archive,
with `--host` set to the runner name (the roster host, as in `runner`) and
`--since` set to the time lanes were enabled:

```bash
scripts/deploy/check_task_verify_lanes_in_service.py --verify-logs /home/leo/src/reify/data/verify-logs \
    --host laptop --since <ISO time> --min-runs 5
```

The exit table is in its `--help` and in PRD C10. In short: 1 diverged or
fell back, 0 in service, 2 not lane-configured, 75 not yet, 64 usage. Its
JSON line also carries the window's counts and the latest record. It gives
the median `remote_wall_secs` of the lane runs and of the host's records
before `--since`, the throwaway-tree baseline. Compare those by eye: no
threshold on them changes the exit.

**The degraded-lane alarm.** A remote result is degraded when it is
lane-configured and `host_lane_kept` is false. The dispatcher counts
consecutive degraded results per host. At 2 it files an L1 `infra_issue`
escalation with the sentinel `__task_verify_lane_degraded__<host>`. Every 2
further degraded results it files again if none is pending. At 10 it files
an L2 and resolves the L1. A healthy result resolves either: lane kept, or
lanes off. The ladder lives in
`orchestrator/src/orchestrator/task_verify_lane_alarm.py`. The streak is held
in memory, so a restart starts it again. When the alarm fires, check:

- `verify-lanes status`: a valid marker, and no lane stuck locked or in use;
- the marker file, which must name the host's resolved checkout;
- the mount: `findmnt -T <lane root>` on the host;
- free space under the lane root against `task_verify_lane_min_free_gib`.
  A `kept_dropped_low_disk` note means the floor was hit.

**When to reset lanes.** A reset makes the next run in each lane start from
fresh build directories. That costs one degraded result, which the alarm's
threshold of 2 absorbs. Reset after:

- a cross-check or red-confirm that disagrees on a lane run (the in-service
  check exits 1 with `diverged`);
- a power loss on the host, which can leave half-written build outputs;
- a clock step on the host, which breaks the timestamps that freshness
  checks read.

The in-service check exits 1 with `diverged` when any lane run in its window
disagreed, so after a reset that follows a divergence, re-run it with
`--since` set to the time of the reset.

### Verify-host disk hygiene (leo-laptop, task 7269)

A remote verify host keeps DF-owned leftovers whenever a verify dies before its
cleanup. What bounds each class:

| Class | Generated by | Bounded by |
|---|---|---|
| `_merge-<8hex>` worktrees on a remote host | a `verify-merge`/`verify-task` killed before its `finally` | hourly, by `orchestrator reap-verify-worktrees` (`orchestrator/src/orchestrator/cli.py::reap_verify_worktrees`, task 9949). `orchestrator/src/orchestrator/verify_runner.py::RemoteRunner.launch_remote_reapers` starts it on each admitted remote with that runner's config, and it runs this tool's `merge-worktree` class with `--apply` against that config's `project_root` and `git.worktree_dir`, under the tool's liveness rules and 24h floor. A git-locked dir is kept by design. `orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.reap_orphaned_merge_worktrees` runs only where a merge worker runs |
| `.merge_verify_pgids` records on a remote host | the same killed verifies | task 4196 (pending); this tool and the hourly sweep only count them |
| `df-verify-*.scope` on a remote host | a verify controller that died while its scope ran | nothing automatic: this tool, or a reboot. 2829's `orchestrator/src/orchestrator/verify.py::reap_leftover_verify_scopes` sweeps only the orchestrator's own host (follow-up ticket `tkt_0RX7YZB882KPFAWE04DKAKQ81X`) |
| gate checkouts under `dark-factory-gate/` | one per gate sha | 6565's `orchestrator/src/orchestrator/verify_runner.py::RemoteRunner.launch_remote_reapers`, 7 days idle. A reaped sha's `.build-<sha>.lock` is unlinked with it, under that lock, and a failed ensure unlinks its own (task 8519). Only an ensure killed before its clone creates the sha dir leaves an orphan lock; the protocol is in the header of `orchestrator/src/orchestrator/remote_gate/reap-gates.sh`. |
| reify `_merge-verify/target` | reify merge verifies | the 7042 trim timer (reify-owned) |
| `_mainsweep-*` / `_mainprobe-*` | main-tip sweeps (retired, code removed by task 12492: only leaked trees remain, and the band stays protected) and probes | 5584 / 6794, on the workstation warm-lanes pool, not the laptop |
| numeric task worktrees from 2026-03..04 | one-time residue; no orchestrator runs on the laptop | this tool; no live generator. The tool refuses any repo holding a task store, so it cannot reach a live orchestrator's task worktrees; `--class verify-scope` alone still runs on an orchestrator host |

The tool never touches a checkout's untracked paths (SETUP.md §12), which
include `fused-memory/data`, mounted by the laptop's running `docker-qdrant-1`
and `docker-falkordb-1`. It never touches `_merge-verify` or any other `_`/`.`
band except `_merge-<8hex>`, nor sccache. It leaves `.merge_verify_pgids`
records alone and only counts them (`total=`, `dead=`), because they are task
4196's to collect and their leftover count is its self-kill signal.

    scripts/verify_host_hygiene.py --host leo-laptop --repo /home/leo/src/dark-factory --repo /home/leo/src/reify [--apply]

It is report-only unless `--apply` is given. `--class merge-worktree`,
`task-worktree` or `verify-scope` (repeatable) narrows it,
`--min-age-hours` moves the age floor (default 24), and `--worktree-dir` names
the worktree dir under each `--repo` (default `.worktrees`, a project's
`git.worktree_dir`). Each verdict is one
tab-separated line, `kind action reason bytes target`. `action` is `reclaim` or
`keep` in a report, and `reclaimed`, `failed` or `keep` under `--apply`.
`bytes` is counted only for reclaims. Each repo then gets a `pgid-records` line
and a `free` line (`now=`, or `before=`/`after=`), and each controller-less
scope gets one `scope-member pid comm` line per process it held. Exit codes: 0 ok, 1 some
reclaim failed, 2 usage (a `--repo` that is not a checkout top level, or,
whenever a worktree class is requested, one holding
`.taskmaster/tasks/tasks.db`, in report mode too), otherwise ssh's own code.
Under `--apply`, a store that appears mid-run turns the pending removals into
`failed` (exit 1).

A worktree is kept by the first of these that holds: git `locked`; a live
`.merge_verify_pgids` record naming it; a process cwd inside it; a touch within
the age floor; a held `<dir>.lock`; and, for task worktrees only, being
unregistered or dirty. A signal that cannot be read keeps the dir as
`unreadable`, with one stderr line naming the path and the error. `--apply`
takes `<dir>.lock` only for a dir that reads stale, then re-checks and removes
it under that lock, so a kept dir never gains a `.lock` file, and a dir any
earlier signal keeps never has its lock touched. Dirty means `git status --porcelain` output, so ignored files such as
`.task/` do not count, and a non-force `git worktree remove` deletes them. That
is why both worktree classes refuse a repo holding `.taskmaster/tasks/tasks.db`,
an orchestrator's project root: there a clean, idle task worktree can still
belong to a blocked, queued or in-review task, and a `_merge-*` dir belongs to
that host's merge worker and its
`orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.reap_orphaned_merge_worktrees`. A scope
is reclaimed only when it is `failed`, or `active` with no member whose
out-of-scope parent is anything but PID 1 or a systemd instance. An unreadable
cgroup or parent keeps the scope, and so does any other state
(`unit-transitioning`, `unit-inactive`, `unit-state-unknown`). A controller-less
scope still holding an `sccache` process is kept as `shared-daemon`: reify's
`verify_env` sets `RUSTC_WRAPPER=sccache`, so a verify can leave the server it
started in its scope, other live verifies use that server, and it exits on its
own idle timeout. A failed unit is `reset-failed`; an orphaned one is
SIGKILLed, stopped, and confirmed `inactive` or `failed` by `is-active`. Human
gate task 11145 runs the first `--apply` on leo-laptop.

---

## 5a. Reify's canonical build path and shared build cache

Reify builds at one canonical path, `/opt/reify-canon/ws` (CANON), so that one
compiler cache, a WebDAV store on the workstation, serves both hosts. The design
and its rationale are in `plans/canonical-build-path-shared-cache-prd.md`; C13
there specifies the tools below. This section is the runbook.

### Provisioning `/opt/reify-canon/ws`

Once per host, as root. It stays root-owned and empty; nothing ever populates it.

```bash
sudo install -d -o root -g root -m 0755 /opt/reify-canon /opt/reify-canon/ws
```

### The store (workstation)

```bash
scripts/deploy/install_build_cache_store.sh          # idempotent apply
scripts/deploy/install_build_cache_store.sh --check  # read-only; exit 0 = healthy
```

It installs, as user units in `~/.config/systemd/user`:

- `~/.cache/build-cache-store`, with its 4,368 directories down to the 4,096
  `<k0>/<k1>/<k2>` leaves pre-created;
- `build-cache-store.service`: `rclone serve webdav` on port **4227**, bound to
  127.0.0.1 and the tailscale address only, `Restart=always`;
- `~/.config/build-cache-store/credentials` (mode 0600, `RCLONE_USER=` and
  `RCLONE_PASS=`), the unit's `EnvironmentFile`, so the password is in neither
  argv nor the unit;
- `build-cache-store-prune.service` and its daily `.timer`, running a copy of
  the pruner in `~/.local/lib/build-cache-store/`.

Preflight writes nothing and refuses when lingering is off, when
`tailscale ip -4` gives no address or `0.0.0.0`, or when rclone is not on
`PATH`. A re-run writes only what differs. It restarts the store only when its
unit changed, when the credentials differ from those it was last started with
(their digest is kept in `~/.local/state/build-cache-store/`), or when it is
not running, so a re-run that changes nothing never cuts in-flight builds. To rotate the
password, edit `RCLONE_PASS=` in the credentials file and re-run the
installer. Re-copy the credentials file to every other host (the `scp` and
`chmod 600` of the laptop steps below), then re-run `--host-config` and
`--check --host-config` on each host. `--check` also reports a
hand-edited unit as drift. Overrides: `BUILD_CACHE_STORE_PORT`,
`BUILD_CACHE_STORE_CAP_BYTES`, `BUILD_CACHE_STORE_DIR`,
`BUILD_CACHE_STORE_CREDENTIALS`.

Boot order rests on `Restart=always`, not on unit ordering. A user manager
cannot see `tailscaled.service` or `network-online.target`, so the unit has no
`After=`. Until tailscaled assigns its address, rclone fails to bind it, and
that failure takes the loopback address down too. The unit retries every 2 s,
and `StartLimitIntervalSec=0` keeps a slow tailscale start from tripping the
start limit. Why one process serves both addresses: PRD open question 10.

### The host configuration file

`~/.config/reify-canon/host.toml`, mode 0600, is read by reify's primitive
(`REIFY_CANON_HOST_CONFIG` overrides the path). Its seven keys are C13's:
`enabled`, `store_url`, `store_user`, `store_password`, `fallback_dir`,
`fallback_cap` and `policy`. The keys, their defaults and their value rules
have one home, `scripts/deploy/reify_canon_host_config.py`. The installer's
`--host-config` mode calls it to write the file, and installs no store:

```bash
REIFY_CANON_ENABLED=true REIFY_CANON_POLICY=shared \
  scripts/deploy/install_build_cache_store.sh --host-config
scripts/deploy/install_build_cache_store.sh --check --host-config
```

| Variable | Key |
|---|---|
| `REIFY_CANON_ENABLED` | `enabled` |
| `REIFY_CANON_POLICY` | `policy` |
| `BUILD_CACHE_STORE_URL` | `store_url` |
| `REIFY_CANON_FALLBACK_DIR` | `fallback_dir` |
| `REIFY_CANON_FALLBACK_CAP` | `fallback_cap` |
| `BUILD_CACHE_STORE_CREDENTIALS` | the file `store_user` and `store_password` are always read from |

An unset variable keeps the existing file's value, so a re-run changes only
what you pass, and each change is logged old -> new. Defaults apply only where
there is no file yet. Among them, `enabled = false` and a loopback `store_url`,
which is why the laptop passes `BUILD_CACHE_STORE_URL`. `--check --host-config`
checks the file's mode, keys and values under the same rules. It then proves
the store accepts this host's credentials over `store_url`: 404 for a missing
key with them, 401 without.

On the laptop, copy the workstation's credentials file, then point at the
workstation's tailscale address:

```bash
install -d -m 0700 ~/.config/build-cache-store
scp <workstation>:.config/build-cache-store/credentials ~/.config/build-cache-store/credentials
chmod 600 ~/.config/build-cache-store/credentials
REIFY_CANON_ENABLED=true BUILD_CACHE_STORE_URL=http://<workstation tailscale address>:4227 \
  scripts/deploy/install_build_cache_store.sh --host-config
```

### Enabling, disabling and rolling back a host

To enable:

1. Provision `/opt/reify-canon/ws`.
2. Write host.toml with `REIFY_CANON_ENABLED=true` and pass
   `--check --host-config`.
3. Set `build_canon.root: /opt/reify-canon/ws` and
   `build_canon.shim_dir: ~/.local/share/reify-canon/bin` (absolute) in the
   host's own reify orchestrator yaml, never in `verify_env`. Apply with
   `mcp__escalation__reload_config`; the section is hot-reloadable.
4. Reset the host's task-verify lanes so their build directories are
   recreated at CANON, with `verify-lanes reset` as in
   [Task-verify lanes on a verify host](#task-verify-lanes-on-a-verify-host-task-10738)
   (exit 3 means a busy lane was skipped, so re-run it). Then drop the merge
   lane's build directory, as in
   [Rebuilding the warm base](#rebuilding-the-warm-base).
5. Once verifies have run, compare the drift probe on both hosts and run the
   in-service check. Only when it exits 0, set `build_canon.expect_canon: true`.

To disable or roll back, follow PRD decision 22's order:

1. Write host.toml with `enabled = false` (`--host-config` with
   `REIFY_CANON_ENABLED=false`). New build directories are then real-path.
2. Rebuild the warm base ([below](#rebuilding-the-warm-base)).
3. Only then unset `build_canon.root` and `expect_canon`, and reload.

Existing CANON directories keep working throughout. A leg about to run
unprefixed in a CANON-stamped directory gets a fresh build directory (C8).

### Changing a host's policy

1. Re-run `--host-config` with the new `REIFY_CANON_POLICY`; every other value
   is kept.
2. [Rebuild the warm base](#rebuilding-the-warm-base) under the new policy.

Every workspace unit's identity changes with the policy (C12). Old units are
never reused, which is why the base is dropped.

### Rebuilding the warm base

The persistent merge lane's build directory is what the warm base is refreshed
from, so dropping it rebuilds the base under the host's current host.toml:

1. Halt the merge queue (`mcp__escalation__halt_merge_queue`) and wait for it
   to be idle.
2. In reify's main checkout, `rm -rf .worktrees/_merge-verify/target`.
3. Release the queue (`mcp__escalation__unhalt_merge_queue`).

The next merge verify builds it cold, through `canon_run.py exec` (C12). On
landing, reify's `scripts/refresh-warm-base.sh` refreshes
`$REIFY_WARM_LANE_MOUNT/base/target` from it. Under `verify_host_policy`
`prefer_remote` or `local_last_resort` that next verify in `_merge-verify` is
usually the drift check's local leg: it rebuilds `target/` cold and its pass refreshes the base
(task 13703). To rebuild before the next
merge, run reify's `scripts/seed-warm-base-initial.sh` between steps 2 and 3.

### Reading observations

- `<project>/data/verify-logs/build-cache-observations.jsonl` holds one row per
  verify result that carried a `build_cache` fact and came back through one of
  two call sites: `TaskVerifyDispatcher` (every task verify, local or remote,
  and the local run of a cross-check) or `VerifyRunnerPool.dispatch` (merge
  verifies). The drift check's own legs and the remote-green cross-check's
  trust-anchor verify use neither, so they write no row and never step the
  alarm below. Its keys are `time`, `host`,
  `role` (`task` or `merge`), `task_id`, `merge_commit` (merge verifies only)
  and `build_cache`. `build_cache` holds C9's `mode`, `backend`, `policy`,
  `reason`, the counters, `wall_secs` and `cpu_secs`, plus `expect_canon`: the
  executing host's own `build_canon.expect_canon` at that run.
  The in-service check reads only `time`, `host` and `build_cache`; the names'
  home is its `ROW_*` constants
  (`scripts/deploy/check_build_cache_in_service.py::ROW_TIME` and siblings).
  The writer is `orchestrator/src/orchestrator/build_cache_observer.py::BuildCacheObserver`.
- `host` is the roster runner name for a remote verify, and the dispatching
  host's `socket.gethostname()` for a local one. Pass that value as the
  in-service check's `--host`.
- `<build dir>/.reify-canon-journal.jsonl` holds the same record plus the cargo
  subcommand for every outermost invocation. That includes agent and
  interactive builds, which emit no event (C6).

### The in-service check

```bash
scripts/deploy/check_build_cache_in_service.py \
  --observations <project>/data/verify-logs/build-cache-observations.jsonl \
  --host leo-laptop --since 2026-11-20T00:00:00Z --min-runs 5 \
  --canon-root /opt/reify-canon/ws --status-json <file holding canon_run.py status output>
```

Exit 0 means in service. PRD C13 specifies the exit table.
`check_build_cache_in_service.py --help` prints it, with the order it is
evaluated in and the tool's own codes for a usage error and an unreadable
observations file. Stdout is one JSON line carrying `verdict`, the counts,
`latest` and `per_policy` sums of runs, hits, misses and cpu_secs.

### The alarm

Each executing host has the sentinel `__build_cache_degraded__<host>`, category
`infra_issue`, filed by role `orchestrator-build-cache-monitor`. Its ladder is
PRD decision 18's, whose home is
`orchestrator/src/orchestrator/streak_alarm.py::StreakAlarm`. "Degraded" is
C10's, whose home is
`orchestrator/src/orchestrator/build_cache_facts.py::BuildCacheFacts.health`.
A healthy result on that host resolves the alarm, together with any watcher
wrapper around it. When it fires: run `--check` on the workstation and
`--check --host-config` on the host, then read that host's latest rows.

When the store is unreachable on the workstation, check `tailscale ip -4`
first. The store is one rclone process bound to both addresses, so with no
tailscale address it serves neither, and the workstation's own builds fall
back too (PRD open question 10).

### Pruning

`build-cache-store-prune.timer` runs daily, delayed at random by up to an hour,
and catches up after downtime. It prunes to `BUILD_CACHE_STORE_CAP_BYTES`
(default 300 GiB, PRD open question 5):

- least recently used first, by the later of atime and mtime;
- never a file modified in the last ten minutes, and never a directory.

After removing anything it sends the store's main process SIGHUP, so rclone
drops its directory cache. Without it, rclone serves a removed object as a
truncated 200. To change the cap, re-run the installer with
`BUILD_CACHE_STORE_CAP_BYTES`. A dry run, and the last real one:

```bash
~/.local/lib/build-cache-store/build_cache_store_prune.py ~/.cache/build-cache-store \
  --cap-bytes $((300 << 30)) --check
journalctl --user -u build-cache-store-prune.service -n 20
```

It exits 0 even when still over cap: the young files age out, and the JSON
says `over_cap`.

### The drift probe

On each host, against its reify checkout, then diff the two outputs:

```bash
scripts/deploy/build_cache_drift_probe.sh ~/src/reify > /tmp/drift-$(hostname).tsv
diff /tmp/drift-<workstation>.tsv /tmp/drift-leo-laptop.tsv
```

Zero differences outside `#info` lines are required before gates ι and κ.
When `#info.cargo.registry-sources-missing` names a crate on one host only, run
`cargo fetch` in that host's reify checkout and probe again.

It exits 0 when it printed every line, 1 when deriving the pkg-config module
lines from `Cargo.lock` failed, and 2 when the checkout is not a directory or
has no `Cargo.lock`. `REIFY_PROBE_DEEP=1` adds the digests of the C++
wrappers' header closures. PRD C13 says what each line covers and why.

### Shrinking the old host sccache cache

The workstation's host sccache, the `sccache.service` user unit on port 4226
with `SCCACHE_CACHE_SIZE=500G` over `~/.cache/sccache`, still serves real-path
builds. Lower its cap once the store holds a week of builds:

```bash
systemctl --user edit sccache.service   # [Service] Environment=SCCACHE_CACHE_SIZE=<new>
```

Restart it only with the merge queue halted and idle. The home filesystem was
91% full when this was planned, and the store replaces that cache rather than
adding to it.

---

## 5b. Warm-lane script resolution

Each warm-lane wrapper in `GitOps` runs the project's `scripts/<name>` if it
exists, else dark-factory's `orchestrator/scripts/warm-lane/<name>`. The
order, and the WARNING when neither exists, are described in
`orchestrator/scripts/warm-lane/README.md` "Resolution order"; the design is
PRD `plans/warm-lane-infra-repatriation-prd.md` D3.

`git.warm_lane_df_preferred_scripts` reverses the order per script, so a
project can run dark-factory's copy without deleting its own. It accepts
`warm-lane-disk-guard.sh` (both the hard and the soft guard),
`warm-lane-audit.sh`, `warm-lane-gc.sh`, `warm-lane-degenerate-ref-check.sh`
and `thin-warm-lane.sh`; any other name fails config load. Default `[]`.

```yaml
git:
  warm_lane_df_preferred_scripts: [warm-lane-gc.sh]
```

- **Confirm it.** Every invocation logs the resolved copy at INFO. Grep the
  orchestrator journal for `resolved warm-lane-gc.sh -> ... (dark-factory)`.
  If dark-factory's copy is absent, the project copy runs and the line reads
  `(project)`.
- **Revert it.** Delete the line and call `mcp__escalation__reload_config`.
  The knob is green tier: check that `applied` names
  `git.warm_lane_df_preferred_scripts`. The next wrapper invocation resolves
  project-first again; a script already running is unaffected.
- **The systemd sweep is not governed by this knob.** Repointing reify's
  `reify-warm-lane-gc.service` at dark-factory's sweep (PRD leaf η) also needs
  `REIFY_WARM_LANE_GC_SEED_SCRIPT` in the unit's environment.

## 5c. Cold-build fallbacks

A verify that wanted a warm lane and did not get one still builds cold, and
it also escalates (Leo's ruling, 2026-11-23, task 11488). Which cold builds
count as fallbacks, and which are deliberate, is stated once, in
`orchestrator/src/orchestrator/cold_fallback.py`'s module docstring.

- **The escalation.** One L1 `cold_build_fallback` per (project, site,
  reason), under the sentinel `__cold_build_fallback__<site>__<reason>`.
  Later occurrences raise its `dedupe_count` and add occurrence lines. A
  `task_verify_lane` occurrence names the remote verify host. The L1
  watcher investigates it; the procedure is
  `skills/_shared/cold-build-fallback-investigation.md`. A healthy run never
  closes it, and a closed one re-files at the next occurrence.
- **The count.** Every occurrence is one `cold_build_fallback` event in the
  project's `data/orchestrator/runs.db`. Per site and reason per day:

```bash
sqlite3 -readonly <project_root>/data/orchestrator/runs.db "
  SELECT date(timestamp) AS day,
         json_extract(data, '$.site') AS site,
         json_extract(data, '$.reason') AS reason,
         count(*) AS fallbacks
  FROM events
  WHERE event_type = 'cold_build_fallback'
  GROUP BY day, site, reason
  ORDER BY day DESC, fallbacks DESC;"
```

  The goal is zero rows. A row naming `spec_lane`/`pool_exhausted` on most
  days means the spec pool is too small or leaking; the event's
  `pool_census` field says which.

---

## 6. Config reload vs restart

`mcp__escalation__reload_config` hot-applies an edited
`dark-factory-orchestrator.yaml` to an **already-running** orchestrator
process — no restart, no dropped in-flight agents or verify suites. It
takes no arguments: it always re-reads that process's own
`ORCH_CONFIG_PATH`, never another project's.

### Is it a key, and which tier?

Before you plan around a config name, ask the schema whether it is a key:

```bash
uv run --project orchestrator orchestrator describe-config-key <dotted.path>
```

`<dotted.path>` is the key's YAML path, e.g. `git.spare_warm_lanes`. Matching
is exact, as YAML loading is: `case_sensitive=False` applies only to `ORCH_*`
env overrides. So a spelling that differs only in case is not a key (a YAML
file that sets it has it ignored, or rejected in an `extra='forbid'` section),
and the output names the declared spelling. The command reads the
`OrchestratorConfig` schema and no config file, so it gives the same answer
from any project's session. It exits
**0** for a key or section and prints the type, accepted values, a deprecation
flag, the description, and the reload tier: `green`, `restart`, or `mixed` for
a section whose keys differ (describe a child key for its own tier). The tier
comes from `orchestrator/src/orchestrator/config.py::RELOADABLE_FIELDS`, the
allowlist `reload_config` applies. It exits **1** when the path is not a key,
and says what a config file setting it would get: silently ignored, rejected
by validation (sections declared `extra='forbid'`, such as `verify_cache`), or
data inside a field's value (e.g. `verify_env.FOO`). Up to four hints follow:

- **keys are case-sensitive; declared as** — the name differs from a declared
  path only in case, e.g. `VERIFY_HOST_POLICY` → `verify_host_policy`.
- **accepted as a VALUE of** — the name is one of a field's allowed values.
  Worked example (task 5973, refiling reify #7931): a session planned around
  a `prefer_local` key that does not exist. `prefer_local` is a value of
  `verify_host_policy`, and the lookup says so.
- **a key of that name exists at** — the same leaf name under another parent,
  as with the 2026-07-22 top-level `spare_warm_lanes`, whose home is
  `git.spare_warm_lanes`.
- **nearest existing key** — the longest prefix that resolves, for a typo under
  a real section (`git.bogus` → `git`).

`check-config` ([§6a](#6a-unknown-config-key-census)) lints a whole file
after it is written. `describe-config-key` answers for one name before you
write it.

**Green tier (hot-reloadable):**

- Per-role `models` / `budgets` / `max_turns` / `effort` / `timeouts` /
  `backends`
- `routing.*` (`allowed_models`, `ladder`, `per_model_daily_ceiling_usd`,
  `rules` — see [§7](#7-model-routing))
- Steward (`steward_completion_timeout`, `steward_lifetime_budget`,
  `steward_session_mode`: `fresh_per_l0` | `resume`, applies from the next L0
  a steward handles)
- Scheduler and watcher tuning knobs
- `digest_enabled`, `digest_every_n_escalations`, `digest_dir`,
  `digest_ewa_alpha` and `digest_ewa_threshold` (task 4559): the
  per-N-escalation digest, and the EWA breaker that pauses the scheduler
  (reason `ewa_trip_<value>`) when the EWA of escalation submissions per
  done task exceeds `digest_ewa_threshold`. Read fresh at each digest check.
  Green-tier on purpose: a breaker that halts fleet-wide dispatch must be
  retunable without a fleet restart, the argument
  `orchestrator/src/orchestrator/config.py::RELOADABLE_FIELDS` records for
  `zero_progress_requeue` and `recovery_emission`. This is a tier statement,
  not an invitation to retune: the threshold's default stays 24.6, which the
  field's own comment in that file calls a held constant, not an empirical
  number (task 4559 deliberately declined a retune).
- `park_stop_enabled`, `park_stop_parked_threshold`,
  `park_stop_parked_window_hours`, `park_stop_streak_threshold` and
  `park_stop_streak_window_secs` (tasks 4688, 12749): the park-stop trip, which
  files a `park_stop_exceeded` escalation on `__park_stop__` (its streak record
  on `__park_stop_streak__`) when that many distinct tasks go blocked within the
  window. It never pauses dispatch. All five are read fresh. Each blocked write
  reads the window in
  `orchestrator/src/orchestrator/scheduler.py::Scheduler._record_blocked_transition`
  and the enable flag and threshold in
  `orchestrator/src/orchestrator/scheduler.py::Scheduler._maybe_fire_park_stop_trip`.
  Each trip reads the two streak knobs in
  `orchestrator/src/orchestrator/harness.py::Harness._escalate_park_stop_trip`.
  Green-tier for the same reason as the `digest_*` knobs: a detector you can
  only retune by restarting gets silenced by ignoring it. A widened window does
  not restore transitions already evicted under the narrower one; the count
  catches up over the new window.
- `api_health.*` (tasks 3327, 3328): the provider-health breaker
  (`orchestrator/src/orchestrator/api_health_policy.py::ApiHealthPolicy`),
  read at call time, with its thresholds retuned onto the live gate at each
  report. A trip files ONE `api_degraded` L1 on `__api_degraded__` per
  orchestrator (`orchestrator/src/orchestrator/api_degraded.py::ApiDegradedLifecycle`),
  in place of a per-task storm. It needs no action and resolves itself
  (benign) when the gate closes on two consecutive successful invocations, or
  at the next invocation after `api_health.enabled` is set false, which is the
  kill switch for the whole breaker. Once the outage outlives
  `api_health.max_open_before_l2_hours`, counted from the original trip, a
  born-at-L2 that pages a human supersedes the L1; steward suppression ends at
  that same instant. The gate is in memory, so a restart resolves the prior
  run's record and a renewed outage files a fresh one. The dashboard
  Overview's "Provider health · 5xx" strip shows the `api_error` row stream
  behind it.
- `review.*` checkpoint knobs
- `unblock_auto.*`
- `session_resume.*` (whole submodel, including the `restore_from_archive`
  rehydration kill switch — see [§14](#14-transcript-preservation--the-archival-guard) —
  and the `enabled` circuit-breaker that stops resuming entirely — see
  [Turning session resume off](#turning-session-resume-off-the-session_resumeenabled-circuit-breaker))
- `scoring.*` (whole submodel: the dispatch-score sub-budgets `cpm_budget`,
  `cpm_d_cap`, `age_budget`, `age_half_secs` and `continuity_credit`, plus
  the anchor-coverage arming threshold `new_scoring_min_anchor_coverage`, and
  the work-product probe's `continuity_probe_ttl_secs` and
  `continuity_credit_max_age_secs`), so
  scoring is retuned without a fleet restart (PRD D8). A retune that breaks
  the no-tier-crossing or continuity-subordination invariant is rejected and
  rolled back whole. Normative homes:
  `orchestrator/src/orchestrator/config.py::ScoringConfig` and
  `plans/scheduler-dispatch-scoring-and-lock-layer-prd.md` §C2. The legacy
  formula's `age_alpha` / `cpm_beta` stay restart-only.
- `deterministic.predicate_recheck_stall_cap` (default 30, `>= 1`): how many
  consecutive exit-75 "not yet" verdicts a re-arming predicate may return
  before the runner files `milestone_check_stalled`. Read whenever a
  deterministic slot builds its runner, so a reload applies from the next
  dispatch. Calibrate it from `predicate_recheck_stalled` events. Normative
  homes: `orchestrator/src/orchestrator/config.py::DeterministicConfig` and
  `plans/completion-driven-triggers-prd.md` C1.
- `verify_env`
- `verify_allow_no_tests_ran` (default false). It applies when a task's diff
  matches no module config and the fallback's test slot runs nothing (bare
  `pytest` default, task role, no test touched): the verify then fails as
  `no_tests_ran` unless this is true. Green-tier because it is read fresh per
  verify. Rationale: `docs/fallback-test-floor.md`.
- `verify_task_tests_only_selection` (default off; off|log|on). Task role
  only, on projects with no module configs: a diff whose declared files all
  sit under the test roots runs the touched tests plus the repo-wide readers
  instead of the configured suite (on), or records that selection while still
  running the suite (log). Green-tier because it is read fresh per verify.
  Rationale: `docs/tests-only-task-selection.md`.
- `verify_cgroup_cpu_weight_merge` / `_task` / `_background` (the per-role
  cgroup `CPUWeight` a verify scope is spawned with when
  `verify_use_cgroup_scope` is on; read at each scope spawn, so a reload
  applies from the next verify leg — a scope already running keeps the weight
  it started with)
- `verify_cgroup_memory.high_gib` / `.max_gib` / `.swap_max_gib` (the
  integer-GiB `MemoryHigh` / `MemoryMax` / `MemorySwapMax` every verify scope
  is spawned with when `verify_use_cgroup_scope` is on, one value for every
  role; an unset leaf adds no property, and high may not exceed max; read at
  each scope spawn, so a reload applies from the next verify leg). Normative
  home: `orchestrator/src/orchestrator/config.py::VerifyCgroupMemoryConfig`.
- `git.merge_park_lock_grace_seconds` (the `advance_main` index-lock
  stand-off budget — re-read per advance, see
  [§"Merge-halt semantics"](#merge-halt-semantics-wip_conflict--unmerged_state))
- `git.warm_lane_df_preferred_scripts` (warm-lane scripts that resolve
  dark-factory's copy first — read per wrapper invocation, see
  [§5b](#5b-warm-lane-script-resolution))
- The `git.offline_lane_*` leaf tunables
- `config_key_census.*` (the unknown-key census escape hatch — see
  [§6a](#6a-unknown-config-key-census); green-tier on purpose, so a
  false-positive L2 can be cleared on a live unit)
- `shadow_eval.*` (live paired shadow eval — see [§7a](#7a-shadow-eval))
- `merge_disjoint_skip_requires_verified_drift` (the soundness gate on the
  merge queue's disjoint-delta fast path — see
  [§"Merge-halt semantics"](#merge-halt-semantics-wip_conflict--unmerged_state)'s
  neighbourhood and `merge_lane/gates.py::_disjoint_skip_blockers`). When `true`
  (the default) a rebase whose footprint is disjoint from the intervening
  main delta is re-verified anyway unless that delta is a main tip **this
  queue landed green**; drift from any other writer — an unattended nightly
  job, a direct commit, a push — has unknown health. Green-tier on purpose
  and for the same reason as the two bullets above: it is a safety kill
  switch, it only ever ADDS one verify before an advance, and it cannot
  split an in-flight merge's breadth. Contrast its **restart-only**
  neighbour `merge_verify_breadth`, which does change breadth mid-merge.
- `merge_gate_history_pure` (tasks 6647, 7248; default `false`). Declares that
  every leg of the project's merge gate judges the tree alone, except the
  tests `merge_gate_history_test_command` selects. Only then does
  `merge_lane/gates.py::_reverify_rebased_tree` forgo the full re-verify of a
  rebased tree byte-identical to the tree that just passed. With no history
  leg declared the gate skips (`merge_reverify_gate` row `reason: same_tree`,
  `gate_retry` row `gate_clearance: same_tree`). Dark-factory ships it `true`
  with a history leg, so a same-tree rebase runs only that leg (`reason:
  same_tree_history_leg`, `gate_clearance: history_leg`). The leg runs through
  `merge_lane/worker.py::_run_post_merge_verify` (runner `history-leg`, with
  its own `merge_verify` row), so a red or unrunnable leg gets the same disk
  guard, ENOSPC and infra-transient retry, transient-infra hold, main-health
  probe, timeout loop-breaker and task-fault reason as a red re-verify. The
  main-health probe re-runs the task's own scoped commands on bare main, not
  the leg, so a leg red that main shares is classified main-red only when
  those commands reproduce its failure signature; otherwise it blocks as a
  task fault.
  Green-tier for the same reason as the bullet above: read per gate
  evaluation, and it only decides whether one more verify runs.
- `merge_gate_history_test_command` (task 7248; default unset). The shell
  command, run from the merge worktree root, that runs exactly the gate's
  history-reading tests. Dark-factory's leg runs the `reads_git_history`
  marker per owning package;
  `tests/scripts/test_merge_gate_history_leg.py::test_every_history_reader_in_the_gate_is_accounted_for`
  fails on an unmarked reader,
  `tests/scripts/test_merge_gate_history_leg.py::test_every_test_file_importing_a_history_helper_is_accounted_for`
  on an unmarked test file importing a history-reading helper, and
  `tests/scripts/test_merge_gate_history_leg.py::test_the_leg_runs_exactly_the_roots_that_own_marked_tests`
  keeps the leg's segments on the packages that own marked tests. Every
  module's `lint_command` also runs `tests/scripts/git_history_census.py` over
  that module's gate test roots, so an unaccounted history reader, or a
  registry entry under those roots that is stale or doubles another
  accounting, fails at task verify and in the pre-commit hook rather than
  first at the merge gate;
  the throwaway-repo registry now lives at
  `tests/scripts/git_history_census.py::READS_ONLY_THROWAWAY_REPOS`. Green-tier
  for the same reason as `merge_gate_history_pure`.
- `merge_deep.*`, including `chain_cap` (deep merge-ahead
  chains — see
  [§"Deep merge-ahead chains"](#deep-merge-ahead-chains-merge_deepchain_cap);
  `chain_cap` is the feature's kill switch, `0` off). Green-tier on
  purpose, for the reason the `config_key_census.*` bullet above and the
  `mem0_update.enabled` bullet below both give: a kill switch you can only
  pull by restarting the unit is not a kill switch. Enable, retune and
  kill all land on the next dispatch round.
- `plan_text_fp_gate_enabled` (task 4031 amendment gate, which since task
  7119 also routes a drifted crash-recovered plan to revalidation; OFF =
  pre-4031 Lever-B skip, and recovered plans are adopted as-is).
- `plan_text_merge_gate_enabled` (task 7119 merge-submission re-check: an
  amended, missing or unreadable task-text fingerprint requeues the run into
  revalidation instead of merging; OFF = merge without re-checking the task
  text; inert unless `plan_text_fp_gate_enabled` is on).
- `defect_tests.*` (whole submodel: `mode`, `max_plan_repairs`,
  `max_proof_replans`, `proof_timeout_secs`, `streak_threshold`,
  `test_file_pattern`). `mode` (`off` / `shadow` / `enforce`, shipped
  `shadow`) governs only the plan, proof and merge gates
  (`plans/defect-tests-prd.md` I5); `mode: off` also stops the verify test
  legs injecting `-p _df_defect_plugin`, from the next verify leg. Normative
  home: `orchestrator/src/orchestrator/defect_tests_config.py::DefectTestsConfig`.
- `flake_ledger.*` (whole submodel, task 3792): the flake-ledger health
  sweep's `enabled` kill switch, its `health_sweep_interval_secs` cadence and
  its six thresholds. Each pass reads them all, so a retune applies from the
  next pass; the service wakes on a fixed one-minute tick so that the cadence
  itself can be retuned live. See
  [§"Reading the flake ledger"](#reading-the-flake-ledger). Normative home:
  `orchestrator/src/orchestrator/config.py::FlakeLedgerConfig`.
- `verify_task_host_policy`, `verify_task_remote_modules`,
  `verify_task_remote_red_confirms_locally` and
  `verify_task_remote_cross_check_every_n` (task 6670; default `local`, which
  keeps every task verify local and writes nothing new). Read per dispatch and
  at each remote grant, so rollback is one reload to `local`. See
  [§"Remote task verifies"](#remote-task-verifies-verify_task_-task-6670).
- `pre_merge_reverify` (default `false`; task 6580, Leo ruling 2026-10-09).
  The workflow merge phase rebases the task branch onto main and submits it
  with no task-role verify: the merge gate verifies every landing (task 1724),
  so that verdict had no reader. `true` restores the advisory post-rebase
  re-verify — a rollback switch only, read at each merge attempt. While it
  is `true` the merge-phase strand sweep stands down, because the re-verify
  runs inside the pre-enqueue window it times (§"A merge phase stranded
  before enqueue (`merge_phase_stranded`, task 4589)").
- `implementer_brief_variant` (default `whole-plan`; task 5385). `one-step`
  makes each EXECUTE iteration's implementer complete exactly one plan step:
  the iteration cap becomes the plan's item count + 3, and the implementer's
  `max_turns`/`budget_usd` are a third of its resolved route — on every
  implementer-role pass, so the amender and post-escalation resume passes are
  cut too, and per-iteration eval metrics must count EXECUTE iterations
  apart from them. An eval axis
  (`<candidate>@one-step`, `plans/live-shadow-eval-prd.md` decision 14); no
  production config sets it. Read at each brief, cap check and route.
- `plan_growth_revalidation_commits` (default `20`, `0` disables; task 5732).
  How many more own commits a task branch must carry than when an architect
  last reviewed its plan before an EXECUTE iteration head re-runs the
  architect revalidation pass. Read at each iteration head, so a retune
  applies from the next one. Normative home:
  `orchestrator/src/orchestrator/config.py::OrchestratorConfig.plan_growth_revalidation_commits`.
- `claude_md_in_system_prompt` (default `[]`; task 10454). Each role named
  (by `role.name`: TaskWorkflow roles, `steward`, `deep_reviewer`) gets its
  session directory's `CLAUDE.md` and `~/.claude/CLAUDE.md` appended to its
  `--system-prompt-file`, with `CLAUDE_CODE_DISABLE_CLAUDE_MDS=1` so the CLI
  does not load them a second time. Read per dispatch, and composed afresh on
  every attempt, so a resumed session gets the current composition. A role
  name no dispatch uses logs a WARNING. Human gate task 10455 runs a
  behavioural check before any production yaml sets it.
- `verify_runners` (task 11735), inline or from the roster file, planned host
  by host: a host's `enabled` and `task_slots` reload, while its identity
  fields are restart-tier for that host. Read the report's `verify_hosts`
  rows; see [Taking a verify host in or out of service by
  reload](#taking-a-verify-host-in-or-out-of-service-by-reload-task-11735).

**Red tier (restart-only — the edit is accepted into the file but has no
effect until a full restart):**

- `max_concurrent_tasks`
- `main_health_fix_reserved_slots`
- Pool sizes
- `escalation` bind host/port
- `sandbox.backend`
- `project_root`
- The merge-lane `git.*` structural fields
- `usage_cap.*` (the whole multi-account failover config, including
  `scoped_cap_models` — see [§7](#7-model-routing))
- `merge_verify_progress.*` — the merge worker derives its lane timing
  budgets (no-progress budget, worktree grace, periodic reap floor) once at
  start from the merge-verify budget; an edit that breaks an INV-16
  `lane-budgets-exceed-verify-timeouts` ordering is refused at load and at
  reload, naming both values
- `env_overrides` and `role_env_overrides`, including each role's
  `MCP_TIMEOUT`, which must stay 30 s inside `timeouts.startup_grace_secs` —
  see [The MCP connect limit](#the-mcp-connect-limit-mcp_timeout)
- `verify_admission_slots_dir` — the admission gate and the flock slots both
  key on it; see [Reading a task-verify admission wait](#reading-a-task-verify-admission-wait)

**Always read the returned `applied` / `restart_required` dispositions**
from the reload call — not just its top-level `reloaded` flag. A reload
can report success while individual fields you cared about landed in the
restart-only bucket. See `plans/config-hot-reload-prd.md` for the
authoritative allowlist.

**Fused-memory has its own, separate green tier.** Everything above is the
*orchestrator*'s (`dark-factory-orchestrator.yaml`, applied by
`mcp__escalation__reload_config`). The fused-memory server keeps a second
allowlist over `fused-memory/config/config.yaml`, applied by
`mcp__fused-memory__reload_config` — same tier discipline, different
process, different file. Do not look for one config's leaves in the
other's list. Its green tier currently covers several `reconciliation.*`
leaves (the near-dup/topic-guard knobs, `stale_run_recovery_seconds` and
the `live_workflow_max_worktree_age_hours` leaf below),
`write_triage.*`, and the in-place-update (`mem0_update.*`) and entity-mint
(`entity_mint.*`) leaves below — read
`RELOADABLE_FIELDS` in `fused-memory/src/fused_memory/config/reload.py` as
the authoritative list rather than treating this enumeration as exhaustive.
`server.*` (the bind host, the port and `recon_report_port`) is not in it, so
a bind change is restart-only in both processes (the orchestrator's
`escalation` bind host/port is red tier above), and a port held by
`fused-memory.socket` needs `scripts/restart-fused-memory.sh --rebind-socket`
([§8 Socket activation](#socket-activation-mcp-ports-survive-restarts)):

- `mem0_update.enabled` — **the kill switch for `update_memory`**, the
  in-place Mem0 amend tool. Green-tier on purpose: this is what you flip
  to stop an in-flight silent-rewrite incident, and a restart-only kill
  switch is no kill switch. Flipping it to `false` denies every caller on
  the next call, allowlisted or not.
- `mem0_update.content_amend_allowed_agent_prefixes` and
  `mem0_update.metadata_patch_allowed_agent_prefixes` — two independently
  configurable `agent_id`-prefix allowlists. The content-amend list ships
  as `['recon-stage-', 'curator-']` and the metadata-patch list as
  `['recon-stage-', 'curator-', 'link-heal-']`: `recon-stage-` admits every
  reconciliation stage agent, and `curator-` admits the interactive
  memory-consolidation sitting defined by `skills/curate-fused-memories`
  (esc-3524-1 ruling (b), promoted to an all-deployments schema default on
  2026-08-12; it deliberately holds both arms because retain-and-tag
  stamps retained peers via metadata-only patches). `link-heal-` admits the
  link-heal executor's metadata-only heals
  (`plans/write-triage-link-healing-prd.md` H1) and never content amends.
  Task 6431 (2026-11-25) moved `link-heal-` out of `config.yaml` into this
  schema default, so that change takes effect on a fused-memory restart
  (`scripts/restart-fused-memory.sh`); do not run
  `mcp__fused-memory__reload_config` between its merge and that restart. A
  reload in that window rebuilds the old in-memory two-item default, applies
  it green-tier, and drops `link-heal-` from the live metadata arm until the
  next restart (fail-closed: link-heal writes are refused with
  `Mem0UpdateNotAuthorized`). The lists are separate
  because the arms carry different risk: widening
  **`metadata_patch_allowed_agent_prefixes` alone** remains the supported
  way to admit a new interactive tagging flow without granting anyone
  content-amend authority. A mistagged record is cheap to notice and cheap
  to correct; a silent content rewrite is neither. (`agent_id` is
  self-reported, so this is a misuse deterrent for cooperating callers,
  not a security boundary.)
- `mem0_update.agent_prefix_sanctioned_use` — the prefix-to-role map. A
  `Mem0UpdateNotAuthorized` refusal renders, for each prefix on the
  refusing arm's list, the role that prefix declares, together with the
  norm: adopt a prefix only if you are that role, and a caller refused in
  the middle of other work escalates rather than renaming itself. A listed
  prefix with no entry renders as undocumented ("do not adopt it").
  Documenting a prefix here is part of widening either list. The shipped
  default (`Mem0UpdateConfig.agent_prefix_sanctioned_use`) documents every
  prefix on either default allowlist; a YAML value replaces that map
  wholesale, so restate every entry. Green-tier,
  reloaded as one atomic leaf. This makes the norm legible, not the gate
  enforceable: `agent_id` stays self-reported, and the storm alarm below
  remains the backstop.
- `mem0_update.storm_threshold` and `mem0_update.storm_window_seconds` —
  the content-amend burst alarm (escalates, never blocks; metadata-only
  calls do not count toward it). Genuinely reload-safe because the shared
  `StormCounter` takes both values per `record()` call rather than
  capturing them at construction.
- `entity_mint.enabled` — **the kill switch for `ensure_entity_node`**, the
  MCP tool that mints a Graphiti Entity node (task 4932), and for
  `split_entity`, which mints through the same gate (task 3010). Green-tier for the
  reason the `mem0_update.enabled` bullet above gives. Flipping it to
  `false` denies EVERY caller on the very next call, allowlisted prefix or
  not, with no restart: this is the knob for a runaway-mint incident.
  Shipped default `true`.
- `entity_mint.allowed_agent_prefixes` — the `agent_id`-prefix allowlist
  for minting, shipped as `['recon-stage-', 'curator-']`. Widening it on a
  running server is the supported way to admit a new repair flow.
  (`agent_id` is self-reported, so this is a misuse deterrent for
  cooperating callers, not a security boundary.)
- `entity_mint.storm_threshold` and `entity_mint.storm_window_seconds` —
  the mint burst alarm (defaults: 10 mints by one `agent_id` in one project
  within 3600 s). It escalates and never blocks: crossing it files an
  `entity_mint_storm` escalation, and minting is not halted while that
  escalation is open. Resolves and refusals do not count toward it.
  Reload-safe for the same per-`record()` reason as the `mem0_update` storm
  leaves above.
- `identity_lock.acquire_timeout_seconds` — the INTERACTIVE bound (default
  5.0 s) on the wait for the per-`group_id` write-identity lock, taken
  in-process and host-wide by `merge_entities`, `rename_entity`,
  `delete_entity`, `reassign_edge`, `ensure_entity_node` and `split_entity`. On expiry an MCP
  tool returns an `IdentityLockBusy` refusal naming the group and the holder's
  pid, and changes nothing. Until γ of
  `plans/fm-cross-process-identity-exclusion-prd.md` bounds the durable-queue
  worker's host-wide wait, a refusal naming the server's own pid
  `(this process)` while a maintenance script runs usually means the worker
  holds the group in-process while it queues behind the script's host-wide
  hold. The script is the real blocker:
  `fused_memory.backends.identity_holds.held_names()` lists every host-wide
  hold with its holder.
- `identity_lock.maintenance_acquire_timeout_seconds` — the MAINTENANCE bound
  (default 300 s) on the same wait, for the cross-graph moves. Scripts call
  them in-process, and on expiry they raise `IdentityLockBusy`, naming the
  holder's pid, before touching any graph.
- `identity_lock.maintenance_max_hold_seconds` — the budget (default 60 s)
  for one MAINTENANCE hold. A hold that lasts longer logs one
  `identity_hold_overrun: <json>` WARNING on release, naming the groups, the
  hold time and the pid. It is reported, not enforced.

  All three are read per call, so a reload applies from the next call.
- `reconciliation.live_workflow_max_worktree_age_hours` — the age (default
  168 h, 7 days) past which a registered task worktree whose branch has no
  recent own commit counts as stale (task 4341). Staleness downgrades
  `is_live` when the project lock is not live-evidence for the task, so this
  knob moves recon write-guard rejections (`recon_write_policy` Gate 2),
  stranded-escalation eligibility (the harness integrity gate) and the rows
  of the Stage 1/2 Live-Workflow Signals section. The incident move: set it
  to `null` in `fused-memory/config/config.yaml` to disable the gate, or
  raise it to retune, then run `mcp__fused-memory__reload_config` and read
  `applied`. No restart is needed: every reader takes the leaf per call. A
  non-positive value is rejected; `null` is the one way to disable.
- `consolidation_auto.*` — the adjudicated auto-consolidation executor
  (`plans/consolidation-adjudicator-prd.md`). `enabled` is **the kill
  switch**: `false` stops its writes within one cycle. Removing a project
  from `enabled_projects` also stops its adjudicator calls. Both are green
  tier through `mcp__fused-memory__reload_config`; read `applied`.
  - The newest Stage 1 cycle summary reports the project's mode as
    `auto_consolidation_mode`: `unstaged`, `uncalibrated`, `dry_run` or
    `live`. The switches are
    `fused-memory/src/fused_memory/reconciliation/consolidation_auto_switches.py::resolve_switches`
    and the PRD's K4 table; read them there.
  - To read what it did or refused:
    `python scripts/report_auto_consolidations.py [--run-id R | --since T] [--json]`.
    It runs read-only from any worktree. Exit 0 means rows were listed, 2
    none, 3 an unreadable ledger. "no producer has written here" means the
    executor or calibration has never written for that project. `--json`
    adds what the adjudicator was shown.
  - `--revert <ledger_key>` undoes one execution, with the key copied from
    the watcher record's detail. It works while `enabled` is false.
  - `adjudicator_calibration_failed`: the executor is off for every project
    until the adjudicator identity changes. Someone with model access revises
    the prompt on the dev split and ships a new identity, which calibrates
    afresh (PRD K5).
  - `adjudicator_calibration_stalled`: three runs in a row ended inconclusive
    or crashed, so calibration backs off for 24 h. Check provider
    reachability; it retries by itself.
  - The other blocking findings the recon watcher hands you.
    `adjudicator_unreachable`: three Stage 1 cycles tried the adjudicator
    and got no verdict, so check provider reachability.
    `adjudicator_eval_set_invalid`: the packaged eval set differs from its
    pinned sha, and the executor is skipped until it matches.
    `store_inconsistent`: the store, not the proposal, is wrong about the
    topic's canonicals; repair them in a `/curate-fused-memories` sitting.
    `refusal_streak`: one topic was refused `refusal_streak_threshold` times
    in a row; read its rows to judge whether the cluster or Stage 1's
    re-proposal is wrong. `closure_failed_revert_failed`: run `--revert`
    on the record's `ledger_key`.

A full restart is expensive by comparison: a graceful stop (SIGTERM, up to
90s before SIGKILL) cancels in-flight agent tasks and verify suites, then
the cold start pays a warm-lane reseed and up to a few minutes waiting on
fused-memory to answer. For a pure tuning-knob
change, reload buys you all of that for free — reserve a restart for
red-tier changes.

### The MCP connect limit (`MCP_TIMEOUT`)

`MCP_TIMEOUT` is the Claude CLI's connect limit, in milliseconds, for the
per-session stdio servers (`plan-tools`, `verdict-tools`). The CLI drops a
server that misses it and never retries it in that process. Since task 14083
the run's watchdog stops such a session and `TaskWorkflow._invoke` resumes it;
the recovery is described in the [§10](#10-troubleshooting) row for absent
`plan-tools` / `verdict-tools` tools.

A start is pure CPU: about 2 s at loadavg ~100, and 4-26 s of CPU at loadavg
217-264. Healthy connects run p50 2.2-3.2 s and p90 4-10 s (measured
2026-12-15). The code default is 60000 ms
(`orchestrator/src/orchestrator/mcp_connect_limit.py::DEFAULT_MCP_CONNECT_LIMIT_MS`).

Two config routes set it, and both are restart tier:

- `role_env_overrides.<role>.MCP_TIMEOUT` reaches any TaskWorkflow role,
  keyed by its dispatch role name.
- `env_overrides.MCP_TIMEOUT` reaches only the implementer and debugger
  (`orchestrator/src/orchestrator/config.py::ENV_OVERRIDE_ROLES`), and NOT the
  architect.

A `role_env_overrides` entry wins over `env_overrides`. The steward and the
deep reviewer read neither map and always run at the code default.

The invariant (`mcp-connect-limit-below-startup-grace`): the code default,
and every configured route (each `role_env_overrides` entry other than a
retired role's, and `env_overrides` while the implementer or debugger still
reads it), plus a 30 s margin must not exceed `timeouts.startup_grace_secs`.
A config that breaks it is refused at load, naming each violating route
(`code default`, `role_env_overrides['architect']`, ...) and both values. A
`code default` violation is fixed only by raising the grace. `startup_grace_secs` is green tier, so a
reload that lowers it under a live limit is refused as a hybrid-invariant
error and rolled back.

Why: in headless mode the CLI holds turn 1 until its pending servers connect
or the limit passes, and the transcript then has zero assistant turns.
`shared/src/shared/cli_invoke.py::run_cli_subprocess` kills such a run at the
startup grace (`KillRegime.STARTUP_GRACE`). The CLI's timer has fired up to
7.8 s late, and the first turn follows the wait by 3-15 s; the margin covers
both.

A long limit meets a second ceiling. The watchdog's startup MCP watch disarms
after `shared/src/shared/cli_invoke.py::_MCP_CONNECT_WATCH_SECS` with no
settling record, so a limit near or past that window is caught only after the
session ends (event `path` `post_session`), not by the startup poll.

---

## 6a. Unknown-config-key census

`OrchestratorConfig` uses pydantic `extra='ignore'`, which **discards
unknown keys before validation** — on the top-level model *and* on every
nested one. A misplaced key is therefore accepted silently, with no error
and no log line. On 2026-07-22 a top-level `spare_warm_lanes: 8` in a
project YAML did nothing for three weeks for exactly this reason: the
field lives on `git.`, so the top-level spelling was dropped.

Pydantic can never detect this itself (it never sees the dropped keys), so
a **separate raw-YAML-vs-model pass** walks the project config and reports
keys with no matching model field. It runs in three places, all off the
same single walk:

- **at startup** — a clean census resolves any prior escalation; a dirty
  one files a born-at-L2 (`critical`, `agent_role`
  `orchestrator-config-key-guard`), deduped on the unknown-key-set
  signature so an unchanged key-set files exactly once;
- **on `reload_config`** — the report carries `unknown_config_keys` and
  `ignored_config_keys`, and files/self-heals the L2 symmetrically with
  startup;
- **offline**, via the gate below.

### The offline gate

```bash
uv run --project orchestrator orchestrator check-config \
    --config /path/to/dark-factory-orchestrator.yaml
```

Exit codes:

| Code | Meaning |
|---|---|
| **0** | No unknown keys and no *hard* ignore-entry findings. Excused keys and **advisory** findings are still listed — they are exit-neutral. A legitimately **empty** project YAML (meaning "use all defaults") is a clean result and lands here. |
| **1** | At least one genuinely-unknown key, **or** the file could not be read or parsed *at all*. **Dominates 2** when both are present, so the two signals stay distinguishable to a caller. |
| **2** | No unknown keys, but at least one **hard** ignore-entry finding (see *Auditing the reasons* below). |

The unparseable half of exit **1** covers malformed YAML, a directory, an
unreadable file (permission-denied, or bytes that are not valid UTF-8), and
a top-level document that is not a mapping. A census of nothing is not a
clean census, so the gate refuses to print `OK` and instead names the file
and the underlying fault (a YAML error renders line and column). It returns
there **before** the excused-key listing and the ignore-entry audit alike —
both are vacuous for a file that was never parsed.

It calls the census directly rather than building a validated config, so it
still reports phantom keys when the config has an unrelated value-level
validation error that a full load would raise on first.

That fail-closed behaviour is what makes "Verify with `check-config`
first" (under [Clearing the escalation](#clearing-the-escalation), below)
trustworthy: the gate speaks for a config only when it actually inspected
one.

Each unknown key may carry a placement hint (`→ did you mean
git.spare_warm_lanes?`). **Hints are advisory**: a hint is a *name* match
against the model tree and can be a coincidental collision. Confirm the
key is really misplaced before moving it — see the worked example below
for a case where following the hint would take the unit down.

### Excusing an intentional key

A project YAML may legitimately carry keys for **non-orchestrator**
consumers — knobs the project's own scripts read. Those must not be
deleted, and must not file a permanent L2. Two opt-outs, both classified
at the same point in the walk:

| Opt-out | Scope | Use for |
|---|---|---|
| Reserved `x_` / `x-` name prefix | any depth, case-insensitive, no config ceremony | **new** non-orchestrator knobs — mirrors the task-metadata Tier-C `x_` namespace in `docs/task-authoring.md` |
| `config_key_census.ignore` | dotted paths in the same YAML, fnmatch globs | **existing** key names other tooling already greps for, where renaming would be a breaking change |

An ignore entry is an **assertion** that some non-orchestrator consumer
reads the key, so it must carry a `reason:` naming that consumer:

```yaml
config_key_census:
  ignore:
    - path: 'cpu_governance.*'      # `*` spans dots → whole namespace
      reason: read verbatim by scripts/cpu-governed-exec.sh
    - path: 'warm_lane_pool'        # top-level dict key — MUST be exact
      reason: temporary — pending #5908, which deletes this entry
    - 'fairness.scheduler_v2'       # bare form: accepted, reports as debt
```

> **fnmatch trap:** `<name>.*` does **not** match the bare parent key
> `<name>`. Opting out a top-level dict key requires listing it exactly.
> Getting this wrong leaves the L2 firing.

> **Order matters:** matching is **first-match-wins**, so a specific entry
> listed before a broad glob keeps its own reason.

Excused keys are **listed by `check-config`** with both their
classification label (`reserved prefix` / `config_key_census.ignore`) and
the operator `reason:` you wrote — or an explicit `no reason given
(undocumented debt)` marker when there is none — and reported as
`ignored_config_keys` by `reload_config` (the reason travels as `note`), so
an over-broad glob stays auditable instead of becoming an invisible blind
spot.

### Auditing the reasons

A bare-string entry is an **unfalsifiable** claim: nothing re-checks it, and
the grammar cannot express "temporary, until task X lands". `check-config`
therefore grades every reason. The citation grammar and this taxonomy are
adopted from reify's `docs/prds/reify-audit-ptodo-detector.md` §8 rather
than invented separately; `skills/review-briefing/SKILL.md` states the same
invariant in prose.

The canonical citation form is **`#NNNN`**, strictly.

| Kind | Trigger | Severity |
|---|---|---|
| `unreasoned` | bare string, or a blank `reason:` | advisory |
| `malformed-cite` | only a non-canonical form (`task 5908`, `task-5`) | advisory |
| `unknown-id` | `#NNNN` parses but the id is absent from the task DB | advisory |
| `parked-on-anchor` | cited task is non-terminal but `metadata.do_not_complete` | advisory |
| `self-refuting` | the reason names dark-factory / the orchestrator / `OrchestratorConfig` as the consumer | **hard** |
| `missing-cite` | not-yet-landed prose (`pending`, `until … lands`, `will be …`) with no `#NNNN` | **hard** |
| `orphaned` | every cited task has closed (`done` / `cancelled`) | **hard** |

Advisory kinds are exit-neutral **by design**: the grandfathered bare
entries surface as visible debt without turning a currently-green config
red on upgrade, and a task-DB sync artifact (`unknown-id`) can never
hard-fail a gate.

**Why `self-refuting` is rejected outright.** dark-factory owns the schema,
so a key dark-factory consumed would be a *field on the model*, hence
classified `known`, hence never in need of an ignore entry. Membership in
the ignore list therefore **proves** dark-factory does not read the key —
an entry claiming otherwise is wrong by construction. The remedy is the
schema-field route: add the key to the model, don't excuse it. This is the
check that *could* have caught reify's `cpu_governance.DF_AGENT_CPU_GOVERN`
weeks before the outage was found by hand — but only under two conditions
that do not hold today: the reasoned form would have to be **mandatory**
(that entry is a bare string, so as shipped it grades `unreasoned`, advisory,
and nothing else), and its author would have to have written a reason that
names dark-factory as the consumer. The grader reads the `reason:` prose
only — never the key name — so a `DF_`-prefixed key is never itself the
evidence.

**Why an orphaned citation is its own diagnostic** (and exit **2**) rather
than being reclassified as an `unknown` key: reclassifying would wire an
unrelated task-status change into a gate that can hard-fail orchestrator
startup, and would make the census signature non-deterministic w.r.t. the
YAML — the same file would produce different signatures on different days,
re-filing the L2 as statuses move. The census stays a **pure function of
the config file**; the born-at-L2 stays keyed on unknown keys alone.

**When the task DB is unavailable** — no `project_root`, or a machine
without that project's `.taskmaster/tasks/tasks.db`, which is the normal
case when linting another project's YAML — the liveness kinds
(`orphaned` / `unknown-id` / `parked-on-anchor`) simply **do not fire**,
while the structural kinds are still reported in full. Absence means
"cannot know", never "clean"; a breadcrumb names the path that was looked
for. The audit is loudest where it knows most, never where it knows least.

`load_config` logs a WARNING for **hard** findings on every startup and
every hot-reload. Advisory findings are deliberately not logged there — a
warning that always fires is one operators learn to ignore.

### The sanctioned alternative: `verify_env`

Before adding an ignore entry at all, check whether the value belongs in
`verify_env:`. It is a **dict DATA field**, so `_walk_unknown_keys`
deliberately does not descend into it — arbitrary keys there are operator
data, never phantom keys. A value a project wants handed to
framework-spawned processes belongs there rather than as a bespoke
top-level key that then needs excusing. reify already carries ~10 custom
keys under `verify_env:` with no census entries and no noise.

### Worked example: a mixed-consumer namespace

`reify`'s config puts reify-owned knobs in the *same YAML blocks* as real
model fields — `cpu_governance.enabled` is an `OrchestratorConfig` field,
while its siblings `cpu_governance.weights` / `agent_admit` /
`DF_AGENT_CPU_GOVERN` / `fleet_load_detector` are read verbatim by
`scripts/cpu-governed-exec.sh` and friends.

Its top-level `warm_lane_pool:` is the cautionary case: the census hints at
`git.warm_lane_pool`, but that field is a **`bool`** and reify already sets
it correctly — the top-level key is an unrelated reify-owned *dict*.
Following the hint would feed a dict to a bool field and hard-fail config
validation, taking the unit down. It belongs in the allowlist (listed
exactly), not moved.

Its five entries are all still the **bare** form, so `check-config` reports
them as `unreasoned` debt (advisory — exit stays 0). That cleanup is owned
by reify task **#5908**, which deletes `cpu_governance.DF_AGENT_CPU_GOVERN`
outright — the entry asserted dark-factory did not read the key while it
was added in the expectation that it would, which is what made the
CPU-governance outage permanent and silent — and gives the remaining
`cpu_governance.*` entries real reasons. dark-factory ships the mechanism
only; it does not edit reify's YAML.

### Clearing the escalation

Fix the config — move/remove a genuinely misplaced key, or excuse an
intentional one — then **restart, or hot-reload** (`config_key_census.*`
is green-tier, see [§6](#6-config-reload-vs-restart)). Either path re-runs
the census, and an empty census **auto-resolves** the pending L2; no manual
resolve is needed. Verify with `check-config` first.

**Scope:** the census walks the **top-level project config only**.
`defaults.yaml` is version-controlled and trusted, and the per-package
`orchestrator.yaml` files found by module discovery are not censused —
a typo in one of those is still silently dropped. Extending the walk to
module configs is a known follow-up, not an oversight.

---

## 7. Model routing

The orchestrator resolves `(model, effort, budget_usd, max_turns)` for
every LLM invocation through one layered resolver
(`orchestrator.routing.resolve_route`). This section is the operator-facing
`routing.*` config surface; the task-author knob
(`metadata.model_overrides`, set per task) is documented in
[docs/task-authoring.md](docs/task-authoring.md).

### Config block (`routing.*`)

```yaml
routing:
  allowed_models: [haiku, sonnet, opus]   # fail-fast admission list
  ladder: [haiku, sonnet, opus]           # weakest -> strongest, for "+N" bumps
  per_model_daily_ceiling_usd: {}         # optional per-model trailing-24h USD ceiling
  rules: []                               # ordered policy table, first match wins
```

- **`allowed_models`** — the fail-fast admission list every claude-backend
  role's configured model, and `unblock_auto.model`, is validated against.
  A model string outside this list raises a validation error at config
  load or reload. Defaults to `haiku`, `sonnet`, `opus`.
- **`ladder`** — models ordered weakest → strongest; consulted **only**
  for a policy rule's ladder-relative `"+N"` bump. A bump clamps at the top
  of the ladder; a model absent from `ladder` can't be bumped from.
- **`per_model_daily_ceiling_usd`** — optional per-model trailing-24h USD
  spend ceiling. Empty by default (no ceiling check, no extra cost-store
  read). When a ceiling'd model's trailing-24h spend cannot be read (the
  cost store is unreadable or not wired), that model is refused as
  `model-ceiling-unevaluated` rather than treated as $0 spent. Eval and
  shadow cells carry no ceilings: they read and record no spend, and
  production's trailing-24h spend does not gate them.
- **`rules`** — the ordered policy-rule table, first match wins. Empty in
  the base schema; any shipped default rule lives in the orchestrator's
  own defaults file so it can be retuned without a code change.

### Closed condition/override vocabulary

Each rule is `{id, match, set}`. Both `match` and `set` reject unrecognized
keys — a typo in a rule raises a structured error at load time or reload
time, rather than silently matching nothing (or everything).

`match` (all optional; a rule matches iff every condition it sets holds):

| Condition | Matches when |
|---|---|
| `role` | The invoking role is a member of this list |
| `task_complexity` | `task_metadata['complexity']` equals this value |
| `task_priority` | `task_metadata['priority']` equals this value — **caveat:** this reads `metadata['priority']`, not the task's top-level `priority` field; you must populate `metadata['priority']` explicitly for this condition to ever fire |
| `plan_min_steps` | The task's plan has at least this many steps (a task with no plan yet fails this and the other plan conditions) |
| `plan_min_modules` | The plan touches at least this many modules |
| `module_prefix` | At least one plan module path starts with this string |
| `min_routing_tier` | The task's persisted routing-tier counter is at least this value |
| `min_dispatch_count` | The task's dispatch count is at least this value |
| `simple_saturated` | The task's routing metadata's `simple_saturated` flag equals this bool |
| `split` | `{salt, buckets, bucket}`: the task is in arm `bucket` of a `buckets`-way split keyed on a salted sha256 of its task id (`shared/src/shared/routing_split.py::split_bucket`); an invocation with no task id is in no arm. `buckets >= 2` and `0 <= bucket < buckets` are checked at load and reload. The arm is not recorded on the event: it is recomputed from (salt, task id) |

`set` (all optional — a rule may set any subset; unset fields fall through
to the next-lower layer):

| Field | Notes |
|---|---|
| `model` | Absolute model string, or ladder-relative `"+N"` |
| `effort` | Reasoning effort |
| `budget_usd` | Per-invocation USD budget |
| `max_turns` | Per-invocation turn cap |

### Layered precedence

Resolved highest-precedence first; `effort`/`budget_usd`/`max_turns` are
each resolved independently from the highest layer that specifies them:

1. **Per-task model pin** — a task's `metadata.model_overrides[role]`, if
   set (see [docs/task-authoring.md](docs/task-authoring.md)). Sets
   `model` only.
2. **Policy rule** — the first matching rule in `routing.rules`.
3. **Config** — the role's configured `models` / `budgets` / `max_turns` /
   `effort`.
4. **Role default** — the role's own built-in defaults. Always available
   and unconditional — the resolver never raises, because this layer is
   never subject to the fail-safe validation below.

### Fail-safe validation

Whenever a higher layer would set `model`, the candidate is checked
against `routing.allowed_models` and `per_model_daily_ceiling_usd`. On
failure, that layer's model assignment is skipped — the next-lower layer's
already-validated model is kept — and a reason string
(`model-not-in-allowlist`, `model-ceiling-exhausted`,
`model-ceiling-unevaluated`, or `model-capacity-exhausted` — see below) is
recorded on the routing decision. When a ceiling'd model's trailing-24h
spend cannot be read (cost store unreadable or not wired), that candidate
is refused as `model-ceiling-unevaluated` and the next-lower layer's model
is kept. **A dispatch is never blocked by a routing misconfiguration.**
This validation applies only to claude-backend roles.

### Model-scoped account caps (`usage_cap.scoped_cap_models`)

`usage_cap.scoped_cap_models` (default `['claude-fable-5']`) gives the
multi-account usage gate a per-(account, model) cap dimension layered on
top of its existing per-account failover. An invocation's *scope* is its
model string if that string is in `scoped_cap_models`, else "general".
Setting `scoped_cap_models: []` is the kill switch — no scope state is
ever allocated and the gate behaves exactly like the pre-scope gate.

- A cap hit on a scoped invocation marks only that account's scope — the
  account-level state is untouched, so it keeps serving general-scope
  invocations normally.
- **Scoped failover:** an invocation in scope `m` skips any account whose
  scope `m` is capped (and not yet past its `resets_at`), landing on an
  account with headroom in that scope; the resulting `failover` cost event
  carries `scope: m` in its details.
- An account-level cap (or auth failure) excludes that account for
  **every** scope; a scope cap excludes only that one scope.
- If every account is capped for a given scope, a caller in that scope
  waits on its own wake mechanism (or the routing resolver degrades per
  the fail-safe rule above) — it never freezes the fleet's general
  dispatch.

`usage_cap.*` (including this field) is **restart-tier**, not
hot-reloadable — see [§6](#6-config-reload-vs-restart).

### Observability

Every resolved invocation emits a `routing_decision` event (model, effort,
budget, turns, which layer set the model, which rule matched, any
rejections) and mirrors the latest decision onto the task's own
`metadata.routing` — a bounded history (last 5), a routing-tier counter,
and a `simple_saturated` flag. The event row's `phase` column carries the
workflow phase the invocation ran in (the live phase inside a task
workflow, `escalated` for the steward, `blocked` for unblock_auto),
so a per-role cap or cost cohort splits by phase from `runs.db` alone; it
is NULL for the project-level deep_reviewer (and historical module_tagger
rows).
In-workflow roles, the steward and unblock_auto also emit an
`invocation_end` row with the same phase. Today this is
what you read directly (`routing_decision` events, `metadata.routing` per
task), alongside the per-(model×role) rollup described below.

### Adaptive-routing and experiment substrate

The resolver's `min_routing_tier` and `simple_saturated` match conditions,
ladder-relative bumps and the `metadata.routing` counters are all driven
automatically on main:

- **Retry-tier increment.** A terminal failure bumps the task's routing tier
  (`orchestrator/src/orchestrator/harness.py::_maybe_bump_routing_tier`), and
  the `retry-tier-up` rule, kept last in the rule list, moves the retry of an
  implementer, debugger or architect up the ladder.
- **Simple-saturated stamp.** A `complexity=simple` task whose SIMPLE_TASK dispatch
  exhausts its turn or budget cap is stamped `simple_saturated` automatically
  (`orchestrator/src/orchestrator/workflow.py::_stamp_single_session_saturated`); its
  later dispatches take the full architect path, and the
  `simple-saturated-full-path` rule routes that architect to `opus`.
- **Models beyond `haiku`/`sonnet`/`opus`.** dark-factory's `allowed_models`
  admits `claude-fable-5-1`, capped by a `per_model_daily_ceiling_usd`.
- **Per-(model×role) rollup.**
  `orchestrator/src/orchestrator/digest.py::model_role_rollup` aggregates
  invocation count, done, blocked and cap-hit rates, cost and cost-per-done
  for each (model, role) cell, plus per-role turn-cap saturation. The digest
  renders it, and the dashboard serves it as the `by_model_role` block of
  `GET /api/v2/dashboard/costs`, drawn on the overview tab.

**What the rollup does and does not attribute.** It counts per invocation: one
row per invocation, joined to its run's `task_results` outcome, so a task's
done or blocked outcome is credited to every role (and model) that touched
that run, not only the one that decided it. It carries no plan-size covariate:
a cell holding mostly large plans reads worse than one holding small ones
regardless of the model. Read it as a descriptive cost and outcome table, not
as a causal comparison of models.

The `split` condition (see the condition table above) is the experiment
substrate on main: it assigns tasks to arms deterministically. Its reader,
`scripts/routing_experiment_readout.py`, is not on main yet; task 8374 adds
it. That script computes per-task, per-arm metrics (with the plan-size
covariates the rollup lacks) across every project ledger. Once it lands,
compare arms with the readout, not the rollup.

---

## 7a. Shadow eval

Live paired shadow eval (added 2026-12-09, task 5395): a candidate model runs
in the role under test against a sampled production task, in a throwaway
worktree outside the merge lane, and is scored against what production landed.
Off by default. **The PRD is the single home of every contract**:
[plans/live-shadow-eval-prd.md](plans/live-shadow-eval-prd.md) (shapes, cell
life, settle rules, storm policy, report). This section is the operator
pointer; if it and the PRD disagree, the PRD wins.

**Config.** The `shadow_eval:` block of `dark-factory-orchestrator.yaml`,
schema `orchestrator/src/orchestrator/config.py::ShadowEvalConfig`; the leaves
are green-tier hot-reloadable (see [§6](#6-config-reload-vs-restart)). Keys:
`enabled` (master switch), `sample_rate`, `shapes`, `candidates`,
`end_to_end_candidates`, `control`, `consequence_implementer`,
`daily_budget_usd`, `settle_deadline_hours`, `failure_streak_pause`,
`cost_ratio_ceiling`, `n_min`, `seed`, `stuck_active_hours`. The retired
`max_concurrent` and `candidate_sample_rates` are rejected at load: a sampled
task runs every candidate at once, on one draw per task (PRD decisions 7 and
8). Defaults and per-key meaning are in the model's field
descriptions; confirm one with
`uv run --project orchestrator orchestrator describe-config-key shadow_eval.<key>`.
After an edit, read the `applied` / `restart_required` dispositions
`reload_config` returns.

**Report.** `orchestrator eval-shadow report [--shape ...] [--candidate NAME] [--json]`
(`orchestrator/src/orchestrator/evals/cli.py::eval_shadow_report_cmd`; takes
the usual `--config`). It reads one project's `runs.db` only and prints one
paired line per candidate. It exits 1 when any settled cell is tagged
`result_missing` (see below), so a short table never reads as a complete
measurement. It also exits 1, with an error message, when the project has no
`runs.db` or the shape is unsupported.

**Landed tests.** `orchestrator eval-shadow landed-tests [--limit-tasks N]
[--control NAME] [--force] [--report-only] [--json]`
(`orchestrator/src/orchestrator/evals/cli.py::eval_shadow_landed_tests_cmd`;
takes the usual `--config`). For each landed implementer cell, it runs the
test files production's landed change added or modified in that cell's kept
tree. A blinded Claude adapter may repair how a test reaches the code, and
gpt-6.2-sol on codex, under the ChatGPT login, audits a sample of those
adaptations. It then prints each arm against the control, which is
`shadow_eval.consequence_implementer` unless `--control` names another. The
procedure is pre-registered in `plans/live-shadow-eval-prd.md`
§"Production's landed tests (task 11772)"; `--limit-tasks 10` is its pilot.
The check spends usage through one campaign usage gate. Each arm's record
sits beside its cell's result as `<result stem>.landed-tests.json`. A re-run
skips an arm whose record is complete unless `--force` is given. A record that
is unmeasured, holds a test the adapter left unmeasured, or cannot be read is
checked again by the next run without `--force`. `--report-only` reads the
records without running anything. Because it reads stored records
only, `--report-only` cannot show the gaps a run met: skipped cells, tasks
without landed tests, and tasks whose base commit failed to provision.
Blinded trees are made under
`<project_root>-eval-worktrees/landed-tests/` and removed after each arm. The
command exits 1 when an arm's record is unmeasured or unreadable, or a task's
base commit failed to provision, and, like `report`, when the project has no
`runs.db`. Each `report` line also shows its paired cells' landed-test shares
in the `landed unmod/adapt/np/fail` column. When one of those records cannot
be read (malformed, or written under an older schema) the column shows `?`,
the line is tagged `landed_tests_unreadable`, and a trailer line names the
record and why.

**Side-by-side judging.** `orchestrator eval-shadow judge [--limit-tasks N]
[--control NAME] [--force] [--report-only] [--json]`
(`orchestrator/src/orchestrator/evals/cli.py::eval_shadow_judge_cmd`; takes
the usual `--config`). A workflow cell keeps its final tip under
`refs/dark-factory/shadow-cell-tips/<cell_id>`, and beside its result both its
diff (`<result stem>.diff`, task 11768) and, since task 11771, its fixture
(`<result stem>.fixture.json`: the task text and production's plan). For each
finished implementer candidate cell, the command shows two judges the
control's change and the candidate's on the same task. It works from these
kept artifacts only and never re-runs a cell. The judges see only the task
text, the plan and the two diffs, in a hash-fixed order, with every model and
candidate name removed. One judge is opus at effort xhigh. The other is
gpt-6.2-sol at effort xhigh on codex under the ChatGPT login, never an API
key. The command then reports, per candidate, each judge's wins, losses, ties
and unmeasured verdicts, each judge's win rate with a bootstrap interval, the
opus-minus-sol gap and the judges' agreement. A swap re-judge in the opposite
order tags a judge whose verdicts flip too often. Every parameter is
pre-registered in `plans/live-shadow-eval-prd.md` §"Blind side-by-side judging
(task 11771)". The report applies no decision rule.

The control is `shadow_eval.control` unless `--control` names another. With
neither set, the command refuses to run and names both. Judging spends usage
through one campaign usage gate. Each pair's record sits beside the
candidate's result as `<result stem>.judgements.json`. A re-run keeps measured
verdicts and asks again only for an unmeasured verdict or a missing swap
check; `--force` re-judges everything. `--report-only` reads the records
without judging. The command exits 1 when any verdict is unmeasured, a record
cannot be read, or a judgeable pair has no record, listed as `unjudged`, so
`--report-only` over a half-judged campaign exits 1. Like `report`, it also
exits 1 when the project has no
`runs.db`. `eval-shadow report` for the implementer shape shows the stored
judgements as a trailing section. That section leaves the C5 table and its
exit rule unchanged.

**Storm escape.** The coordinator pauses itself, and files one escalation,
when the daily budget, the failure streak, the cost ratio or an unreadable
production cost trips (`orchestrator/src/orchestrator/shadow_storm_policy.py::evaluate_storm`;
PRD decision 10). The pause is durable: it is the `shadow_storm` row in
`runs.db`, so a restart does not lift it, and while it stands every trigger is
skipped with `reason=paused`. **The act that lifts it is resolving the
project's `shadow_eval_storm` escalation with action `resume`**
(`resolve_issue`, filed under `task_id` `shadow-eval-storm-<project_id>`). The
harness answers that resolution on its own loop through
`orchestrator/src/orchestrator/shadow_storm_escalation.py::answer_storm_resolution`,
which calls `shadow_eval.py::ShadowCoordinator.resume`. That restarts every
storm window, so old failures cannot re-trip at once. The outcome is appended
to the record's resolution (read it back with `get_escalation`): the cleared
cause and detail, or why nothing was lifted. Each lift is a
`shadow_storm_resumed` event naming who lifted it and the record it answered.
`resolve_issue` without an `action` counts as `resume`, so to end the
campaign with shadow eval left paused, resolve with action `close_only`. Any
action other than `resume` leaves the pause standing and says so on the
record, as does an in-process close that recorded no action. Nothing resumes shadow eval
automatically, and a condition that still holds after a resume pauses it
again with a NEW escalation. The lift needs the orchestrator running: a resume
answered while no coordinator runs is noted on the record and not applied. A
pause whose record was closed without a resume, or was never filed, has no act
yet; task 14529 tracks that gap. Setting `shadow_eval.enabled: false` and
hot-reloading stops new cells, but it leaves the `shadow_storm` row paused.

The daily budget (`shadow_eval.daily_budget_usd`) counts the trailing 24 hours'
shadow model spend at what each cell's purchase costs: the plan basis, the eval
judge included and merge-verify hours excluded (PRD decision 10;
`orchestrator/src/orchestrator/evals/shadow_budget_pricing.py::price_window`).
The open gate and the storm guard read that one figure. Without a price sheet
at `$ORCH_EVAL_PRICE_SHEET`, or else `<operator config dir>/eval-price-sheet.yaml`,
every cell counts at its list dollars, a credit-plan cell at its imputed ones;
so does any one cell the plan basis cannot price. Each such fallback is named in
a WARNING from `orchestrator.evals.shadow_budget_pricing` and in the storm
escalation's detail, which splits the figure into its plan-basis and
list-dollar parts, so a trip on a missing sheet can be told from a real one.

**Reading `UNDERPOWERED`.** A report line is tagged `UNDERPOWERED` when its
`pairs` count is below `shadow_eval.n_min`
(`orchestrator/src/orchestrator/evals/shadow_report.py::LineTag`). The line is
printed, not hidden: its delta and CI are real but too few pairs back them to
rule on. Do not read an UNDERPOWERED delta as a result; wait for more settled
cells, or extend the campaign. `result_missing` is a different tag: it marks a
settled cell whose result could not be read (the row names no result path, or
the `EvalResult` JSON is missing or unreadable;
`evals/shadow_report.py::MissingResult`). It is the one line tag that makes the
command exit 1.

**Antigravity (agy) sign-in.** The `gemini-4-neon-high-antigravity` arm runs
Gemini 4 Neon through the Antigravity CLI on the Antigravity plan (task 14533).
It signs in from ONE provisioned token file in ONE provisioned home, and each
run copies that file into its own home. The home is `$ORCH_ANTIGRAVITY_HOME`,
else `<operator config dir>/antigravity` (`~/.config/orchestrator/antigravity`
unless `XDG_CONFIG_HOME` is set). Which file in it is the sign-in follows agy's
own rule: `.gemini/antigravity-cli/antigravity-oauth-token-unified` while the
0-byte marker `.gemini/antigravity-unified-session` exists, else
`.gemini/antigravity-cli/antigravity-oauth-token`
(`orchestrator/src/orchestrator/agents/agy_backend.py::agy_signin`). Until the
file that rule names exists the arm skips as `no_credentials`; a marker alone is
not a sign-in. The evidence is in
[plans/antigravity-harness-probe-2026-12.md](plans/antigravity-harness-probe-2026-12.md)
(a) and (a2).

- **Provision** (browser OAuth, so only Leo can do it):
  `HOME=~/.config/orchestrator/antigravity DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent agy login --no-browser`.
  The session bus must be unreachable. Unsetting the variable is NOT enough:
  agy 1.6.1 then dials `/run/user/<uid>/bus`, copies the token into the
  desktop keyring, and from then on every `agy` on the host is signed in,
  whatever its `HOME` (probe note (a2)). The arm's own child env pins the same
  unreachable address for the same reason.
- **Check**, in the same env: `agy login --status` exits 0 (signed in), agy
  logs `Failed to load stored token from keyring, falling back to file`, and
  the token file the marker rule names is present. `agy usage` reads the plan's
  `gemini-weekly` and `gemini-5h` quota without a model call.
- **A token that leaked into the keyring** (a login with the bus reachable)
  signs in every `agy` on the host. Remove the item ("Password for
  'antigravity-unified' on 'gemini'" on 1.6.1, `'antigravity'` on 1.6.0) by
  its D-Bus object path:
  `busctl --user call org.freedesktop.secrets <item path> org.freedesktop.Secret.Item Delete`.
  Never use `agy logout` for this: it may revoke the token server-side.
- **Renewal**: re-run the login when `agy login --status` turns rc 1. No
  orchestrator restart is needed: the arm reads the file at every run, and agy
  refreshes an expired access token from the copy itself.
- **Never run `agy logout` against T3's profile.** It holds Leo's interactive
  sign-in, and the orchestrator's sign-in is kept separate from it on purpose.

---

## 8. Fleet redeploy & watchdog

**Cadence: 72 hours (Leo, 2026-10-19).** The merge-landed coordinator's
window is 72h (`orchestrator_restart_min_interval_secs: 259200`), not the
8h it was: at 8h every boundary's drained restart cancelled all in-flight
workflows. On this host the watchdog's staleness tier is also 72h, through
the drop-in `orchestrator-watchdog.service.d/72h-restart-cadence.conf`
(the committed unit still says 24h). When landed code must go live sooner,
file an explicit deploy task (`task_kind='deterministic'`, `before_done`
`scripts/restart-all-orchestrators.sh --drain --lease-wait 14400`, as tasks
2776/5049/7175 do without the wait) rather than waiting for the window.
`--lease-wait` makes a deliberate deploy wait for a sweep that is already
running instead of failing with 75; it is capped at the tier's lease max-age,
`python3 -m shared.fleet_coordination lease max-age --tier orchestrator-fleet`. Where the text below gives the
orchestrator fleet's window as 8h, read 72h; fused-memory's own window is
still 8h.

When landed code or a setting needs only one orchestrator live, for example
a setting switched on in one project's config, the deploy task passes
`--drain --only orchestrator-<project>.service` instead (tasks 13006–13009
do). That unit gets the same merge drain and fresh-start verification, and
the run takes the orchestrator-fleet sweep lock (pass `--lease-wait SECS` here
too), but it does NOT stamp the fleet-deploy clock,
so the other orchestrators still redeploy on the 72h cadence. A UNIT that is
not a running orchestrator unit exits 2 and restarts nothing.

Three restart mechanisms act on the orchestrator fleet. They're
deliberately kept orthogonal — don't conflate them when debugging a
restart:

- **Liveness = brokenness.** The fleet tier's liveness row
  (`scripts/orchestrator-watchdog.py::FLEET_TIER`, run by
  `scripts/_supervision.py`'s liveness pass) walks the service of **every
  installed `orchestrator-*.socket` unit**, so a new project's orchestrator
  is supervised once its socket is installed and enabled, with no watchdog
  edit. A unit that is not enabled is skipped (`skipped-disabled`), since
  disabling it is explicit operator intent. A tick whose enumeration finds
  no socket journals one WARNING naming the glob (`orchestrator-fleet: no installed socket matches
  orchestrator-*.socket, ...`), since that is also how a failed
  `list-unit-files` arrives. Each unit is probed on its socket's port and revived on the first
  dead tick (streak 1) on either of two signals: the port is not listening,
  or the port listens but the unit's ActiveState is `inactive` or `failed`
  (`scripts/_supervision.py::DEAD_ACTIVE_STATES`). The second signal exists
  because under systemd socket activation each unit's escalation port is
  held by its own `.socket` unit, so it can keep reading LISTEN across a
  dead service. A transitional state (`activating`/`deactivating`/`reloading`)
  is never treated as dead, since a unit mid-restart can take up to 90s to
  settle. Neither signal sees a hung service behind a held socket: the
  socket keeps the port listening and the service stays `active`, so it
  reads healthy. A third signal catches that case: a fleet heartbeat older
  than 900 s on 3 consecutive checks (see "Wedged orchestrator" below). A revive is
  `scripts/_systemd.py::Systemd.revive`: `reset-failed`
  (targeting the unit AND, when systemd reports it loaded, its `.socket`
  sibling) then `restart --no-block`, never `systemctl stop`, so a revive
  never closes a socket-activated unit's listening socket out from under an
  open MCP connection. Revives are capped to one per unit per
  `ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS` (900s), and the one cap covers
  all three signals. Its clock is each unit's `UnitState.last_revive` in the fleet
  tier's state file (`SUPERVISION_STATE['orchestrator-fleet']`,
  `data/orchestrator/watchdog-orchestrator-fleet.json`, override
  `ORCH_WATCHDOG_STATE`). A unit whose socket is uninstalled keeps its entry
  there until every window the row reads it over has passed (1800s at the
  defaults), and the next tick whose enumeration finds any socket then drops
  it. Liveness is not gated by any fleet-wide clock and
  never stamps one. A single unit's revive is not a fleet deploy. A unit
  in `Result=start-limit-hit` is **not** revived: no `reset-failed`, no
  restart. It stays down with its crash-loop page open (see "Crash loop"
  below). The cap is sized so a unit that dies again straight after each
  revive is revived at most four times an hour, not once per 60s tick, while
  a genuinely dead unit still waits at most 15 minutes after an earlier
  revive. This cap and the start-limit-hit hold belong to the fleet row:
  `fused-memory.service` is its own tier row, with a streak-gated,
  rate-capped liveness policy since task 3764. See
  [fused-memory liveness revive](#fused-memory-liveness-revive) below.
- **Staleness = a scheduled fleet deploy.** The watchdog's staleness pass
  is the backstop: *intended* to cap the fleet at one redeploy per 72 hours
  (`orchestrator_restart_min_interval_secs`, default 259200) via a shared
  clock file (`data/orchestrator/last_redeploy_orchestrator.json`) — see
  the correction below for why that cap does not currently hold,
  delegating the actual restart to
  `scripts/restart-all-orchestrators.sh --drain` — a two-stage drain (task
  5371, see [Reading a drain](#reading-a-drain)) that, for every unit but
  dark-factory at once from sweep start (task 7314), halts that unit's merge
  admission and holds its restart while one of its merge verifies is in
  flight on any host, until it ends or passes its own deadline (a per-unit
  cap and a sweep-wide ceiling bound the wait); restarts run at most
  `ORCH_RESTART_CONCURRENCY` (default 2) at a time, and dark-factory is gated
  and restarted last. Units still on pre-5371 code, and units that refuse the request, keep
  the legacy merge-idle gate: defer while busy, then force-restart after
  `ORCH_RESTART_FORCE_FIRE_AFTER_SECS` (10 minutes, the settled default of
  that legacy gate; it was 75 minutes until 2026-08-26, and the script's
  sweep-wide verify ceiling is derived counting it). The script stamps the clock only
  once the restart is fully verified (the script exits 0). Note this env
  knob is a *different* setting from the coordinator's
  `orchestrator_restart_force_fire_after_secs` config field below, despite
  the near-identical name — one bounds a per-unit drain wait inside the
  script, the other bounds how long the coordinator stays pending before
  it force-fires. Separately, the backstop holds a 30-minute head start
  AFTER the 8h window opens before it will act, so the event-driven
  coordinator gets first refusal at each boundary (task 4754). Neither
  force-fire setting above is that head start.

  The pass is the fleet tier's staleness row
  (`scripts/orchestrator-watchdog.py::FLEET_TIER`), run by
  `scripts/_supervision.py::staleness_pass` in this order. First, every
  tick and before any clock gate, the lease-overrun page
  (`orchestrator-fleet-lease-overrun`, critical, `infra_issue`, at most
  hourly, its spacing recorded in the tier's state file). Then the min
  interval on the fleet clock, the head start, the module-removal waiver
  below, the held lease, and the newest watched commit with its grace. Then,
  for each installed socket's service that is running, the enabled gate, the
  startup grace, and whether its `ExecMainStartTimestamp` predates that
  commit. Last, a re-check of the min interval and the lease immediately
  before one `--drain` delegation, registered as
  `orch-fleet-staleness-redeploy.service`. The watchdog's own unit has no
  socket, so it is never walked. Hold lines are journaled at most once per
  `SKIP_LOG_INTERVAL_SECS` (1800s) per gate, bucketed through the tier's
  state file. A lease skip journals every tick, and a delegation names the
  tier, every stale unit, its start epoch and the commit epoch.

  `scripts/orchestrator-watchdog.py --report` prints the fleet table from
  the same engine through the same host, read-only. Its rows are the running
  `orchestrator-*.service` units, then each installed socket's unit that is
  not running, which reads `not-running`. VERDICT is raw start-versus-commit
  staleness with no gate applied, and the exit code is 1 iff a running unit
  reads `stale`. The columns are START, CODE-SHA, HEARTBEAT-AGE, NEWEST
  WATCHED COMMIT, RESTARTS, LIVENESS (`unwatched` for a unit with no socket),
  VERDICT, DEPLOY-AGE, MERGE-IDLE and WOULD-DEFER.
- **Coordinator = the polite, event-driven trigger for that same deploy.**
  It fires on a clean idle window, or force-fires after
  `orchestrator_restart_force_fire_after_secs` (default 4500s / 75 min) of
  eligibility — bypassing the idle/debounce gates — but honors the same
  shared 8-hour clock. Since task 5371 it passes `--drain` too (it is still
  disabled by config until task 5020).

**Crash loop (task 8270).** On every tick the fleet row's crash-loop gate
reads `systemctl --user show -p NRestarts,Result` for every installed unit
before the enabled and startup-grace gates, because the grace window is what
hid the 2026-10-26 loop. Disabled units are sampled too. The samples are kept
in each unit's entry of the fleet tier's state file. The watchdog files one
born-at-L2 `critical` escalation, task `orchestrator-crash-loop-<unit>`
(agent role `orchestrator-watchdog`, category `infra_issue`), into
dark-factory's `data/escalations` via `escalation submit` when either holds:

- NRestarts grew by at least `ORCH_RESTART_RATE_ALARM_COUNT` (5) within
  `ORCH_RESTART_RATE_ALARM_WINDOW_SECS` (1800s);
- systemd reports `Result=start-limit-hit`.

NRestarts counts only `Restart=` restarts, and any manual start (a watchdog
revive, a sweep) resets it to 0. The growth count therefore adds the new value
whenever the counter drops, rather than taking a plain difference. At most one
page attempt is made per window per unit, whichever kind. A start-limit-hit
episode counts as paged only once `escalation submit` has succeeded, so a
failed submit of either kind retries at window cadence until it lands. This
matters because one fault can do both at once: an import error under
`escalation/` or a broken workspace venv can crash-loop the orchestrators and
break the submit. The unit stays down meanwhile, so the retry is the only
path to a page. Once a start-limit-hit page has landed, no further one is
filed until the unit leaves start-limit-hit. To find the cause, read
`journalctl --user -u <unit>`, then the project's runs.db `exit_reason` /
`startup_completed_at` columns (startup-hardening task γ). Once the cause is fixed, restore the unit with
`systemctl --user reset-failed <unit> && systemctl --user start <unit>`.
The installed sockets are the detector's unit set; the `--report` RESTARTS
column covers every running orchestrator unit. Code: the engine's crash-loop
gate in `scripts/_supervision.py`, which calls
`scripts/_watchdog_crash_loop.py::observe_unit` and pages through
`Host.file_page`; the NRestarts/Result parser is
`scripts/_watchdog_crash_loop.py::restart_status`.

Env knobs for the crash-loop detector and the orchestrator revive cap. All
are read with a fallback, so a typo'd value cannot crash the oneshot watchdog:

| var | default | meaning of `<=0` |
|---|---|---|
| `ORCH_RESTART_RATE_ALARM_COUNT` | `5` | **Clamped to >=1.** `0` would page every unit on zero growth. |
| `ORCH_RESTART_RATE_ALARM_WINDOW_SECS` | `1800` | **Clamped to >=1.** Also the one-page-per-unit dedup window. |
| `ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS` | `900` | Disables the per-unit revive cap. 1800 or more falls back to `900`: see "Storm ceilings". |
| `ORCH_CRASH_LOOP_QUEUE_DIR` | `data/escalations` | Path override for the queue pages are filed into (not a duration). |
| `ORCH_WATCHDOG_UV_BIN` | `/home/leo/.local/bin/uv` | The uv that runs `escalation submit`. Absolute, because the watchdog unit sets no PATH. |

The samples and the revive clocks both live in the fleet tier's state file.
The first tick after the deploy that moved them there started that file from
empty state, so `data/orchestrator/watchdog-restart-rate.json` and
`data/orchestrator/liveness-restart/` are no longer read.

**Wedged orchestrator (stale heartbeat, task 9854).** An orchestrator whose
event loop has stopped keeps its socket's port listening and stays
`ActiveState=active`, so both probe signals read it healthy. The third
signal is its fleet heartbeat.
`orchestrator/src/orchestrator/harness.py::Harness._write_merge_heartbeat`
writes `data/fleet/<unit>.json` (override `ORCH_FLEET_DIR`) from the event
loop every `merge_heartbeat_interval_secs` (15 s), so a stopped loop stops
refreshing it. After a healthy probe, the fleet row's wedge signal
(`scripts/_supervision.py::HeartbeatProbe`, 900 s, streak 3) reads the
heartbeat's `ts_epoch`. It counts the age from the later of that stamp and
the unit's instance start (`ExecMainStartTimestampMonotonic`), so a stamp
left by the previous instance never counts against a new one. A check is
stale when the age exceeds 900 s. Stale checks count on their own heartbeat
streak, apart from the dead-unit streak, and advancing either zeroes the
other. The third consecutive stale check, about 17 minutes after the loop
stopped, takes the dead unit's tail: the storm ceiling below, the 900 s
revive cap, then `Systemd.revive`. Each stale check below the streak
journals `orchestrator-fleet: <unit> streak-pending at gate heartbeat:
heartbeat <n>s old, older than the 900s threshold, heartbeat streak 1/3; not
reviving yet`, and the revive line is at gate `heartbeat`. A revive consumes
both streaks.

A missing or unreadable heartbeat file is never stale. The unit is read as
not wedged, and one WARNING per unit per `SKIP_LOG_INTERVAL_SECS` (1800 s)
says so: `<unit> has no readable heartbeat file under data/fleet
(ORCH_FLEET_DIR overrides), so the wedge signal cannot judge it`. `--report`
shows it as `absent` in HEARTBEAT-AGE. A WARNING that keeps recurring for one
unit means its producer is not writing, not that the unit is healthy.

Each wedge restart files one escalation, task
`orchestrator-liveness-heartbeat-<unit>` (`critical`, `infra_issue`, agent
role `orchestrator-watchdog`). It is filed from inside the revive, so a
restart that raises or times out still files it. There is no once-per-window
spacing: the revive cap and the storm ceiling already bound how often it
fires. The watchdog journals `wedge escalation <task> filed` or `NOT filed
(<why>)`, and a failed filing never undoes the restart. The escalation names
the heartbeat age, the threshold, the restart's outcome and the journal
window around the stall:

    journalctl --user -u <unit> --since @<last sign of life - 60> --until @<restart epoch>

In that window, read the `loop_stall: event loop blocked for <n>s so far;
loop thread stack:` lines (`shared/src/shared/loop_stall.py`): their stack
shows where the loop was stuck. A wedge restart is a hard kill. The wedged
loop cannot run its SIGTERM handler, so systemd SIGKILLs the unit once
`TimeoutStopSec=90` expires, and its in-flight merge verifies and agent
sessions die with it.

If that window holds no `loop_stall` line, the loop was not wedged and the
restart was graceful. The producer is fail-open and writes through
`asyncio.to_thread`, so a failing write or a saturated default executor stops
refreshing the stamp while the loop keeps running. Look for `merge heartbeat
write failed` in the unit's journal. If every unit escalated together,
suspect the shared `data/fleet` write path (`ORCH_FLEET_DIR` overrides it),
such as a full disk or an unwritable directory, which stales every unit at
once and restarts each of them up to its ceiling.

The 900 s threshold sits above the longest legitimate loop stall measured:
635.7 s on `orchestrator-reify.service` (its loop-stall log, 2026-10-29 to
2026-11-01, about ten stalls of 120 s or more a day). That stall's stack was
the merge-verify progress probe's directory walk,
`orchestrator/src/orchestrator/merge_lane/liveness.py::newest_content_mtime`,
running on the event loop; the measurement is task 9492's. Task 13150 moved
that walk off the loop (merged 2026-12-09), and task 9492 then took its seed
walk off each verify's start path. The threshold was sized against the
measurement taken before those fixes and has not been re-measured since.

**Storm ceilings (S24 ε).** Each liveness row counts its revives of one unit
in a storm escape (`scripts/_supervision.py::StormEscape`). When a revive is
due and the window already holds 3 revives of that unit, an episode opens and
pages once. The page's detail states the evidence behind that due revive:
the dead verdict or the stale heartbeat, with its streak. A page is attempted
at most once per window per unit, and the episode closes at the unit's first
healthy check.

A ceiling can open only while its window still holds the first of its 3
revives, and the revive cap spaces revives at least its interval apart. So
two cap intervals must fit inside the window: a revive cap of 1800 s or more
would keep the fleet ceiling from ever opening, and one of 10800 s or more
fm's. `scripts/_supervision.py::LivenessPolicy` refuses that pairing, and
`ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS` or
`FM_LIVENESS_RESTART_MIN_INTERVAL_SECS` set that wide falls back to its
default, with a WARNING naming both values on every tick.

- `orchestrator-liveness-ceiling` (fleet row; 3 revives inside 3600 s;
  `critical`, `infra_issue`, role `orchestrator-watchdog`; the summary names
  the unit). The watchdog **stops reviving that unit** until a healthy check
  closes the episode. Each failing or stale check meanwhile journals
  `escape-open at gate storm-escape` and does nothing else. Restarting has
  not helped three times in an hour, so the cause needs a human: read
  `journalctl --user -u <unit>` and the unit's
  `orchestrator-liveness-heartbeat-<unit>` escalations, fix the cause, then
  `systemctl --user restart <unit>`. The first healthy check after that
  closes the episode and revives resume.
- `fused-memory-liveness-ceiling` (fm row; 3 revives inside 21600 s, the
  same identity otherwise). Revives **continue** under fm's 3600 s cap,
  because one shared server is never left down. fm being revived about hourly
  for hours means the revives are not fixing it: read `journalctl --user -u
  fused-memory.service` around them for the cause (a wedged loop, a crash
  loop) and see [fused-memory liveness revive](#fused-memory-liveness-revive).

**Module-removal fast path (task 7198).** A watched commit that deletes or
renames a `.py` module under `orchestrator/src`, `escalation/src` or
`shared/src` (the src trees of
`shared/src/shared/fleet_coordination.py::WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET]`,
the same row the orchestrator staleness pass diffs, which since S24 zeta also
carries `shared/src/` and the root `uv.lock`) arms a `ModuleNotFoundError` in every running orchestrator that
started before it and imports it lazily (the 2026-10-17 `merge_disposition`
incident, task 7098). Once `ORCH_MODULE_REMOVAL_GRACE_SECS` (default 600s) has
passed since the first such commit landed on main after the oldest running,
enabled orchestrator unit started, the staleness backstop waives its
min-interval, head start and commit grace and delegates the same
`restart-all-orchestrators.sh --drain` sweep. The anchor is that unit's start,
not the deploy clock: the clock is stamped when a sweep finishes, so a removal
landing mid-sweep would predate it while units restarted earlier still run the
old callers. The probe runs only on a tick a clock gate holds, and at the
pre-delegation re-check a held min interval is crossed only while a fresh
probe still finds the removal due. A held fleet lease still blocks it, and a
failed probe logs a WARNING, bucketed once per `SKIP_LOG_INTERVAL_SECS`
through the tier's state file, and waives nothing. Turning a module
into a package (`foo.py` to `foo/__init__.py`) also reads as a removal and
costs one early redeploy. Journal signature: an `orchestrator-fleet:
staleness delegated:` line that says `the module-removal waiver crossed the
clock gates` and names the removed paths. Code: the RemovalWaiver gate in
`scripts/_supervision.py`, probing through
`scripts/_watchdog_host.py::WatchdogHost.removed_modules_since`; the git probe
is `scripts/_watched_module_removals.py::removals_since`.

**Startup residency (task 7098).** The fast path bounds how long a unit runs
old code; a separate gate keeps the merge path, and every other path, from
hitting `ModuleNotFoundError` inside that window. Every first-party import
that a module loaded at startup makes inside a function must name a module the
startup import (`orchestrator/src/orchestrator/deployed_sha.py::RUN_STARTUP_MODULE`)
already loaded, so a running orchestrator never reads first-party source from
disk again. The enforcing drill is
`orchestrator/tests/test_deleted_module_drill.py`: it simulates deleting every
not-yet-loaded first-party module and runs each deferred import. A red drill
is fixed by hoisting the import to module level, or by making the startup
import load the module. Dynamic `importlib.import_module` calls, and lazy
package loads triggered by attribute access after a module-level
`import shared`, are not exercised.

Both staleness and the coordinator invoke the same
`restart-all-orchestrators.sh` chokepoint, so **clock-stamping** is defined
once: the script is the sole on-disk writer of the shared clock, and only on
its all-units-verified-fresh exit-0 path.

**What a clock file contains.** The stamp is
`{ts, iso, source, pytest_session}`. `ts` (integer epoch) is the only field
any reader extracts; `iso` is the same instant rendered for a human. The two
provenance fields are for triage:

- `source` — which writer stamped it, `restart-all-orchestrators.sh` or
  `orchestrator-watchdog.py`, or `orchestrator.service_restart:fused-memory`
  for the fused-memory on-merge clock, which the coordinator stamps on each
  fire (see [fused-memory on-merge restart](#fused-memory-on-merge-restart)).
- `pytest_session` — empty for every genuine deploy. It is non-empty ONLY
  when a pytest session was an ancestor of the write, i.e. a test suite
  falsified a real clock. A non-empty value in a clock file on this machine
  means the 8h staleness backstop was disarmed by a test, not by a deploy.

**Triage: a deploy-clock message in a verify or merge-lane run.** A
`DeployClockRedeployWarning` means a real redeploy stamped a protected clock
while that run was in flight — the branch is not at fault and no action is
needed. A run that still ERRORs at teardown with `falsified a REAL deploy
clock` is either a genuine test-side falsification or an unattributable
(provenance-free) write; the message's `Attribution:` line names which.
`df_pytest_isolation.py::deploy_clock_change_report` is the authority on both
verdicts and on why the two are told apart the way they are.

**Drain behavior is NOT defined once, and the two tiers CAN both redeploy
inside one 8-hour window.** Two corrections measured 2026-08-24/25:

- Historical, fixed by task 5371: only the staleness backstop passed
  `--drain`. The coordinator invoked the script with no arguments
  (`script_args=[]`), so it restarted a mid-merge unit with no drain gate at
  all (the transient units' command lines showed it:
  `orch-fleet-staleness-redeploy.service` carried `--drain`,
  `orch-selfrestart-on-merge-N.service` did not). Both tiers now pass it, from
  one definition in
  `orchestrator/src/orchestrator/harness.py::Harness._build_orchestrator_restart_coordinator`.
- Because the clock is stamped only when a sweep *completes*, a long sweep
  leaves the clock reading the previous deploy for its whole duration, and any
  other tier's min-interval check then legitimately passes. At the time (before
  5371's verify-aware drain), with one unit stuck
  reporting `merge_idle:false`, sweeps ran ~81 minutes and the fleet was
  redeployed twice per window — dark_factory runs of 1.26h / 0.92h / 1.33h.
  Task **4754** has since landed the head-start half: both staleness tiers now
  hold their 30-minute head start until *after* their own min-interval
  expires, so the backstop no longer wins the boundary race purely on poll
  cadence.
- Task **4755** landed the other half — an **in-flight lease**, the state the
  clock structurally cannot carry — and S24 gamma (task 9754) put it under a
  kernel lock. The lease is one file keyed by tier,
  `data/orchestrator/fleet_redeploy_lease.json` (`ORCH_FLEET_LEASE`). Each
  restart script — `restart-all-orchestrators.sh` for `orchestrator-fleet`,
  `restart-fused-memory.sh` for `fused-memory` — holds an exclusive flock on
  its tier's sweep lock (`python3 -m shared.fleet_coordination path sweep-lock
  --tier T`) for its whole life, and the kernel frees it on any exit, SIGKILL
  included. A second sweep of the same tier exits **75** (`EX_TEMPFAIL`) before
  any drain request, naming the holder's pid, units and age; the other tier is
  never refused. A broken lease CLI exits **70** (`EX_SOFTWARE`) having
  written nothing. Readers judge "in flight" by the same lock: the staleness
  backstops and the merge-landed coordinators of each tier stand down while
  their tier's lock is held, and the liveness probe skips only the units in
  the holder's `current_units`, so a genuinely wedged *other* unit is still
  revived immediately. Past the tier's max-age
  (`shared/src/shared/fleet_coordination.py::LEASE_MAX_AGE_SECS`: 14400 s
  orchestrator-fleet, 7800 s fused-memory, which covers the 7200 s drain
  bound plus the 60 s escalation submit, the 90 s stop and the 30 s health
  wait) a held sweep reads `overrun` and stays in flight. Each tier's staleness
  pass then pages `<tier>-lease-overrun` (`orchestrator-fleet-lease-overrun`,
  `fused-memory-lease-overrun`; critical,
  `infra_issue`, role `orchestrator-watchdog`, naming the holder) at most once
  an hour, and redeploys nothing while the sweep holds. If its state file
  cannot be written after a page, one line says the page spacing is unarmed,
  because the next tick could page again at once.
  A `--drain` sweep is kept inside the max-age by the sweep-wide verify-wait
  ceiling, `scripts/restart-all-orchestrators.sh::DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS`.
  So "one deploy per 8h" is now the normal case rather than merely the intent,
  but read the clock file's timestamp and the two `FLEET-LEASE:` lines (one per
  tier, from `--report`) rather than assuming it.

### Reading a drain

`--drain` (task 5371) runs in two stages per unit. Since task 7314 both
stages run concurrently, from sweep start, for every unit but dark-factory
(`SELF_UNIT`), each in its own background gate job; a unit is restarted as
soon as its own gate clears and a restart slot is free. At most
`ORCH_RESTART_CONCURRENCY` restarts (default 2; every sweep, plain or
`--drain`) run at once, because each restart runs crash recovery, warm-lane
prewarm and a first scheduler tick; a value that is not a whole number from 1
to 999 refuses the sweep with exit 2. dark-factory is gated and restarted
only after every other unit has completed, so its lane keeps admitting merges
while another unit is awaited (task 7297: on 2026-10-20 dark-factory sat with
its lane halted for 2 h 13 m while the sweep awaited reify). **Stage A**: the
script writes
`data/fleet/<unit>.drain.json`. The unit's 15 s merge-heartbeat service
honours the request only for its own systemd `INVOCATION_ID`, a live sweep
pid, and an age within the orchestrator-fleet lease max-age
(`shared/src/shared/fleet_coordination.py::LEASE_MAX_AGE_SECS`, printed by
`python3 -m shared.fleet_coordination lease max-age --tier orchestrator-fleet`,
overridden by `ORCH_FLEET_LEASE_MAX_AGE_SECS`); it then
halts merge *admission* (no new merges or verify dispatches) without aborting
in-flight verifies. dark-factory keeps admitting merges until every other
unit is done. **Stage B**: the script classifies the heartbeat
(`scripts/drain_check.py::classify`) as one of

- `idle` — acknowledged, halted, nothing in flight: restart.
- `verifying` — a merge verify is inside its own deadline: wait, with no busy
  grace, until it finishes, goes `overdue`, or the per-unit cap
  `ORCH_DRAIN_VERIFY_MAX_WAIT_SECS` (counted from this unit's own request)
  expires, or the sweep-wide ceiling `ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS`
  (counted from sweep start) is spent, whichever comes first. Each unit whose
  gate finds the ceiling spent prints its own line,
  `sweep-wide drain verify-wait ceiling of …s spent after …s, at <unit>;
  <unit> is restarted at its first acknowledged poll`. A unit whose gate opens
  after that (dark-factory, typically) still gets its drain request, so its
  lane halts until its restart, and is restarted as soon as it acknowledges:
  at once if `verifying`, instead of awaited.
- `overdue` — every in-flight verify is past its own command timeout: restart
  at once.
- `busy` / `refused` — not acknowledged yet, or the unit declined the request:
  the legacy merge-idle gate with the 600 s force-fire. A fresh request is
  usually still unacknowledged at the first poll, so a `deferring restart …
  mid-merge` line followed one poll later by `awaiting` or `resuming` is
  normal. A unit still on pre-5371 code never acknowledges, so it stays on
  this gate.
- `stale` / `absent` — the unchanged unknown-grace handling.

When `ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS` is unset, the sweep derives the
ceiling at sweep start from the number of units it is restarting and the
orchestrator-fleet lease max-age, and prints `sweep-wide drain verify-wait
ceiling: <C>s, derived for <N> unit(s) restarted at most <K> at a time under
the <L>s orchestrator-fleet lease`. Adding an orchestrator unit can therefore
lower the ceiling, and a higher `ORCH_RESTART_CONCURRENCY` raises it. A set value
above the derived one still governs, but prints a `WARNING:` line naming the
knob, its value and the derived value, because that sweep can outlast its
lease. The arithmetic lives at the knob's assignment in
`scripts/restart-all-orchestrators.sh`. Under `--drain`, any numeric drain knob
(the script's `DRAIN_WHOLE_SECONDS_KNOBS` names them) that is set but is not a
whole number of seconds refuses the sweep. The sweep
exits 2 with an `ERROR:` line naming the knob, before anything is locked or
written. Leading zeros, signs and fractions are refused too.

The **first** sweep after this lands still runs against old-code units, so the
first drained restart where the new behaviour applies is the second one.

The halt only ever protected the unit being restarted: `classify` reads that
unit's own `verifies_in_flight`, and a restart kills only that unit's
verifies. No unit's restart waits on another unit's verify on a shared host
(the laptop), before task 7297 or since. In a unit's journal, `Merge
admission halted: fleet restart drain requested_ts=…` comes shortly before its
own `Stopping` line, and its `fleet_drain` event's `waited_secs` covers only
its own wait, which no longer grows with the unit's position in the sweep.
While gates run, `--report`'s `FLEET-LEASE:` line lists every unit in flight
(from its gate entry to the end of its restart), not one unit. If the sweep
itself is SIGKILLed, each gate job notices at its next poll, removes its own
request and stops; it never restarts anything.

**Where to read it:**

- The unit's heartbeat (`data/fleet/<unit>.json`) carries `drain`
  (`null`, or `requested_ts` / `admission_halted` / `refused`) and
  `verifies_in_flight` (task, host, kind, start and deadline per verify).
- `get_merge_queue` shows the halt under `restart_drain`
  (`admission_halted`, `admission_halt_reason`, `verifies_in_flight`).
- `get_merge_halt_status` reports a drain as `halted: true` with
  `lane_halted: false` and `admission_halt` set to `{holder, since_ts,
  reason}` (task 6451). `holder` names the sweep's pid, the unit and the
  invocation it targets; `since_ts` (epoch seconds) is when admission stopped,
  kept while the heartbeat re-asserts the halt. `unhalt_merge_queue` names the
  admission halt in its answer and never lifts it: the next heartbeat pass
  would re-assert it. It lifts only as described below.
- One `fleet_drain` event is emitted per honoured request, with outcome
  `drained` (nothing was in flight at restart), `verifies_killed` (SIGTERM
  arrived with verifies still in flight) or `abandoned` (the request went away
  without a restart, e.g. the sweep died).

**A stranded halt is bounded, not impossible.** The request is re-evaluated
on every heartbeat pass and honoured only while the `sweep_pid` recorded IN
the request file is alive and the request is younger than
orchestrator-fleet lease max-age (4 h; see above). Once the sweep dies, the next
pass lifts the halt within about 15 s — unless the dead sweep's pid has been
reused by another process, which reads as alive and keeps the halt until the
age bound. If `restart_drain.admission_halted` stays true (equally,
`get_merge_halt_status` keeps reporting a non-null `admission_halt`, whose
`holder` names the sweep pid and whose `since_ts` says how long it has held)
while no sweep is running (`--report`'s `FLEET-LEASE:` line shows none, and no
`restart-all-orchestrators.sh` process exists), remove
`data/fleet/<unit>.drain.json`: the next pass resumes admission. The
`--report` MERGE-IDLE columns are unchanged: the watchdog classifies without a
drain request.

### Reading a staleness redeploy's registration

Both staleness redeploys — fleet and fused-memory — are fired as named
transient units via `systemd-run`, and since task 4131 the watchdog reports
what became of that registration. Before it, the outcome was discarded
entirely, so a persistently failing registration was invisible: the journal
looked identical whether the redeploy had been submitted or had never
started. (This covers the STALENESS redeploy only — the liveness revive below
is a different mechanism on a different clock and does not go through here.)

**The exit code is not the discriminator, and that is the whole point.**
Measured: `systemd-run --user --collect --no-block --unit=X` exits 1 for a
name collision, 1 for an unrecognised option and 1 for a missing executable
alike. So on any non-zero exit the watchdog asks systemd whether that
transient unit is currently active, and reports one of two lines:

- **`<unit> is already in flight; this tick's registration is a no-op`** — the
  previous redeploy is still running and the fixed unit name did its job as an
  overlap guard. **No action.** This is expected rather than exceptional: a
  redeploy routinely outlives the 60s tick — the fm staleness redeploy's
  `restart-fused-memory.sh --drain` alone can hold up to the 7,200 s drain
  bound ([fused-memory drain restart](#fused-memory-drain-restart---drain)),
  and fleet sweeps of ~81 minutes are on record above. The next tick retries.
- **`WARNING: systemd-run --user --collect --no-block … --unit=<unit> … failed
  (rc=<N>, failure=None: <stderr>)`** — the unit is not running and the
  submission did not take. **Actionable**: the line carries systemd-run's full
  argv and its own captured stderr, so it names the actual reason rather than
  leaving you a bare number.

A probe that cannot answer (missing `systemctl`, a timeout) is reported as a
failure, never quietly as a collision — an unclassifiable registration is the
loud case by design.

Classification lives in `scripts/_systemd.py::Systemd.register_transient`;
the state probe is `scripts/_systemd.py::Systemd.is_in_flight`. The journal
lines are the staleness pass's delegation lines, written by
`scripts/_supervision.py::staleness_pass`.

### Socket activation (MCP ports survive restarts)

Every MCP port an interactive Claude session talks to is owned by a systemd
socket unit, so it stays bound while its service restarts: clients connecting
mid-restart wait in the kernel backlog and are served by the new process.

| Socket unit | Ports | Service |
|---|---|---|
| `fused-memory.socket` | `127.0.0.1:8002` (MCP), `127.0.0.1:8103` (recon escalation queue) | `fused-memory.service` |
| `orchestrator-<project>.socket` | that project's `escalation.port` (8100–8108) | `orchestrator-<project>.service` |

fused-memory binds its third port, the recon-report port 8003
(`server.recon_report_port`), itself, on `server.host`, which is loopback too.

The servers adopt the socket via
`shared/src/shared/systemd_listeners.py::take_systemd_listeners`; without
socket activation they bind the port themselves, as before. The units are
committed as `scripts/<unit>.socket.template` — only because `.socket` is not
in the lock-charter extension allowlist; they have no placeholders — and
installed as `<unit>.socket` by `scripts/setup-host.sh` (fused-memory in
section 4, orchestrators in section 5, both parity-gated).

Why: Claude Code's HTTP MCP client (≥2.1.280) treats refused connections as
terminal, retries 5 times over ~15s, then withdraws the server's tools until
a manual `/mcp`. A fused-memory restart kept 8002 closed 41–63s (~9/day), an
orchestrator restart its escalation port 6–97s. Measured 2026-09-25 on
2.1.282 with a 45s restart: without the socket the client gave up at +16s;
with it, one connection reset and nothing else, and tool calls kept working.

**Stopping still stops.** Each service's `ExecStopPost`
(`scripts/stop-socket-unless-restarting.sh`) stops its socket when the service
has a `stop` job, so the port closes and no later connection — the
dashboard polls every escalation port every ~3s — can start a stopped or
disabled service again. A `restart` job, or a crash awaiting auto-restart,
keeps the socket bound. `Also=` in each service's `[Install]` makes
`enable`/`disable` cover its socket.

| Command | Effect |
|---|---|
| `systemctl --user restart <service>` | Restarts the process; the port never closes. |
| `systemctl --user stop <service>` / `disable --now <service>` | Stops the process **and** its socket; the port closes. |
| a crash under `Restart=on-failure` | The port stays bound; clients queue until the automatic restart. |

The watchdog revives with `reset-failed` + `restart --no-block` (never
`stop`, which would close the port), and treats an enabled unit whose port
listens but whose `ActiveState` is `inactive`/`failed` as dead — under socket
activation a listening port no longer proves the process is alive. The
revive's `reset-failed` names the `.socket` only when its `LoadState` is
`loaded`, because `reset-failed` exits 1 for a socket that is not installed.
So a host without a unit's socket still revives it cleanly, closing on
`<unit> restart issued` (`scripts/_systemd.py::Systemd.revive`).

Migrating a host: run `scripts/setup-host.sh`, or install the units by hand
and `systemctl --user daemon-reload` + `enable` the sockets. The next
`systemctl --user restart` of each service completes the switch — systemd
orders the old process's stop before the socket's start, so the socket binds
the port the old process just released.

Changing the ports of a socket that is already listening (adding or moving a
`ListenStream=`) is different. The running service still holds the old
listener, so the socket cannot rebind until the process exits, and a combined
`systemctl --user restart <x>.socket <service>` is refused (`Socket service
<service> already active, refusing`). Run `systemctl --user stop <service>`
(its stop hook stops the socket too), then
`systemctl --user start <x>.socket <service>` — what `scripts/setup-host.sh`
section 4 does for fused-memory. The port is closed for that stop, so
connected sessions may drop once. Every fused-memory restart through
`scripts/restart-fused-memory.sh` holds the fused-memory sweep lock, so a
second one, by hand or the staleness redeploy, exits 75 unless it passes
`--lease-wait SECS`.

For fused-memory, `scripts/restart-fused-memory.sh --rebind-socket` is the
procedure: it installs the committed `scripts/fused-memory.socket.template`
and runs that stop then start. It exits 75 during any fused-memory sweep,
before the gate, the socket install or any restart, exits 1 if `/health` never
answers, and otherwise exits with `scripts/check_network_exposure.py`'s
status. The script's header gives the exact sequence and how the mode
composes with `--now` and `--drain`.

### Network exposure check

`scripts/check_network_exposure.py` checks that every factory port is
reachable on loopback only, by real TCP connects; it reads no firewall rules
(contract: `plans/mcp-network-exposure-prd.md` §3). It probes the ports of the
active `fused-memory.socket` and `orchestrator-*.socket` units, the compose
publishes and the recon-report port, on every address `ip -j addr` lists
outside scope `host` and on `127.0.0.1`. `scripts/setup-host.sh` §11 runs it.

One loopback refusal is not a failure. fused-memory starts without the compose
services in the script's `OPTIONAL_COMPOSE_SERVICES` (today `embedder`, whose
`ExecStartPre` in `scripts/fused-memory.service.template` is `-`-prefixed), so
on a host that has never created such a service's container nothing is meant
to serve its port. When a port refuses on `127.0.0.1` and every owner of it is
such a service, the check asks docker, read-only, whether the service has a
container in any state: `docker container ls --all --quiet`, filtered on the
labels `com.docker.compose.project=docker` (compose's default project name,
the compose file's directory) and `com.docker.compose.service=<service>`. With
no container, the port gets an informational `[no-container]` line instead of
a failure. Once the container exists, a refusal fails again, even while the
container is stopped. Off-loopback findings and a loopback timeout are never
excused, and if docker cannot be read the refusal stays a failure.

To run it by hand (no sudo; the connects are read-only):
`python3 scripts/check_network_exposure.py [--connect-timeout SECS]`. Exit 0
means loopback only, and may carry informational `[no-container]` lines; 1
means a finding. Every line carries the `[network_exposure]` tag, and each
finding line names its kind in brackets, then the port, its owners and the
address. What each kind means and how to clear it is in the
[§10 Troubleshooting](#10-troubleshooting) row for a `Network exposure:` FAIL.

### Supervision invariants

The fused-memory tier is supervised by `scripts/_supervision.py`: one
liveness pass and one staleness pass over a frozen `TierSpec` row, run on an
injected host (`scripts/_watchdog_host.py::WatchdogHost` in production).
The orchestrator fleet's liveness and staleness run on the same passes, as the
`FLEET_TIER` row, and the dashboard watchdog runs on the liveness pass as
`scripts/dashboard-watchdog.py::DASHBOARD_TIER`. The passes keep three invariants:

- **I5 — liveness is not a deploy.** `liveness_pass` never reads or stamps a
  deploy clock and never registers a redeploy; `staleness_pass` never
  revives. Brokenness is revived at once, under the tier's own revive cap;
  scheduled deploys wait for the deploy clock.
- **I6 — nothing outlives a tick but the tier's declared state.** Between
  ticks a tier keeps only its `TierState` file (a `SUPERVISION_STATE` entry
  in `shared/src/shared/fleet_coordination.py`), the deploy clocks and the
  redeploy lease.
- **I7 — `--report` mutates nothing.** `report` calls only the host's read
  methods.

The fail directions: a tier state file that is missing reads as empty
silently; one that is corrupt or of another schema reads as empty with one
WARNING naming its path; an unreadable clock counts as outside its window; a
port probe that cannot run reads as up; a missing or unreadable fleet
heartbeat is never stale. Each fails toward not acting, except
the clock, which fails toward letting the backstop run. The dashboard's
pre-engine state body (no `schema` key) is read as its open storm-escape
episode, its revive epochs and its page epoch, and its streak is dropped; the
file becomes schema 1 at the pass's first state change.

**The journal rule.** Each actionable decision writes one line naming the
tier, the unit, the gate and the values it compared, for example
`fused-memory: fused-memory.service streak-pending at gate streak: verdict
wedged, streak 1/3; not reviving yet`. Actionable decisions are every revive,
page and error, a failing check below the streak threshold, a stale-heartbeat
check below the heartbeat streak (`orchestrator-fleet: <unit> streak-pending
at gate heartbeat: heartbeat 950s old, older than the 900s threshold,
heartbeat streak 1/3; not reviving yet`), and every skip for a lease or a
cap. Quiet outcomes are silent (`healthy`,
`skipped-disabled`, `no-commit`, `fresh`) or journaled at most once per
`SKIP_LOG_INTERVAL_SECS` (1800 s) through a last-logged epoch kept in the
tier's state (`in-grace`, `min-interval`, `head-start`, the missing-heartbeat
WARNING, and on a tick that attempts no page the fleet's start-limit-hit
hold). A healthy tick of either
tier therefore writes no line at all.

### fused-memory liveness revive

`fused-memory.service` is the `FM_TIER` row in
`scripts/orchestrator-watchdog.py`, whose liveness half is run by
`scripts/_supervision.py::liveness_pass` on the same 60s timer tick,
immediately after the fleet row's. It is **not** one of the three fleet mechanisms
above: it targets a single unit, never invokes `restart-all-orchestrators.sh`,
and never touches the shared fleet clock. Its kill decision is bounded on two
independent axes — a detection streak and a revive rate cap — described
below. Its state (streak, the instance the streak was counted against, the
last revive and the quiet-log epochs) lives in
`data/fused-memory/watchdog-fused-memory.json` (`FM_WATCHDOG_STATE`
overrides the path). The pre-engine `fm_liveness_streak.json` and
`last_liveness_restart_fused_memory.json` are no longer written: the first
tick after the engine deployed started fm from empty state, so the worst case
was one revive the old cap clock would have held.

Per tick the gates run in this order: enabled (a disabled unit is skipped
silently), the 120s `STARTUP_GRACE_SECS` window after the unit's main process
started (which also resets the streak: an instance that just started is no
evidence about the previous one), the held `fused-memory` redeploy lease's
`current_units` (a unit a drain restart is restarting is skipped, one line per
tick, for at most the restart step), the probe, the streak, the revive cap
and the revive.

**The verdict** comes from the `PortAndHttp` probe
(`scripts/_supervision.py::probe_verdict`), which classifies fm three ways: `port-down` (the port probe fails), `healthy`
(the zero-I/O `/alive` route answers within 15s), or `wedged` (the port is
up but `/alive` does not answer — the asyncio loop is hung). Under
[socket activation](#socket-activation-mcp-ports-survive-restarts)
`port-down` does **not** mean the process is gone: the probe sees
`fused-memory.socket`, which stays bound through a restart or a crash awaiting
auto-restart. It closes only on a deliberate stop or disable, or when a crash
loop exhausts the service's `StartLimitBurst`
(`scripts/fused-memory.service.template`): systemd then fails the socket with
result `service-start-limit-hit`. That second case is the
permanently-unstartable unit the revive cap below exists to bound. A dead process behind a live socket is
restarted by the next connection, and one that does not answer in time reads
as `wedged`. `/health` is deliberately not
consulted for the verdict: it awaits two sequential backing-store
round-trips, which would make a slow FalkorDB/Qdrant read as a wedge and
get the shared MCP server restarted for nothing. `/health` is still the
readiness signal, and still feeds `--report`'s separate recon-busy line.

**Layer 1 — a persisted consecutive-failure streak.** A revive requires
`FM_LIVENESS_STREAK_THRESHOLD` (default 3) *consecutive* non-healthy
verdicts: ~3 minutes of continuous non-response at the 60s cadence. A
single `healthy` verdict clears the streak outright. The count is
persisted in the tier's state file rather than held in memory because
`orchestrator-watchdog.service` is `Type=oneshot` — the process exits between
probes, so an in-memory counter could never accumulate. Two expiries restart
the count at 1: a new instance (the unit's `ExecMainStartTimestampMonotonic`
changed since the streak was counted) and a gap longer than
`FM_LIVENESS_STREAK_MAX_AGE_SECS` since the previous failing check. When the
instance cannot be read, only the gap expiry applies. The streak keeps
growing through a capped window, so the revive fires on the first tick after
the window expires. The streak is **shared across both non-healthy classes** on
purpose: on a host without `fused-memory.socket`, an fm instance dying
mid-probe can legitimately alternate `port-down`/`wedged` from tick to
tick, and per-class counters would each keep resetting, so a genuinely
broken process would reach neither threshold. Socket activation changes
what each class means (see **The verdict** above), not the case for one
shared streak.

**Layer 2 — a revive cap**, on its own clock: the last revive's epoch in the
tier's state file. That is deliberately *not* fm's deploy clock, and the separation
holds in both directions: sharing one would let a wedge revive silence the
fm staleness backstop for 8h (a merged fm change sitting undeployed
because the watchdog once revived a wedge), and conversely would let a
scheduled deploy license an immediate extra liveness kill.

**One window, `FM_LIVENESS_RESTART_MIN_INTERVAL_SECS` (3600s), for every
non-healthy class.** It is sized strictly above the 3180s (53 min)
worst-observed pathological instance lifetime, so even a wrong verdict
cannot reproduce that pathology, and it bounds watchdog-initiated fm
liveness revives to <=24/day. Lowering it was rejected, not overlooked: a
shorter window re-exposes wedges to the kill-flapping task 3764 removed.

READ THAT FIGURE CORRECTLY, because it has been misread before. 3180s is
NOT the duration of a wedge episode. It is the longest of the fm instance
*lifetimes* recorded in task 3764's evidence paragraph — "instance
lifetime had collapsed to 45-53 min ... since 07-28" — measured while the
pre-3764 detector was killing fm on a single non-healthy verdict,
uncapped. So it characterises a KILL CADENCE against a process that was
alive and serving, and the cap's job is to guarantee a minimum inter-kill
interval above it. An instance does not "exhibit" a lifetime; sizing
arguments phrased that way are reasoning about the wrong object.

The cap is *shorter* than the staleness pass's 8h deploy cadence but never
*absent*, and that matters: `scripts/_systemd.py::Systemd.revive` runs `systemctl reset-failed`,
which defeats systemd's own `StartLimitBurst` backstop, so an uncapped
lane would re-restart a permanently-unstartable unit (bad config, missing
dependency, corrupt venv) every ~180s forever.

Above the cap sits the row's storm ceiling: 3 revives inside 6 h page
`fused-memory-liveness-ceiling` once, and the revives continue. See "Storm
ceilings (S24 ε)" in [§8](#8-fleet-redeploy--watchdog) above.

**No port-down fast lane — closed (task 5739).** A shorter, 600s
port-down-specific lane was designed under task 4131 and dropped by Leo's
2026-09-21 ruling on esc-4131-9. Task 5739 re-measured after task 5550 and
closed it: the single shared `FM_LIVENESS_RESTART_MIN_INTERVAL_SECS` window
is the permanent answer. The pre-5550 baseline, syslog 2026-08-23..09-21,
had 57 `wedged` threshold-crossings against 1 `port-down` crossing, and
that one was a race with an external restart already in flight. The
post-5550 window, the whole syslog rotation set from 2026-10-18 to
2026-11-15 (28 days, starting 23 days after the 2026-09-25 merge), had 0
crossings of either class, 0 capped ticks, 0 `restart issued` lines and 0
`port-down` verdicts at any streak; its 21 sub-threshold `wedged` ticks (20
at 1/3, 1 at 2/3) never reached threshold. So the cap was never armed in the
window and hid nothing, and `port-down` did not occur even below threshold.
The lane's target class is also gone. The lane was built to revive a
crashed process sooner, and since `fused-memory.socket` (2026-09-29) a crash
no longer reads `port-down`. Both of the causes **The verdict** above gives
for a socket-era `port-down` argue against a lane. A deliberate stop needs
no revive. A crash loop that exhausted `StartLimitBurst` is the
permanently-unstartable unit the cap exists to bound, and a faster lane
would only make it worse. Reopen only if either holds:

- fm runs on a host without its socket unit, so `port-down` again means
  "process gone";
- a syslog re-measure over >=4 weeks finds more than ~1 `port-down`
  crossing per week that is not a crash loop. A crossing that coincides with
  `fused-memory.socket` failing with result `service-start-limit-hit` in
  `journalctl --user -u fused-memory.socket` is one: it calls for fixing the
  crash, not for a lane. Count each episode once, at its threshold tick,
  whether it revived or was capped:
  `for f in /var/log/syslog*; do echo "$f $(zgrep -cE "fused-memory\.service (revived|capped) at gate revive(-cap)?: verdict port-down, streak ([0-9]+)/\3;" "$f")"; done`
  The backreference matches only a streak equal to its threshold, so a
  capped episode's later revive is not counted twice and a non-default
  `FM_LIVENESS_STREAK_THRESHOLD` still works. zgrep reads plain and `.gz`
  files alike. It counts the engine's `revived` and `capped` decision lines,
  so a capped episode that recovered before its window expired is counted
  too. Syslog from before the engine deployed carries the older wording,
  `verdict 'port-down' (streak 3/3); restarting` or `... but a liveness
  restart is capped`.

A reopened lane must also meet task 5739's constraints:

- Detection stays class-blind: the shared streak above, pinned by
  `tests/scripts/test_supervision.py::TestDeadUnitStreakRow15::test_mixed_non_healthy_verdicts_share_one_streak`.
- The lane is resolved from the WHOLE streak, via a sticky "saw a wedge"
  bit in the tier's state (the esc-4131-7 shape), so a mixed streak always
  arms the 3600s window and no class's cap is ever left un-armed.
- The true aggregate revive bound is stated here and on the constant's
  comment. Separate clocks ADD: the 4131 design silently moved <=24/day to
  <=168/day.
- It is justified on probe semantics, not on the 3180s figure (READ THAT
  FIGURE CORRECTLY, above).
- `--report` shows a revive COUNT, not just an age.
- `NRestarts` is not evidence of quiet: watchdog revives are manual
  restarts, which it never counts (the crash-loop paragraph in
  [§8](#8-fleet-redeploy--watchdog)).

**A failed — or raising — restart still arms the cap.** A revive whose
`systemctl` phases failed or timed out arms it, and its line says the unit
state is unconfirmed; a revive that *raises* (a fork/exec `OSError` under
memory pressure, a `PermissionError`) arms it too and consumes the streak,
via a `finally` (task 4131), and is journaled as an `error` at gate
`revive`. If the state file cannot be written after a revive, one line says
the revive cap is unarmed, because the next failing checks could then revive
fm again at once. A state read that raises is journaled as an `error` at
gate `state` and that pass acts on nothing, while the rest of the tick still
runs. So an operator
who sees a non-healthy verdict and then no repeat attempt for the rest of
the window is looking at the cap working as designed, not a stuck
watchdog — check `LIVENESS-RESTART-AGE` in
`--report` to see how much of the window remains.

**Env knobs.** All are read once at import, each with a fallback so a
typo'd value cannot crash the oneshot watchdog:

| var | default | meaning of `<=0` |
|---|---|---|
| `FM_LIVENESS_STREAK_THRESHOLD` | `3` | **Clamped to >=1 — cannot be disabled.** `0` would make the gate `streak < threshold` never hold, silently restoring the one-verdict-per-kill behaviour task 3764 exists to remove. To get unbounded revives, zero a min-interval knob instead. |
| `FM_LIVENESS_STREAK_MAX_AGE_SECS` | `300` | No age-based expiry: the count survives any gap, and continuity is then enforced only by a `healthy` verdict and by the instance-boundary expiry (which stays in force, so evidence about a dead fm process still cannot count toward killing its successor). Before task 4131 this knob was the one place `<=0` was *unsafe* — `0` expired every entry, pinning the count at 1, so at the default threshold fm could never be revived at all. |
| `FM_LIVENESS_RESTART_MIN_INTERVAL_SECS` | `3600` | Disables the revive cap, without even reading the clock. 10800 or more falls back to `3600`: see "Storm ceilings" above. |
| `FM_WATCHDOG_STATE` | `data/fused-memory/watchdog-fused-memory.json` | Path override for the tier's state file (not a duration). |

### fused-memory on-merge restart

dark-factory's orchestrator restarts fused-memory after a merge lands code
that fused-memory loads. The coordinator is built by
`orchestrator/src/orchestrator/harness.py::Harness._build_service_restart_coordinator`.

- **Trigger.** Any landed merge touching
  `shared/src/shared/fleet_coordination.py::WATCH_CLOSURE[Tier.FUSED_MEMORY]`:
  the `src/` of fused-memory, shared, escalation and orchestrator, the root
  `uv.lock`, and those members' `pyproject.toml`. The row is fused-memory's
  import closure, pinned by `tests/scripts/test_fleet_supervision_boundary.py::TestRow24ClosureTable`.
- **Interval.** At most one restart per `fused_memory_restart_min_interval_secs`,
  default `shared/src/shared/fleet_coordination.py::FM_ON_MERGE_MIN_INTERVAL_SECS`
  (3,600 s, 1 h). The field is restart-only. Force-fire never bypasses it.
- **Clock.** `data/fused-memory/last_on_merge_restart_fused_memory.json`
  (env `FM_ON_MERGE_CLOCK`), stamped on each fire and read fail-open. It is
  separate from the watchdog's 8 h fm staleness clock, which stays the backstop.
- **Mode.** `scripts/restart-fused-memory.sh --drain` (what it waits for, and
  what a timeout does: [fused-memory drain restart](#fused-memory-drain-restart---drain)),
  run as a transient user unit `fm-on-merge-restart-<n>.service`. The unit escapes the orchestrator's
  cgroup, so an orchestrator stop during a drain cannot kill the script after
  it has sent SIGUSR1. A non-zero exit files one born-at-L2 escalation, task
  `fused-memory-on-merge-restart`. The coordinator still defers while the
  fused-memory sweep lock is held.
- **Exit 75 in that escalation.** The coordinator checks the sweep lock
  before it registers the unit, and the script then waits `--on-active=5`
  plus its default 5 s `--lease-wait`. If the watchdog's fm staleness
  restart or a hand-run `restart-fused-memory.sh` takes the lock in that
  window, the script exits 75 and the escalation is filed. fused-memory was
  still restarted, by the lock holder, onto the same merged code, so this
  escalation needs no action beyond checking that holder's journal. The
  executor does not pass a longer `--lease-wait` on purpose: waiting out the
  holder would drain-restart fused-memory a second time for no new code.
- **Reading it.** `journalctl --user -u orchestrator-dark-factory` has the
  registration and `restart pending` lines. `journalctl --user -u
  'fm-on-merge-restart-*'`, or `-u <unit>` for one fire, has the script's own
  output.
- **Scope.** Only dark-factory runs it. `fused_memory_restart_on_merge_enabled`
  defaults to false, and `dark-factory-orchestrator.yaml` sets it true (S24
  decision 16).

### fused-memory drain restart (`--drain`)

`scripts/restart-fused-memory.sh --drain` restarts fused-memory without
cutting a reconciliation run short, unless one outlasts the bound.

- **Who runs it.** Both automated fused-memory redeploy paths drain, and a
  deterministic deploy drains when its author follows the rule below (the
  liveness revive is not a redeploy and does not drain):
  - the on-merge coordinator, as `fm-on-merge-restart-<n>.service`
    ([fused-memory on-merge restart](#fused-memory-on-merge-restart));
  - the watchdog's 8 h staleness backstop, as `fm-staleness-redeploy.service`
    running `restart-fused-memory.sh --drain && orchestrator-watchdog.py
    --stamp-fm-deploy-clock` (`scripts/orchestrator-watchdog.py::FM_TIER`'s
    `Redeploy`, task 9951), registered by
    `scripts/_supervision.py::staleness_pass` after it re-reads the fm clock
    and lease immediately before registering;
  - a deterministic deploy task's `before_done`, under the rule in
    `docs/task-authoring.md` beside `metadata.before_done`.

  Not callers: the liveness revive restarts a wedged fused-memory directly
  ([fused-memory liveness revive](#fused-memory-liveness-revive)), and
  `scripts/deploy-w5-recon-reliability.sh` is the W5 batch's one-time
  plain-restart capstone, which no live task runs.
- **What it waits for.** The script sends SIGUSR1
  (`fused-memory/src/fused_memory/server/main.py::_register_drain_signal_handler`),
  which calls
  `fused-memory/src/fused_memory/reconciliation/harness.py::ReconciliationHarness.drain`:
  no new reconciliation cycle starts, for any project, and each running run
  finishes. The script polls `journalctl --user -u fused-memory` for the
  `Harness fully drained` line and restarts as soon as it appears. The drain
  is one-way: a drained fused-memory starts no cycle until it restarts.
- **The bound.** `shared/src/shared/fleet_coordination.py::FM_DRAIN_MAX_WAIT_SECS`,
  7,200 s (2 h). Every measured reconciliation run finishes inside it. The
  script reads it with `python3 -m shared.fleet_coordination drain max-wait`
  after it takes the sweep lock, and names it on its `Draining ...` line.
  `DRAIN_TIMEOUT=<secs>` overrides it. A broken CLI exits **70** before
  SIGUSR1 is sent, so nothing is drained.
- **A timed-out drain.** The script reads `/health` once through
  `scripts/recon_busy_check.py`, logs `WARNING: Drain timed out after <n>s
  (bound <b>s)` with the runs the restart will cut, and files one born-at-L2
  escalation: task `fused-memory-drain-timeout`, severity `urgent`, category
  `infra_issue`, role `harness-fused-memory-restart`. Its detail names the
  bound and where it came from, the elapsed time and the cut runs
  (`recon_busy_cycle ... run_id=...` lines). The submit runs under `timeout 60`
  (`DRAIN_ESCALATION_SUBMIT_TIMEOUT`). A submit that fails, hangs or finds no
  uv is logged as `not filed` with its status (a hung one as `exited 124 (cut
  at the 60s bound)`), and the restart goes ahead either way.
- **Acting on that escalation.** `journalctl --user -u fused-memory` around the
  timeout names the cut runs and what they were doing. The next fused-memory
  instance recovers a run left at `running`
  (`fused-memory/src/fused_memory/reconciliation/harness.py::ReconciliationHarness._recover_stale_runs`),
  so no manual cleanup is needed. A run that keeps outlasting the bound is a
  reconciliation defect to file, not a reason to raise the bound.
- **A drain is never abandoned.** Once SIGUSR1 is sent, any exit before the
  restart step (TERM, INT, HUP, a broken pipe or a script error) first issues
  `systemctl --user restart --no-block fused-memory`, then logs `drain
  abandoned: exiting <rc> ...`, with the script's exit status unchanged
  (`scripts/restart-fused-memory.sh::on_exit`). A stderr that cannot be
  written (a dropped SSH session, a dead `| tee`) therefore does not skip the
  restart. Only SIGKILL skips it. A run refused with 75, or failing with 70
  on a bound or lock read (`path sweep-lock`, `lease max-age`, `lease
  acquire`, `drain max-wait`), exits before the signal and restarts nothing.
  A 70 from `lease set-units` comes after the signal, so it still restarts.
- **A signal that cannot be sent.** If `systemctl --user kill` fails
  (fused-memory inactive, or the user bus unreachable), nothing is draining,
  so the script logs `failed to signal fused-memory`, skips the wait and
  files no drain-timeout escalation, and restarts at once.
- **Unchanged, and for hand runs.** The default path's recon gate
  (`RECON_GATE_TIMEOUT`, 2,100 s) and `--now` are for hand runs; no automated
  caller uses them, and neither reads the drain bound.

### fused-memory manifest re-sync sweep

**What it writes.** At startup and then every
`manifest_resync.interval_seconds`, fused-memory re-syncs every known project
root's capability-manifest sidecars into their producers. It reads each
sidecar at the one commit `main` resolved to for that pass, never the working
tree. Where a sidecar edit has landed since the stamp, it writes the
producer's `metadata.delivered_checks` and a refreshed
`metadata.delivered_checks_stamp`, in one `update_task` call attributed to
`fused-memory-manifest-resync`. It never writes a sidecar, nor a `done` or
`cancelled` producer. The rule for which way a difference resolves is the
`fused-memory/src/fused_memory/server/manifest_resync.py` module docstring.
The sweep is
`fused-memory/src/fused_memory/server/manifest_resync.py::ManifestResyncSweeper`,
started by
`fused-memory/src/fused_memory/server/background_loops.py::start_manifest_resync_sweep`.

A pass skips every sidecar whose blob at `main` is unchanged since its last
clean pass, meaning no error and no rejected write. A sidecar that errored is
retried on the next pass. That memory is in-process, so a restart re-reads
every sidecar once. An in-sync block costs no write, so the re-read is cheap.

**Knobs**, in `fused-memory/config/config.yaml`, both **restart-only** (not in
`config/reload.py` `RELOADABLE_FIELDS`):

| Key | Default | Meaning |
|---|---|---|
| `manifest_resync.enabled` | `true` | `false` starts no sweep. The `resync_capability_manifests` tool still works |
| `manifest_resync.interval_seconds` | `3600` | Seconds between passes; must be > 0 |

To act on one project without waiting for the next pass, call the
`resync_capability_manifests` MCP tool with `project_root`. Pass
`dry_run=true` first to read the decisions without writing.

**What to grep** in `journalctl --user -u fused-memory`:

- `manifest_resync_sweep_failed: project_root=<root>`, ERROR with a
  traceback: git could not resolve `main` or list that root's sidecars. The
  other roots were still swept, and this one is retried on the next pass.
- `resync_sidecars: <sidecar> label <label> (task <id>) is diverged`,
  WARNING: the sidecar and the task's metadata both moved since the stamp, and
  they disagree. Nothing was written. Repair it with the three writes in
  `skills/prd/references/decompose-mode.md` Step 5.5: the sidecar, its `.md`
  twin, and the task's complete `metadata.delivered_checks` list via
  `update_task`. The same line at INFO reports the other kinds.
  `fast_forward` was written. `metadata_ahead` is a task-record repair the
  sidecar has not caught up with, so it needs the same three writes.
  `awaiting_landing` needs nothing: the branch holding the stamped sidecar
  has not landed on `main` yet.
- The same line ending `(skipped: terminal)`, always INFO whatever the kind:
  the producer is `done` or `cancelled`, and the re-sync never writes one.
  Every restart reports each such block once more, so the line asks for
  nothing on its own. Repair one by hand only when a pending dependent still
  waits on that producer's checks. A diverged line at WARNING is therefore
  always a producer the re-sync could have written.
- `resync_sidecars: ... binds task <id>, which does not exist (skipped:
  task_not_found)`, WARNING: the sidecar's `task_id` names no task. Fix the
  binding in the sidecar.
- `resync_sidecars: task <id> carries a delivered_checks_stamp that does not
  validate`, WARNING: the block was decided as if it had no stamp, and its
  report entry names the fault under `invalid_stamp`. A write by the
  re-sync replaces the stamp with a valid one.
- `resync_sidecars: refusing delivered_check`, WARNING: a new or changed
  sidecar check failed the polarity lint and was left out of the write.
  Fix the sidecar descriptor.
- `resync_sidecars: update_task rejected the write`, WARNING: the write was
  refused, and the sidecar is retried on the next pass.
- `resync_sidecars: task <id> changed while ... was screened`, INFO: the
  task was written by someone else during the pass, so nothing was written,
  and the sidecar is retried on the next pass.

### A project's pre-done hook (fused-memory drop-in)

A project's `FUSED_MEMORY_PREDONE_HOOK_<PROJECT_ID>` is a host-local setting
the PROJECT owns, not dark-factory. fused-memory runs it before any of that
project's tasks moves to `done`
(`fused-memory/src/fused_memory/middleware/pre_done_hook.py::resolve_hook_command`).
It lives in its own drop-in:

```
~/.config/systemd/user/fused-memory.service.d/predone-hook-<project_id>.conf
```

`<project_id>` is the id fused-memory resolves for the project: the project
root's basename, lower-cased, with `-` folded to `_`. The file name spells it
in that form, using only `a-z`, `0-9` and `_`. `predone-hook-my-project.conf`
names a variable fused-memory never reads. The file holds one `[Service]`
section and nothing else, with exactly one `Environment=` assignment. It
assigns `FUSED_MEMORY_PREDONE_HOOK_` followed by that id upper-cased, so the
variable matches the file name. Quote the assignment when the command
contains spaces. Unquoted, systemd keeps only the first word as the hook.

To install one, with `my_project` and its hook command as placeholders:

```bash
mkdir -p ~/.config/systemd/user/fused-memory.service.d
cat > ~/.config/systemd/user/fused-memory.service.d/predone-hook-my_project.conf <<'EOF'
[Service]
Environment="FUSED_MEMORY_PREDONE_HOOK_MY_PROJECT=/path/to/my-project-audit --task {id} --pre-done"
EOF
systemctl --user daemon-reload
systemctl --user restart fused-memory.service
systemctl --user show fused-memory.service -p Environment
```

The restart is required: the running server's environment is fixed when it
starts. `show -p Environment` reads the unit's overlay; for the running
process, see [Inspecting a unit's live environment](#inspecting-a-units-live-environment).
fused-memory substitutes `{id}` with the task id when it runs the hook.

The project's own installer owns its file. Neither dark-factory's template
(`scripts/fused-memory.service.template`) nor `scripts/setup-host.sh` ever
writes it, so a re-render of the unit leaves every project's hook alone.

`scripts/check_fused_memory_unit_parity.py` reports such a file on a
`[known-dropin]` line, and it is not a finding: a unit at parity whose only
drop-in is a project hook still exits 0. Any departure from the contract
makes it an ordinary `[override]`: another directive, a second `Environment=` line (an empty
`Environment=` resets the unit's whole environment), a second assignment, an
unquoted command with spaces, a variable not matching the file name, or a
file name whose id is not in normalised form. In the `[override]` block, a
`predone-hook-*.conf` entry is followed by a line pointing back to this
section. Fix the file to this contract; do not move the hook into the
committed template, whatever the block's general advice says. The contract's
code home is
`scripts/check_fused_memory_unit_parity.py::recognise_predone_hook_dropin`.

### Raising one fused-memory logger's level (`server.log_levels`)

`server.log_levels` maps a logger's dotted name to `DEBUG`, `INFO`,
`WARNING`, `ERROR` or `CRITICAL`, spelt exactly so, in upper case. fused-memory
applies it once at startup, after the code-owned pins in
`fused-memory/src/fused_memory/server/main.py`, so an entry overrides them
(`fused-memory/src/fused_memory/server/logger_levels.py::apply_logger_levels`).
The root level stays INFO, so only the named logger, and those of its
descendants that set no level of their own, get louder. An entry for a parent
such as `fused_memory` makes its whole subtree that loud and can flood the
journal, so name the narrowest module logger, as the example below does. The
key is restart-tier: `mcp__fused-memory__reload_config` lists a change to it under
`restart_required`.

A permanent setting goes in `fused-memory/config/config.yaml` under `server:`,
through a normal commit. Never hand-edit `config.yaml` in the machine-operated
main checkout for a temporary change.

A temporary setting goes in a drop-in of its own, beside any predone-hook
drop-ins: `fused-memory.service.d/log-levels.conf`. It sets the key from the
environment as the JSON value of `SERVER__LOG_LEVELS`:

```bash
mkdir -p ~/.config/systemd/user/fused-memory.service.d
cat > ~/.config/systemd/user/fused-memory.service.d/log-levels.conf <<'EOF'
[Service]
Environment='SERVER__LOG_LEVELS={"fused_memory.recon_state.event_journal": "DEBUG"}'
EOF
systemctl --user daemon-reload
scripts/restart-fused-memory.sh
```

The single quotes around the whole assignment are required. Unquoted, systemd
strips the JSON's inner double quotes.

To confirm the config was read, look in `journalctl --user -u fused-memory` for
the startup line `Logger level override: fused_memory.recon_state.event_journal=DEBUG`.
That line does not check the logger name: a misspelt name is accepted and
printed the same way, and reaches a logger nothing writes to. The real
confirmation is the named logger's own DEBUG lines. For task 9749's
post-deploy signal, those are EventJournal lines ending
`on thread event-journal-writer...`.

To remove it, delete that one file, then run `systemctl --user daemon-reload`
and `scripts/restart-fused-memory.sh`. Do not use
`systemctl --user revert fused-memory`: it also deletes every
`predone-hook-*.conf` drop-in.

While the file exists, `scripts/check_fused_memory_unit_parity.py` reports it
as an `[override]`. That is expected, and it is the reminder to remove the file.

A misspelt level fails config validation at startup. The server does not come
up, `scripts/restart-fused-memory.sh`'s `/health` check fails, and the journal
error names `server.log_levels.<logger>`. Fix or delete the drop-in and restart.

### FalkorDB settings and the recreate gate

FalkorDB's durable settings live in `fused-memory/docker/docker-compose.yml`
and nowhere else: `REDIS_ARGS` turns the AOF on (`appendonly yes`,
`appendfsync everysec`), `FALKORDB_ARGS` sets the query `TIMEOUT 30000`, and
the image is pinned by digest (FalkorDB 4.18.0; `:latest` is now the 6.0
engine). The image runs `redis-server` with no config file, so a runtime
`CONFIG SET` or `GRAPH.CONFIG SET` lasts only until the next container
restart, and a crash restart drops it silently (task 6330, 6848; the 10-26
segfault reset both). Use `CONFIG SET` only as a stop-gap, never as the fix.

fused-memory checks both at startup and logs a WARNING naming the shortfall
when `TIMEOUT` is below `graphiti.falkordb.expected_graph_timeout_ms` or
`appendonly` is not `yes`. `get_status` reports the live values on every call
under `graphiti.server_settings` (`ok`, `shortfalls`, `read_errors`). It never
sets them.

While running, fused-memory re-reads both settings and `INFO server` every
`graphiti.falkordb.server_alarm.check_interval_seconds` (60 s) and files ONE
escalation, never one per project, into the primary project's queue (L1,
`risk_identified`, `blocking`) in three cases (task 7797). First, FalkorDB's
uptime is shorter than fused-memory's: anchor `falkordb-restart`, one record
per restart, keyed on `run_id`. The gate's recreate runs in `ExecStartPre`,
before fused-memory starts, so a firing is a crash or a manual restart; the
next step is `docker logs docker-falkordb-1 | grep -a 'crashed by signal'`.
Second, a settings shortfall: anchor `falkordb-settings-shortfall`, once per
distinct shortfall text. Third, reads failing for longer than
`unreadable_alarm_after_seconds` (600 s; a restart's LOADING window answered
errors for 165 s on 2026-10-30): anchor `falkordb-unreadable`. A transient
failure or a LOADING window only logs a WARNING. It never sets anything.

The unit's `ExecStartPre` (and `scripts/setup-host.sh`) runs
`scripts/falkordb_aof_gate.py` instead of a bare compose-up, and the
fused-memory parity checker reports a unit that does not as drift. A recreate
starts the new server with `appendonly yes`, which loads only the AOF and
ignores `dump.rdb`, so a stale AOF would drop every write made since it went
stale. The gate therefore decides as follows:

| falkordb container | Gate action |
|---|---|
| any, but the compose file binds a different host data dir than the container mounts | not touched, qdrant comes up, ERROR |
| running, AOF current | `compose up -d falkordb qdrant` (a recreate goes ahead) |
| running, AOF not current or unreadable | left running, qdrant comes up, ERROR with each problem's remedy |
| created / exited, its `REDIS_ARGS` enable `--appendonly yes` | `docker start` it unchanged and bring qdrant up; any pending recreate waits for the next restart |
| created / exited, AOF not enabled at boot | not started (it would load a stale `dump.rdb`), qdrant comes up, ERROR; fused-memory then fails at its port wait |
| restarting / paused / dead / removing | left alone, qdrant comes up, ERROR |
| absent, data dir empty | `compose up -d falkordb qdrant` (fresh install) |
| absent, `dump.rdb` or `appendonlydir` present | not created, qdrant comes up, ERROR; fused-memory then fails at its port wait |

"AOF current" means the live server reports `appendonly yes`, `aof_enabled:1`,
`loading:0`, `aof_last_write_status:ok` and `aof_rewrite_in_progress:0`. It
also means the base and incr files in the host-side manifest total exactly
the server's `aof_current_size`, bracketed by two `INFO` reads. Size is used
rather than mtime because an idle server's incr file mtime does not move.

**When it refuses**, the journal line names each problem and its remedy:

| Problem | Remedy |
|---|---|
| `appendonly` no, `aof_enabled:0`, no manifest on the host | `docker exec docker-falkordb-1 redis-cli CONFIG SET appendonly yes`, wait for `aof_rewrite_in_progress:0`, restart fused-memory |
| `loading:1` or `aof_rewrite_in_progress:1` | wait until both read 0, then restart fused-memory |
| `aof_last_write_status:err` | the AOF write failed: check free space and IO errors on the disk holding `fused-memory/data/falkordb`, then restart |
| compose file and container disagree on the data dir | run the gate with the main checkout's compose file, never a worktree's (a worktree's binds an empty data dir) |
| container restarting / paused / dead | wait for it to settle (`docker ps -a`), then restart fused-memory |
| stopped without AOF at boot, absent over data, or an `import-data.sh` refusal | "Deciding which FalkorDB copy is newest" below, BEFORE removing any container |
| host AOF size disagrees with the server, or state unreadable | inspect by hand before restarting anything |

To check the verdict without acting, run the gate with the main checkout's
paths (exit 0 means a recreate is allowed):

```bash
python3 /home/leo/src/dark-factory/scripts/falkordb_aof_gate.py \
  --compose-file /home/leo/src/dark-factory/fused-memory/docker/docker-compose.yml --check-only
```

The recovery dumps under `fused-memory/data/{cgl-eta,cgl-iota,solar-ns-merge}`
and `data/backups/2026-07-02-ops-purge-prune` are retained under a ruling:
[docs/falkordb-recovery-dumps.md](docs/falkordb-recovery-dumps.md).

#### Experiments never touch production FalkorDB

Production has segfaulted three times, and two of the crashes were ad-hoc
probes. Both probes crash it again every time they run:

- 2026-08-05: an `EVAL` that `RESTORE`d a `DUMP` of `dark_factory` on the
  same server. This is fixed upstream in 4.22.1, but production runs 4.18.0.
- 2026-10-04: an Entity read with `uuid IN ['a','b']` (FalkorDB#3348).

So:

1. **Experiments, clones and index work go to "The scratch FalkorDB" below.**
   Scratch is shared by every test session, so a probe that you expect to
   crash the server goes somewhere else. Run it in a private throwaway
   container of the image production runs, with no `-p`:

   ```bash
   docker run -d --name <unique> "$(docker inspect -f '{{.Config.Image}}' docker-falkordb-1)"
   docker exec <unique> redis-cli GRAPH.QUERY <graph> '<query>'
   docker rm -f <unique>
   ```

2. **On production, ad-hoc access is reads through
   `docker exec docker-falkordb-1 redis-cli`, and nothing else.** This rule
   covers hand-run access. It does not cover this section's own remedy and
   recovery procedures, or committed tooling, whose access to production is
   settled when it is reviewed. The eval harness and
   `seed_scratch_reference_graph.py` in "The scratch FalkorDB" below, and
   `fused-memory/scripts/cleanup_litter_graphs.py` in "Deleting test litter
   from production" below, are committed tooling of that kind.
3. **Never clone a graph on production.** That means no `RESTORE` onto it and
   no `EVAL`. The one sanctioned `DUMP` is
   `fused-memory/scripts/seed_scratch_reference_graph.py`, and its `RESTORE`
   goes to scratch.
4. **No IN-list, and no OR of equalities, on an indexed property of Entity,
   Episodic or Community,** unless every value has first been checked
   against `graphiti_core.driver.falkordb.STOPWORDS`. The check ignores case.
   This applies to reads too, because `GRAPH.RO_QUERY` crashes the same way.
   A single `=` and a property map are safe. The measured shape matrix, the
   other safe forms and the code-site audit are in
   `plans/falkordb-stopword-in-list-audit.md`.
5. **Never construct a graphiti driver for a probe.** graphiti_core's
   `FalkorDriver.__init__` schedules `build_indices_and_constraints()`, which
   writes `CREATE INDEX` to the graph the driver names. This was seen on
   2026-10-29 on `default_db`.

#### Deciding which FalkorDB copy is newest

A data dir can hold two copies of the graph: the AOF (`appendonlydir/`, base
plus incr) and `dump.rdb`. A server started with `appendonly yes` loads only
the AOF, and one started without it loads only `dump.rdb`. Whichever copy is
older loses every write made after it. Do not assume `dump.rdb` is newer.
Take a container whose runtime AOF was on and stop it: the AOF is fsynced
first, and the final RDB save is SIGKILLed at compose's 10 s grace, so the AOF
holds writes that `dump.rdb` lacks. Decide before any `docker rm`, because a
stopped container's log is the best evidence. Everything below uses the main
checkout.

1. **Set aside a copy first**, so that a wrong choice can be undone. The files
   are root-owned, so copy them inside a container. This needs free space
   equal to their size.

   ```bash
   D=/home/leo/src/dark-factory/fused-memory/data/falkordb
   IMG=falkordb/falkordb@sha256:58a95a33d591b25648bbb13268a23329aa39e70b4cbeff0752c65f8b4beba6db
   docker run --rm --entrypoint sh -v "$D":/d "$IMG" -c \
     'cp -a /d/appendonlydir /d/appendonlydir.pre-bootstrap; cp -a /d/dump.rdb /d/dump.rdb.pre-bootstrap'
   ```

2. **Read the stopped container's log**, if a container exists:
   `docker logs --tail 50 docker-falkordb-1`. If "Saving the final RDB
   snapshot" is followed by "DB saved on disk", the final save finished and
   `dump.rdb` is current.
3. **Otherwise, compare mtimes**: `stat -c '%y %n' "$D"/dump.rdb
   "$D"/appendonlydir/*.incr.aof`. After an `import-data.sh` refusal, run this
   on the export's files.
4. **If the AOF is newer**, start onto it. No bootstrap is needed:

   ```bash
   docker rm docker-falkordb-1      # the stopped container, if one exists
   docker compose -f /home/leo/src/dark-factory/fused-memory/docker/docker-compose.yml up -d falkordb
   ```

   Then record the graph counts below and check them against what you expect.
5. **Only if `dump.rdb` is newer**, follow the bootstrap below.

**Graph counts.** Record these from the first server that loads the data, and
compare them after each later step:

```bash
C=docker-falkordb-1   # or falkordb-bootstrap during the bootstrap
for g in $(docker exec $C redis-cli GRAPH.LIST); do
  printf '%s %s\n' "$g" "$(docker exec $C redis-cli GRAPH.RO_QUERY "$g" 'MATCH (n) RETURN count(n)' | sed -n 2p)"
done > /tmp/falkordb-graph-counts-$(date +%s).txt
```

#### Deleting test litter from production

`fused-memory/scripts/cleanup_litter_graphs.py` deletes test and probe graphs
from the FalkorDB the config names, which is production. An operator runs it,
never an agent. Its `LITTER_PATTERNS` allowlist is its whole blast radius: a
graph is deleted only if its name fully matches a pattern and the reviewed
listing names it. Registered project graphs, `evalmem_lme_ref_incumbent_a`
(the graph `seed_scratch_reference_graph.py` copies to scratch), `default_db`
and every other name stay, and the listing shows them under `keep`.

1. **Halt the merge queue** (`mcp__escalation__halt_merge_queue`) and wait for
   it to be idle.
2. **Confirm no offline-lane pass is running**: the newest
   `data/orchestrator/offline-lane/qdrant-integration/*/record.json` has a
   non-null `effect` (see "The offline lane's red path"):

   ```bash
   R=$(ls -td /home/leo/src/dark-factory/data/orchestrator/offline-lane/qdrant-integration/*/ | head -1)
   python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["effect"] is not None)' "${R}record.json"
   ```

3. **Set aside a copy.** Once `docker exec docker-falkordb-1 redis-cli INFO
   persistence` reads `aof_rewrite_in_progress:0`, run step 1 of "Deciding
   which FalkorDB copy is newest" above with the suffix `.pre-litter-cleanup`
   in place of `.pre-bootstrap`.
4. **List**, from `fused-memory/` in the main checkout, with `FALKORDB_URI`
   unset. This deletes nothing:

   ```bash
   uv run python scripts/cleanup_litter_graphs.py list --out ~/litter-listing.json
   ```

   Check that the printed `target` is production (port 6379), then review the
   listing's `delete` and `keep` sections.
5. **Delete** what was reviewed:

   ```bash
   uv run python scripts/cleanup_litter_graphs.py delete \
     --reviewed ~/litter-listing.json --record ~/litter-record.json
   ```

   It refuses a listing whose `delete` section names a graph that is not on
   `LITTER_PATTERNS`. Otherwise it deletes one graph at a time,
   `--pace-seconds` apart (default 10), and only graphs in that section that
   are still present. Litter that appeared after the listing is reported in the
   record's `unreviewed`, not deleted, and reviewed graphs already gone in its
   `already_absent`. The record also holds every graph's node count before the
   run and each kept graph's count after it.
6. **Read the exit code**:

   | Exit | Meaning | Next |
   |---|---|---|
   | 0 `ok` | Every reviewed graph still present was deleted, and no kept graph shrank. | Step 7. |
   | 1 `failed` | No connection, a Redis or file error, or an interrupt (Ctrl-C). A record written before the error has `outcome: failed` and names what was deleted. The `deleted N graphs` count on stderr is right even when the last record write failed. | If the record exists, first compare the server's current `run_id` (`docker exec docker-falkordb-1 redis-cli INFO server \| grep run_id`) with the record's `run_id_before`. If they differ, or the server does not answer, treat the run as row 4 (a crash), not as a cause to fix and list again. Otherwise fix the cause, then list again. If no record was written, nothing was deleted. |
   | 2 | A usage error. | Fix the arguments. |
   | 3 `refused` | The listing is unreadable, was taken on another target, or names under `delete` a graph that is not on `LITTER_PATTERNS` (stderr names it). Nothing was deleted. | List again against this target. A graph off the allowlist, such as `default_db`, is deleted only after a reviewed change adds it to `LITTER_PATTERNS`. |
   | 4 `server_restarted` | The server's `run_id` changed during the run, so the run stopped. The record's `run_id_after` is the new id, and its `after` is empty when the restarted server could not yet be counted. | Treat it as a crash: read `docker logs --tail 50 docker-falkordb-1`, then, once `docker exec docker-falkordb-1 redis-cli INFO persistence` reads `loading:0`, take the counts with `list` and compare them with the record's `before`. Do not run `delete` again until the crash is understood. |
   | 5 `kept_graph_shrank` | A kept graph's node count fell during the run; the record's `shrank` names it. With no restart, `GRAPH.DELETE` of a litter graph cannot touch another graph, so the likely cause is live fused-memory work: entity merges and deletes remove nodes. | Count the nodes fused-memory removed since `delete` started (below). If they cover the drop, the shrink is that work. Otherwise treat it as damage. Either way, investigate before unhalting. |

   Each entity merge or delete logs one `delete_entity_node: deleted node=`
   line, which does not name the graph. To count them for row 5:

   ```bash
   journalctl --user -u fused-memory --since '<when delete started>' --no-pager -o cat -q \
     --grep 'delete_entity_node: deleted node=' | wc -l
   ```

   A record whose `outcome` is `null` comes from a run that was killed before
   it finished, for example by a closed terminal. Its `deleted` names what was
   removed, but may miss the last delete. Treat it as row 1.

7. **Unhalt the merge queue** (`mcp__escalation__unhalt_merge_queue`).
8. **Remove the set-aside copy** once a `list` run after two lane passes shows
   no delete candidates, with `D` and `IMG` from step 1 of "Deciding which
   FalkorDB copy is newest":

   ```bash
   docker run --rm --entrypoint sh -v "$D":/d "$IMG" -c \
     'rm -rf /d/appendonlydir.pre-litter-cleanup /d/dump.rdb.pre-litter-cleanup'
   ```

#### Bootstrapping FalkorDB's AOF from dump.rdb

Use this only when the decision above found `dump.rdb` to be the newest copy,
for example an RDB-only export. It loads `dump.rdb` into one container that has
no `REDIS_ARGS` (so the AOF is off and `dump.rdb` is what loads), then turns
the AOF on, so that Redis rewrites the AOF from the loaded data. That rewrite
replaces the old AOF; the set-aside copy from step 1 is the way back.

```bash
systemctl --user stop fused-memory
docker rm docker-falkordb-1            # only if it exists and is stopped; never a running one
docker run -d --name falkordb-bootstrap -p 6379:6379 -v "$D":/var/lib/falkordb/data \
  -e FALKORDB_ARGS="MAX_QUEUED_QUERIES 25 TIMEOUT 30000 RESULTSET_SIZE 10000" "$IMG"
docker exec falkordb-bootstrap redis-cli INFO persistence   # repeat until loading:0
# record the graph counts (C=falkordb-bootstrap)
docker exec falkordb-bootstrap redis-cli CONFIG SET appendonly yes
docker exec falkordb-bootstrap redis-cli INFO persistence   # repeat until aof_rewrite_in_progress:0, aof_last_write_status:ok
docker stop falkordb-bootstrap && docker rm falkordb-bootstrap
docker compose -f /home/leo/src/dark-factory/fused-memory/docker/docker-compose.yml up -d falkordb
# record the graph counts again (C=docker-falkordb-1): every graph's count must match
systemctl --user start fused-memory
```

The compose-up by hand is deliberate: with no container and data on disk, the
gate refuses to create one. Here the AOF was written moments ago from the
loaded data, so it is current. Delete the `.pre-bootstrap` copies once the
counts match.

### The scratch FalkorDB

Integration tests, the offline lane and the local-memory-models eval harness
write to a second FalkorDB, never to production (task 7792). It is the compose
service `falkordb-scratch` in `fused-memory/docker/docker-compose.yml`, on
`127.0.0.1:6380`. It runs the same pinned image and `FALKORDB_ARGS` as
`falkordb`, and a test pins the two equal. Its data lives in the named volume
`falkordb-scratch-data`, not a bind mount, and it persists by RDB only
(`--appendonly no --save 3600 1`). Everything on it is disposable except the
seeded reference graph below.

**Who starts it.** `scripts/setup-host.sh` starts it on a fresh host. On an
existing host, start it once by hand:

```bash
docker compose -f /home/leo/src/dark-factory/fused-memory/docker/docker-compose.yml up -d --no-deps falkordb-scratch
```

`--no-deps` leaves every other service alone. Because the volume is named,
every checkout's compose file reaches the same container and data (compose
project `docker`, volume `docker_falkordb-scratch-data`). Use the main
checkout's anyway, as for `falkordb`.

**Who keeps it running.** Docker does, through `restart: unless-stopped`,
across crashes, daemon restarts and reboots. A `docker stop` keeps it down
until someone starts it again. The fused-memory unit does not start it. Its
gate brings up `falkordb` and `qdrant` and a second hook brings up `embedder`.
Another hook would break the unit's start budget (280 s + 15 s = 295 s <
`TimeoutStartSec=300`, `scripts/fused-memory.service.template`), and a scratch
outage must never hold up production's start.

**How tests reach it.** Through `FALKOR_HOST`/`FALKOR_PORT`, default
`localhost:6380`, resolved by
`fused-memory/src/fused_memory/config/falkordb_endpoints.py::scratch_falkordb_from_env`.
At session start a fused-memory test session sets `FALKORDB_URI` to the same
address
(`fused-memory/tests/_fm_falkor_live.py::prepare_scratch_falkordb_session`),
so config-built backends follow it too.

**What fails loudly.**

- A test session whose `FALKOR_HOST`/`FALKOR_PORT` aim at production (`:6379`
  on a loopback host) exits 4 at session start, inside the lane or out of it.
- Under the offline lane (`DF_VERIFY_ROLE=offline`), an unreachable scratch
  server ends the session at start, so a pass cannot go green by skipping
  every FalkorDB test. The lane's outage probe
  (`fused-memory/scripts/lane_dependency_probe.py`) checks FalkorDB on the
  scratch server too, so the pass is recorded as an outage whose line starts
  `falkordb: `. Outside the lane, an unreachable server still skips the
  FalkorDB tests.

**The reference graph.** The eval harness's embedding runs and `probe-set`
copy and read `evalmem_lme_ref_incumbent_a`, so it must exist on scratch. Seed
it from `fused-memory/`, and seed it again after a `docker compose down -v` or
a rebuilt reference:

```bash
uv run python scripts/seed_scratch_reference_graph.py
```

The script reads the graph from the FalkorDB the config names (`FALKORDB_URI`,
production) with `DUMP` and read-only queries. It `RESTORE`s the graph on
scratch under the same name, checks the copy's topology hash and index
definitions against the source, and saves. A graph's name travels inside its
`DUMP` payload, so a restore under any other name is not a faithful copy.
The script refuses a graph the scratch server already holds: remove that one
first with `GRAPH.DELETE`. Exit 3 is a refusal. Exit 4 is a copy that did not
match its source; the copy has been deleted again. Exit 1 is a run that could
not complete: an unreachable server, a bad `FALKORDB_URI`, a copy that failed
verification and could not be deleted (the message names it), or a failed
`SAVE` (the verified copy is live but unsaved; run `SAVE` on scratch).

**The harness reads production and writes scratch.** `harness.py` reads its
corpus (`dark_factory`, over `GRAPH.RO_QUERY`) from the FalkorDB the config
names, the only store that holds it. Every write, copy, index build and
teardown goes to scratch (`fused-memory/scripts/local_memory_models_eval/README.md`).

Check it:

```bash
docker exec docker-falkordb-scratch-1 redis-cli ping              # PONG
docker exec docker-falkordb-scratch-1 redis-cli CONFIG GET save    # save / 3600 1
docker exec docker-falkordb-scratch-1 redis-cli GRAPH.LIST         # lists evalmem_lme_ref_incumbent_a
```

### FalkorDB index provisioning: expected set, drift, the BM25 canary, the composite trap

fused-memory builds the range and fulltext indices on every registered project
graph itself (`docs/prds/falkordb-index-provisioning.md`). Until it did, no
graph had them, and BM25 returned nothing without anyone noticing. Nothing
here asks you to create or drop an index by hand.

**Who provisions, and when.** At startup `GraphitiBackend.initialize` calls
`GraphitiBackend.provision_registered_graphs`, which provisions every
registered graph that already exists
(`fused-memory/src/fused_memory/backends/graphiti_client.py`). A registered
graph's first write in a process goes through `GraphitiBackend._ensure_indices`,
so a registered project with no graph key yet is provisioned on its first
write, with no restart. Each run reads `list_indices()`, diffs it against the
expected set and creates only what is missing
(`fused-memory/src/fused_memory/backends/falkor_indices.py::plan_index_statements`).
A provisioning failure fails neither the write nor the rest of the sweep. A
failed statement is logged at WARNING and the graph is still cached, so only a
restart retries it. A provisioning run that raises or times out is left
uncached, so the next write or a restart retries it.

The scope is the project registry, `taskmaster.project_root` plus
`DASHBOARD_KNOWN_PROJECT_ROOTS`, not a graph name. Probe, test and scratch
graphs are never provisioned. A live graph that should carry indices but is not
registered gets REGISTERED, never special-cased (PRD D5).

The `pass` override on `_MultiTenantFalkorDriver.build_indices_and_constraints`
stays, deliberately. It suppresses the implicit build every `clone()` would
otherwise fire, which caused the `723ec915c3` storm (PRD D4). Do not delete it.

**Repair** is a fused-memory restart:
`/home/leo/src/dark-factory/scripts/restart-fused-memory.sh`, whose default
path runs `systemctl --user restart fused-memory` between reconciliation
cycles. It is one shared process, so a manual restart needs operator sign-off.
Provisioning is cached per process, so an index that disappears while
fused-memory runs is not rebuilt until the next restart. A
`recon_missing_index` escalation's `suggested_action` says to provision with
`ensure_indices(group_id=...)`. No MCP tool or script exposes that method to an
operator; a restart is how you reach it.

**The expected set.** Its single home is
`fused-memory/src/fused_memory/backends/falkor_indices.py::expected_index_set`,
parsed from graphiti's own `get_range_indices` / `get_fulltext_indices` output
for `GraphProvider.FALKORDB`. It holds RANGE and FULLTEXT specs in the normal
form `(label, entity_type, field, index_type)`, one tuple per property. Its
members move with a graphiti-core bump (`fused-memory/pyproject.toml` pins it
open-ended), so they are not listed here. Print them; the command imports no
driver and touches no graph:

```bash
cd /home/leo/src/dark-factory/fused-memory && uv run python -c 'from fused_memory.backends.falkor_indices import expected_index_set as e; print(*("\t".join(s) for s in sorted(e())), sep="\n")'
```

An upstream statement the parser does not recognise raises
`UnparsedIndexStatementError` rather than shortening the set. That failure is
loud in the journal only: provisioning logs `did not complete` and the drift
detector logs `_detect_index_drift failed`, and no escalation is filed. After a
graphiti-core bump, read the journal, not the queue.

**Checking for drift.** One detector,
`fused-memory/src/fused_memory/reconciliation/harness.py::_detect_index_drift`,
runs at startup over the registered projects and on every reconciliation
cycle. For each drifted graph it files one L1 `recon_missing_index` escalation
on the reconciliation queue (port 8103, see
[§4](#recon-escalation-watcher-for-the-reconciliation-queue)). Its `task_id` is
`graph:<group_id>`, an opaque dedup key and NOT a task. The structured payload
is `index_health.group_id`, `index_health.missing` and
`index_health.unexpected`, and the exit owner is `/recon-escalation-watcher`.
An open one is the standing signal, which is why it files once rather than
once per cycle. No open one means either every registered graph was healthy as
of its last cycle, or its health could not be determined: a failed read, a
detector that raised, or a failed dedup read files nothing. A registered
graph with no key yet is also not checked, by design. Read the journal lines
below before taking an empty queue as healthy.

In `journalctl --user -u fused-memory`:

| Line | Level | Means |
|---|---|---|
| `reconciliation.index_drift_detected` | WARNING | a graph's missing set changed; logged on change only |
| `reconciliation.index_unexpected_present` | INFO | indices outside the expected set, such as operator-added ones; reported, never acted on |
| `Provisioned indices on graph` | INFO | provisioning created or failed to create something; read the `created=` and `failed=` counts. Logged only when something changed, so silence means nothing was missing |
| `Index provisioning statement failed on graph` | WARNING | one statement failed; the line names it. The graph stays cached, so only a restart retries it |
| `Index provisioning on graph ... did not complete` | WARNING | that graph's provisioning raised or timed out; it stays uncached, so the next write or restart retries it |
| `_detect_index_drift failed for project_id=`, `_check_index_health_at_startup ... failed` | WARNING | the detector raised, so health is UNKNOWN and no escalation is filed. An `UnparsedIndexStatementError` lands here |
| `_check_index_health failed for group_id=`, `_check_index_health could not determine whether graph` | WARNING | the index read failed, so health is UNKNOWN and no escalation is filed |
| `index_drift_detector: dedup read failed`, `index_drift_detector: failed to escalate` | WARNING | drift was found but not filed this cycle; the next cycle re-observes it |

To check on demand, call the fused-memory MCP tool
`trigger_reconciliation(project_id=...)`. It runs a FULL reconciliation cycle
for that project, which includes this detector; the harness picks it up within
about 5 s, and a halted project answers `status='halted'` and runs nothing.

A raw, read-only glance:

```bash
docker exec docker-falkordb-1 redis-cli GRAPH.RO_QUERY <graph> 'CALL db.indexes()'
```

FalkorDB merges every index on a label into ONE record with a list-valued
`properties`, so comparing it by eye with the per-property expected set
misreads composites. The `status` column is the part worth reading by eye.

**What the BM25 canary means.** Present in `db.indexes()` is not serving.
CREATE returns in milliseconds, but the index builds in the background and
reads `UNDER CONSTRUCTION` until `OPERATIONAL`, measured up to 594.5 ms after
creation (PRD §"Measured cost and benefit"). A fulltext query against a missing
or still-building index returns 0 rows WITH NO ERROR, so `rrf([[], cosine])`
degenerates to pure cosine. That is how BM25 returned nothing, unnoticed, until
this PRD. `fused-memory/tests/test_bm25_serving_integration.py::bm25_canary`
judges service, not metadata: its tests seed a known token on an ephemeral
scratch graph and assert that graphiti's own fulltext query returns at least
one row once the index is `OPERATIONAL`. They are `integration`-marked, so the
default addopts deselect them, and they run against the scratch FalkorDB
([§8 The scratch FalkorDB](#the-scratch-falkordb)), never production:

```bash
cd /home/leo/src/dark-factory/fused-memory && uv run pytest tests/test_bm25_serving_integration.py -m integration
```

Never treat a successful CREATE as serving.

**The composite trap**, so nobody re-introduces it. FalkorDB rejects a
composite `CREATE INDEX FOR (n:L) ON (n.a, n.b, …)` WHOLESALE when any listed
property is already indexed, with `Attribute 'uuid' is already indexed`.
graphiti swallows that error:
`graphiti_core/driver/falkordb_driver.py::FalkorDriver.execute_query` ignores
any error containing `already indexed`. Every property in the statement is lost
silently while the logs read as success. Measured on a replica of the trap
graphs' starting state, Entity's composite would lose all 4 of its range
properties and RELATES_TO's all 7 (PRD §"The crux"). The fix is one range statement per property
(`fused-memory/src/fused_memory/backends/falkor_indices.py::range_create_statement`),
with one `CREATE FULLTEXT INDEX` per label over its missing fulltext
properties, which carries graphiti's stopwords when a node label has no
fulltext index yet
(`fused-memory/src/fused_memory/backends/falkor_indices.py::fulltext_create_statement`).
Per-property
statements converge to the same index state the composite builds on a virgin
graph (PRD D1). So:

- Never "simplify" provisioning back to upstream's statements or to
  `build_indices_and_constraints()`.
- `CREATE INDEX IF NOT EXISTS` is a FalkorDB syntax error. Idempotence comes
  from the diff, not the statement.
- Experiment on the scratch FalkorDB, never by hand on production graphs.

### The local embedder (`embedder` compose service)

`embedder` is a service in `fused-memory/docker/docker-compose.yml`, beside
`falkordb`, `qdrant` and `fused-mcp`: vLLM serving
`ibm-granite/granite-embedding-english-r2` (768 dims) as a pooling runner under
the served name `granite-embedding-english-r2`. The image is pinned by the digest
that `scripts/local-model-serving/arms.yaml` carries for the granite arm, the GPU
share is the literal `--gpu-memory-utilization 0.062`, and Hugging Face runs
offline from the host cache (`~/.cache/huggingface`). It publishes on
`127.0.0.1:8420` only. Compose restarts it `on-failure:5`, so a crash-looping
container stops instead of churning the shared GPU. `lms-arm@` units stay
eval-only; nothing here calls `lms_serve.py`.

Unlike the stores (`unless-stopped`), the embedder does not come back by itself
after a docker daemon restart, a host reboot included, or after its fifth
crash: Docker's `on-failure` policy skips both. It stays down until the next
fused-memory start runs its `up`, or until you bring it back by hand:

```bash
docker compose -f fused-memory/docker/docker-compose.yml up -d --pull=never --no-deps embedder
```

Check it:

```bash
curl -s http://127.0.0.1:8420/v1/models      # readiness: lists granite-embedding-english-r2
ss -ltn 'sport = :8420'                      # bound on 127.0.0.1, not 0.0.0.0
docker compose -f fused-memory/docker/docker-compose.yml ps embedder
```

The `curl` is the readiness check. `ss -ltn` only shows the loopback bind, and
the port is bound before the model serves.

**Start and wait.** `fused-memory.service` carries two `-`-prefixed `ExecStartPre`
lines for it. `up -d --pull=never --no-deps embedder` runs before the store wait,
so the 107-123 s cold model load starts as early as possible. `--pull=never`
makes a missing image fail fast instead of starting a multi-GB pull that would
outlive `TimeoutStartSec`. `--no-deps` keeps that `up` from starting any other
service, so falkordb still comes up only through the AOF gate. The `up` runs
under `timeout 10`, which turns a hang (a stalled GPU hook, a wedged dockerd)
into a failed exit. A 5 s `wait-for-port` on `127.0.0.1:8420` runs after the
store wait; it shows the docker-published port is up, not that the model is
loaded. Both lines carry `-`, so any embedder failure, including a hang the
`timeout` cut short, leaves fused-memory starting degraded rather than failing
its start.

Worst case, the embedder hooks add 15 s to a start (10 s + 5 s). That fits
inside the 20 s the 280 s store wait leaves under `TimeoutStartSec=300`, as
`fused-memory/tests/test_systemd_unit_config.py::TestEmbedderStartHooks` pins.
The sum leaves out the gate and the init path, so it bounds what the embedder
adds, not the whole start. No wait inside that budget covers the cold load, so
on a cold boot fused-memory starts before granite finishes loading, and β1's
startup probe (task 6798) reports the gap. A restart of fused-memory alone finds
the embedder already serving.

`scripts/check_fused_memory_unit_parity.py` accepts an `ExecStartPre` compose `up`
that names only `embedder` (its `UNGATED_COMPOSE_SERVICES`) and still flags any
other compose `up` beside the FalkorDB AOF gate. The `[drift]` report prints
each flagged line and the tokens it read as services. An option's separate value
is read as a service too, so write options as one token (`--pull=never`).

The checker also compares the whole unit file with a fresh preserving render of
`scripts/fused-memory.service.template`: the template with `--repo-root` and
`--uv-path` substituted (setup-host.sh passes its own `REPO_ROOT` and `UV_PATH`),
plus this host's host-local values kept from the installed unit. A directive
only the render declares is a `[render-missing]` entry and one only the unit
file declares a `[render-extra]` entry. `--fix` never applies a render
difference: re-render with `scripts/setup-host.sh`, or move a host-only setting
into a drop-in. Run from a task worktree, pass `--repo-root` for the checkout the
installed unit was rendered from.

**The cutover hold.** `scripts/fused-memory-cutover-hold.conf` is a drop-in whose
one `ConditionPathExists=!` directive names the cutover lock file. That file is
the lock path's only definition: read the path there, never from a copy. `%h` in
it is systemd's home specifier, which δ's `live` profile (task 6805) must expand
when it reads the path. The drop-in is installed on both `fused-memory.service`
and `fused-memory.socket`. While the lock file exists, systemd refuses to start
either; with no lock it does nothing. The embedder cutover writes the lock at
quiesce and removes it at release. The path is under the state directory rather
than `$XDG_RUNTIME_DIR` or `/tmp` so it survives a reboot: the installed
`orchestrator-*.service` units carry `Wants=fused-memory.service` and would start
a held unit at boot if the lock vanished.

Once α2 installs the drop-in, it stays installed; only the lock comes and goes.
So from then on, every run of `scripts/check_fused_memory_unit_parity.py`
reports an `[override]` naming it and exits 1, and exit 1 alone no longer
separates real drift from this drop-in. Read the report. If its only finding is
the `[override]` for the cutover hold, with no `[drift]` line, no
`[render-missing]`, `[render-extra]` or `[render-unverified]` block, and no
other drop-in, the unit is at parity. A follow-up filed from task 6797 (ticket
`tkt_0RWV3564630WNF15APKKRXVZMJ`) is to teach the checker to recognise this
drop-in.

Installing the compose service, the template lines and the drop-in on the host is
a separate attended step (α2, task 6801); the tracked files alone change nothing
on the host. Until α2 (task 6801) creates the embedder's container,
`scripts/check_network_exposure.py` (whose `COMPOSE_PUBLISHED_PORTS` mirrors
every compose publish, 8420 included) reports 8420 as an informational
`[no-container]` line and does not fail on it, because `embedder` is in its
`OPTIONAL_COMPOSE_SERVICES`. Once the container exists, a refusing 8420 is a
`[not-listening]` failure again, even while the container is stopped.

### Dashboard unit-parity check

Each orchestrator-watchdog tick also runs
`scripts/check_dashboard_unit_parity.py`, read-only, comparing the three
installed dashboard units (`dark-factory-dashboard.service` and the
`dark-factory-dashboard-watchdog` `.service`/`.timer` pair) against their
committed copies. It runs at most once per
`ORCH_UNIT_PARITY_MIN_INTERVAL_SECS` (default `3600`; `<=0` disables the
throttle), gated by its own clock `ORCH_UNIT_PARITY_CLOCK` (default
`data/orchestrator/last_unit_parity_check.json`). That clock is independent
of every deploy clock, and it is stamped on each *attempt*, so a broken
checker is retried hourly rather than on every tick. The pass logs a
`WARNING` only on the checker's exit 1 (the `drift` verdict below), one
plain line when the checker could not run or did not report, and nothing on
parity or when the dashboard units are not installed on the host:

```bash
journalctl --user -t orchestrator-watchdog | grep 'unit parity'
```

**Why it runs here, not on a new timer.** `orchestrator-watchdog.service`
runs the script from the repo checkout on an already-armed timer, so the
check went live on merge with no install action. A new unit starts working
only once someone runs the installer, and that is the very condition that
let the installed dashboard unit drift unreported for weeks while the check
ran only under `scripts/setup-host.sh`.

**Scope.** The checker compares a registered set of directives, plus four
uvicorn flags inside `ExecStart` (`--host`, `--port`,
`--timeout-graceful-shutdown`, `--timeout-keep-alive`). The test suite
guards that set for completeness: every directive a committed unit declares
must be compared or explicitly waived with a reason. Other `ExecStart`
tokens, such as `uv run --no-sync`, are not compared.

**Remediation.** The check is detection only; there is no `--fix`.
`[override]` and `[vanished]` findings name their own fix in the checker's
report. On a `[drift]` finding, take one of two safe paths:

- Re-run `scripts/setup-host.sh`. Since task 4793 it renders the dashboard
  unit through `scripts/render_systemd_unit.py`, which preserves this host's
  local `DASHBOARD_KNOWN_PROJECT_ROOTS`.
- Edit the installed unit surgically, then run `systemctl --user
  daemon-reload`.

Never re-render the template with a bare `sed`: that drops every locally
added project root.

### Reading `--report`

```bash
scripts/orchestrator-watchdog.py --report
```

Strictly read-only — zero mutating `systemctl` calls, no clock write, and it
never creates or removes the in-flight lease either. Above the table it prints
the fleet-wide lines below, and in addition to the unit / start-time /
newest-watched-commit / verdict columns, per unit:

- **`FLEET-LEASE:`** — one line per tier, `FLEET-LEASE: <tier> <state>`, then
  the entry as `(tier T, pid N, units U..., age Xs)` when there is one. While
  a sweep holds the lock but has not yet recorded its entry, the window at a
  sweep's start, the suffix reads `(holder entry not yet written)`. A sweep
  is in flight exactly when the tier's sweep lock is held. The states are
  `shared/src/shared/fleet_coordination.py::LeaseState`:
  - `none`: no sweep holds the lock and no entry is recorded.
  - `live`: a sweep holds the lock inside the tier's lease max-age. The
    liveness probe skips the units the entry names and the staleness pass
    redeploys nothing.
  - `overrun`: a sweep still holds the lock past the max-age. It is still
    deferred to, and the staleness pass pages the tier's lease overrun.
  - `future-dated`: a sweep holds the lock with an entry dated ahead of this
    clock. It is still deferred to.
  - `unreadable`: the lease file exists and could not be parsed.
  - `holder-gone`: an entry remains with the lock free, almost always after
    a SIGKILL. No reader defers to it, and the next sweep displaces it.
- **`VERIFY-HOST-BENCHES`** — a fleet line printed just below `FLEET-LEASE:`
  (task 9050): one line per unit whose heartbeat reports benched verify
  hosts, each as `host=class (reason)`, or `VERIFY-HOST-BENCHES: none`. A
  `power` bench is a remote laptop draining its battery; see "Reading a
  verify-host bench". A unit too old to report the field shows no benches.
- **DEPLOY-AGE** — time since the last *verified* fleet deploy (the shared
  clock), fleet-wide, in hours; `unknown` if the clock has never been
  stamped.
- **HEARTBEAT-AGE** — the unit's fleet heartbeat age as the wedge signal
  reads it, placed just right of CODE-SHA
  (`scripts/_supervision.py::heartbeat_age_label`). `<n>s` is counted from
  the later of the heartbeat's `ts_epoch` and the unit's instance start.
  `absent` means no readable heartbeat file, which is never stale. `unknown`
  means a read failed, and the failure is journaled. `-` is a unit that is
  not running, whose heartbeat the wedge signal never reads. On a healthy
  fleet it reads under 30 s, since heartbeats land every 15 s. On a running
  unit, a value climbing past 900 s is a wedge streak building; see "Wedged
  orchestrator" above.
- **RESTARTS** — the unit's systemd `NRestarts/Result` as one token, `?`
  where a field could not be read, placed just left of LIVENESS. NRestarts
  counts only `Restart=` restarts and resets on any manual start; see "Crash
  loop" above for what the watchdog does with it.
- **LIVENESS** — what this tick's fleet liveness pass would do with the
  unit, placed just left of VERDICT: `probed`, `disabled`, `in-grace`,
  `leased` (an in-flight sweep is restarting it), `start-limit-hit` (left
  down for a human) or `unknown` (a read failed, journaled). `unwatched`
  means the unit has no installed `orchestrator-*.socket`, so the watchdog
  never probes it. When the enumeration finds no socket at all, every row
  reads `unknown` instead, because a failed `systemctl list-unit-files`
  arrives as an empty list. It comes from the same installed-socket enumeration and
  gates the liveness pass walks. An installed unit that is not running still
  gets a row, after the running ones, because an enabled-but-dead unit is the
  one liveness revives. Its VERDICT is `not-running`, never `stale`, and it
  never makes `--report` exit 1: systemd keeps a stopped unit's last start
  time, so comparing it would point at a redeploy when the unit needs a
  revive.
- **MERGE-IDLE** — the unit's current heartbeat classification
  (`idle` / `busy` / `stale` / `absent`) — the same classification the
  drain gate itself uses.
- **WOULD-DEFER** — `yes` iff MERGE-IDLE is `busy`: the one case the next
  drain-aware deploy would actually hold back. `idle` proceeds
  immediately; `stale` / `absent` proceed after a short unknown-grace.

The fused-memory section follows the unit table, one line printed by
`scripts/_supervision.py::report`:

    fused-memory: fused-memory.service liveness (port 8002 + /alive): healthy | streak: none | LIVENESS-RESTART-AGE: unknown | DEPLOY-AGE: 3.1h | staleness: fresh

It is **informational only and never alters `--report`'s exit code**, which
stays the fleet table's (0 = no running unit is stale, 1 = at least one is), even
when fm reads raw-stale, as it does for up to 8 h after most closure merges.
Every field degrades independently to `unknown`, and the failed read is
journaled:

- **verdict** — `healthy` / `wedged` / `port-down`, from the same
  port + `/alive` probe the revive pass uses, shown ungated (no
  enabled/grace filtering), exactly as the unit rows show raw verdicts.
- **streak** — `<count>/<threshold>` or `none`, from the tier's state file.
  This is what answers "why hasn't the watchdog restarted fused-memory yet"
  without hand-reading JSON.
- **LIVENESS-RESTART-AGE** — hours since the most recent revive, or
  `unknown` if the watchdog has never revived fm since the engine deployed.
  This is the reason a revive can be suppressed: read it against
  `FM_LIVENESS_RESTART_MIN_INTERVAL_SECS` to see how much of the window
  remains.
- **DEPLOY-AGE** — hours since fm's own *deploy* clock was stamped. This
  is the staleness backstop's clock, not the revive cap's.
- **staleness** — `fresh` / `stale` / `unknown`: `ActiveEnterTimestamp`
  against the newest commit over `WATCH_CLOSURE[Tier.FUSED_MEMORY]`, with no
  gate applied, like the unit rows' VERDICT.

A separate `fused-memory.service recon-busy: <verdict>` line follows. It comes
from `/health`, so it can read degraded while the verdict reads `healthy`.
That combination is the point of the aliveness/readiness split, not an
inconsistency, and recon-busy is not an input to supervision.

A last labelled `dashboard unit parity` row follows, on the same terms: it
is **informational only, never alters `--report`'s exit code**, and writes
no clock. Unlike the hourly pass it is **not** clock-gated: it runs the
checker now. Its `CHECKER:` field names the script that ran. The verdict is
one of:

- **`parity`** — the installed units match their committed copies on every
  registered directive.
- **`drift`** — the checker exited 1, which covers three findings: a
  compared directive disagrees (`[drift]`), an installed unit carries a
  drop-in override (`[override]`), or a committed unit was not found
  (`[vanished]`). The checker's own report follows the row; its tag says
  which, and each tag's block names its own remediation.
- **`absent`** — the dashboard units are not installed on this host. This is
  benign, the same reading `setup-host.sh` gives a *tagged* exit 2 from the
  checker.
- **`unknown`** — the checker could not be run, or ran but produced no report
  of its own (a moved or renamed script, a rejected flag, a crash). The
  reason follows the row. This is a tooling problem, not a parity claim.

Run `--report` before manually restarting a unit, to check whether an
upcoming fleet deploy is likely to be held up by an in-flight merge, to
see why fused-memory has (or has not) been revived, or to check that the
installed dashboard units match their committed copies.

### Soak signal to monitor

The whole scheme assumes the 8-hour window comfortably exceeds the longest
single merge-verify in the fleet (at the time of writing, the fleet's
longest verifies run over 30 minutes but well under 8 hours). If any
project's verify time ever approaches 8 hours, the guarantee that a merge
started right after a deploy survives to the next boundary weakens. This
isn't enforced in code — it's an operational soak signal worth watching as
the fleet grows; see
`plans/orchestrator-fleet-redeploy-throughput-prd.md` for the full
rationale.

---

## 9. Working in the main checkout

The dark-factory repo's own `project_root` checkout is **machine-operated**
— the merge worker, the startup reconciler, and git hooks all act on it
directly, not just interactive sessions. Treat it accordingly:

- Docs reach main through the merge queue from a branch in a worktree, never
  by a commit in this checkout; a direct commit to main is for a red-main fix
  only. The rule's one home is CLAUDE.md §"Working in the main checkout"; the
  rest of this section is what such a red-main fix needs.
- A red-main fix commits with `git commit --only <path>` (not a bare
  `git commit`), hooks running, so it does not sweep up unrelated staged or
  dirty state from a concurrent process.
- On main, `pre-commit` runs the merge gate's own checks for what the
  commit stages, plus the hook's own `root:type` unit for repo-root Python
  that no module owns (task 8531; `scripts/hook_module_checks.py` derives
  the list, `hooks/project-checks` runs it in parallel), so what a commit
  costs depends on what it stages:
  - **Staged `.py` under a registered module** — that module's
    `lint_command` and `type_check_command` run verbatim, exactly as the
    merge gate would run them, so a staged `scripts/*.py` now runs
    `module:scripts:type`.
  - **Staged `.py` under `shared/` or `escalation/`** — every module
    imports them, so the type check of EVERY registered module runs. This
    is the worst case.
  - **Staged `.py` at the repo root** (`conftest.py`,
    `df_pytest_isolation.py`) — no module can own a repo-root path, so
    `root:type` runs pyright over those files
    (`scripts/hook_module_checks.py::root_units`). A root module other than
    `conftest.py` also runs the type check of every registered module, as
    `shared/` and `escalation/` do.
  - **A staged file `scripts/hook_file_readers.yaml` maps** — each
    matching entry's `reader:<id>` unit runs the tests that read that
    file: the entry module's `test_command` scoped to its node ids, serial
    (task 12714). Measured on a loaded host on 2026-12-04:
    `dark-factory-orchestrator.yaml` runs the lifecycle-registry tests,
    about 35-75 s; `fused-memory/config/config.yaml` about 10-30 s; a
    `*.json`/`*.jsonl`/`*.csv` about 7 s; an edit to the map itself about
    50 s. A file the map does not name costs what it did before, and a
    mapped file the screen also reads runs both.
  - **A staged file under `plans/`, `docs/` or `review/`, or a
    `*.yaml`/`*.json`/`*.md` outside a workspace package** — the
    whole-tree screen runs the `scripts/merge_screen.yaml` checks: about
    10 s warm and 45 s cold, as measured in
    `plans/merge-pre-verify-screen-prd.md` §3, decision 4.
  - **Nothing above** — the hook prints `pre-commit: merge-gate checks
    skipped (no staged file maps to a module, a reader or the screen) in Ns`. A
    red-main fix like that needs no bumped timeout: a plain gated
    `git commit --only <paths>` is enough.

  The hook prints each unit it runs and the elapsed time. A module type
  check can take minutes: the measurements are recorded at
  `scripts/orchestrator.yaml::type_check_command` and
  `shared/orchestrator.yaml::type_check_command` (orchestrator's pyright).
  For any commit that runs a module check, pass a generous timeout (five
  minutes or more) to whatever runs the commit, or run it detached and
  poll, so a default timeout does not kill it mid-hook. `--no-verify` still
  bypasses the hook, as it does for any git hook.
- **Never run `git stash`** in the main checkout: the stash stack is
  consumed by the merge worker's own advance path, so a stash you push can
  be popped out from under you by an unrelated process. Park work-in-progress
  as commits on a branch instead.
- There is no docs-only `--no-verify` licence: a docs change no longer
  commits on main at all, it lands through the merge queue. A red-main fix
  that stages docs pays the screen (about 10 s warm) when it stages anything
  under `plans/`, `docs/` or `review/`, or a `*.yaml`/`*.json`/`*.md`
  outside a workspace package, and a yaml or data file the reader map names
  also runs its `reader:` unit, up to about a minute for
  `dark-factory-orchestrator.yaml`, so pass a `300000` ms timeout for it.

---

## 9a. Cross-repo lock-charter reconciliation

dark-factory and the sibling **reify** repo each carry a copy of the
lock-charter file-path allowlist (`FILE_EXTENSIONS` /
`EXTENSIONLESS_FILENAMES`). They must agree. Until task 11623 that agreement
was checked *live, in-suite*, on the merge-verify critical path, so a verdict
depended on whichever reify HEAD the verifying host had checked out. That is
why the 2026-07-29 incident happened (reify widened its allowlist 36 → 58 with
no dark-factory change involved, and every dark-factory worktree's full suite
went red), and why reify's 2026-11-23 `sccache` addition reddened unchanged
main on one host and a correct mirror fix on another.

**The merge gate no longer reads any reify checkout.** The lock-charter suites
pin committed data only: dark-factory's one Python copy of the vectors,
`shared/src/shared/locking.py`, against the literals in
`shared/tests/test_locking.py` (`fused_memory.middleware.lock_charter_guard`
holds no copy, task 9204), and this checkout's own tracked corpus
(`tests/repo_guards/test_lock_charter_tracked_corpus.py`). A reify-side change
to its extension or extension-less list no longer reds any dark-factory merge,
on any host.

The cross-repo comparison runs **nightly at 01:45** instead, through
`lock-charter-drift-check.timer` ([§12](#12-nightly-maintenance-timers)). Its
wrapper, `scripts/lock-charter-drift-check.sh`, runs
`scripts/lock_charter_drift_heal.py` against `/home/leo/src/reify`
(`REIFY_REPO` overrides that path), which routes the outcome:

- **`drift`** files **one** heal task, deduped on metadata
  `x_lock_charter_drift`. It names every drifted name, split into
  only-in-reify and only-in-dark-factory, and the three files a mirror edit
  touches (`HEAL_SITES`: the one vector copy and both test vectors). While that
  task is open, a persisting drift adopts it instead of filing again; once it
  is done or cancelled, renewed drift files a fresh one.
- **`unavailable`** files one `escalate_info` (category `infra_issue`) in slot
  `lock-charter-drift:unavailable`, skipped while one is pending there.
- **`ok`** calls nothing.

To see what the nightly run would route, without calling either MCP server:

```bash
uv run --project shared python scripts/lock_charter_drift_heal.py --dry-run
```

The comparison itself still runs by hand. Run it whenever either repo's
allowlist changes, and to confirm a heal task's mirror edit is complete (it
exits 0):

```bash
uv run --project shared python scripts/check_lock_charter_drift.py
uv run --project shared python scripts/check_lock_charter_drift.py --json
uv run --project shared python scripts/check_lock_charter_drift.py \
    --reify-repo /path/to/reify
```

Both scripts locate the reify checkout by `--reify-repo`, then `$REIFY_ROOT`,
then a marker-bound nearest-ancestor walk — the single-sourced resolution in
`shared/src/shared/reify_checkout.py`.

### The three exit codes

There is deliberately **no skip state**: an absent or unrunnable sibling is
reported as loudly as real drift, so a comparison that did not happen can
never read as a pass.

| Exit | Status | Meaning |
|---|---|---|
| `0` | `ok` | Both vectors agree and reify's tracked corpus is fully covered by the allowlist. |
| `1` | `drift` | The two repos disagree, a tracked reify path has an extension the allowlist rejects, or (the `extensionless` part) a tracked reify file with no extension is not allowlisted or an allowlisted name is also a reify directory. |
| `2` | `unavailable` | The comparison **did not happen** — no reify checkout found, no guard script, the guard exited non-zero, it timed out, or the corpus sweep could not run. |

### Attribution contract

Read the outcome as a statement about the *pair of repos*, not about
whatever dark-factory branch happens to be under test:

- **`drift` is a cross-repo MIRROR gap, owned by the heal task the nightly
  run files. It is NEVER a fault in any dark-factory branch.** Do not debug,
  revert, or re-dispatch a task on the strength of a drift result; advance the
  heal task instead.
- **`unavailable` is not a pass.** Nothing was compared. Fix the
  availability problem (check out the sibling, correct `$REIFY_ROOT`, repair
  the guard script) and re-run before drawing any conclusion.

### A SKIP is no longer readable as a PASS

The same "absence is not evidence" rule now holds inside the bare-main
health probe (task 3226). The probe records **skipped** test ids separately
from failing ones (`verify._BASELINE_SKIPPED_IDS_CACHE`, seeded from the
same single probe that seeds the failing baseline), because a test's absence
from the failing baseline conflates two different worlds:

- main **ran** it and it passed → the branch broke it (task fault);
- main **never ran** it → the id diff is evidence of nothing.

"Skipped" means never executed: an xfail ran, so it is not in that baseline.

`verify.partition_new_failing_ids` splits the new branch-failing ids into
attributable ones and ones main skipped, and both consumers use it. When
**every** new id was skipped on main,
`verify.verify_failure_is_preexisting_on_main` does not return the task-fault
verdict from the id diff. It logs the ids and falls through to the
`(category, cause_hint)` signature comparison. A single id that main ran
green still blames the branch, unless the companion rule below clears it. The
merge-queue branch-block reason uses the same split: "N new failing test(s)
that did not fail in main's recorded run" counts only tests main actually ran,
and skipped-on-main ids get their own clause saying they are not evidence of a
branch fault.

Both refinements are **cache-only** — they never trigger a probe on the
critical path — so a cold cache degrades to the previous behaviour exactly.

The companion rule (task 4585): one green run of main is not proof either. A
gate pass is one scheduled run, and a test that needs a neighbour on its xdist
worker can pass there and fail in the next verify. So before a merge-role
probe blames a branch, it runs each new failure by itself on bare main
(`orchestrator/src/orchestrator/new_failures_on_main.py`). If every one fails
there twice, the break is main's: it is recorded as `id_diff_fails_alone`, and
its reason names the tests to run alone, because main's whole suite may be
green. A red that also holds a failure from main's recorded run, or a lint or
type error, still blames the branch without this check. A run on main that hits
a host failure, such as a full disk, clears nobody. An INFO line starting
`verify_failure_is_preexisting_on_main: still blaming the branch` gives the
reason whenever the branch stays blamed.

---

## 10. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Orchestrator won't start; dirty-tree escalation filed | The `project_root` checkout has uncommitted tracked changes at startup (the dirty-tree guard) | If a live human/agent session owns those changes, wait for it — never commit or stash over live work-in-progress. If it's genuinely stray state, resolve manually then restart the unit |
| Orchestrator won't start; systemd shows the unit failed/inactive repeatedly | A stale `orchestrator.lock` file is held by a dead (zombie) PID from a previous crash | `systemctl --user stop orchestrator-<name>.service` then `start` — the stop path clears the lock; starting fresh re-acquires it |
| Newly-created unit crash-loops every ~60s with "No pending tasks" | The unit was enabled/started before any task existed in `pending` (see [§3](#3-running-the-factory)) | Confirm `orchestrator status --config <path>` shows ≥1 pending task before enabling the unit; disable it in the meantime |
| Escalation MCP calls time out or connect-refuse from a Claude session | The target project's `.mcp.json` escalation port doesn't match its `dark-factory-orchestrator.yaml`'s `escalation.port` | Sync the two files — the port is per-project and must match exactly; see [SETUP.md](SETUP.md) for the onboarding step that sets both |
| Escalation MCP calls (`get_pending_escalations`, `resolve_issue`, `merge_request`) time out for minutes while the orchestrator process is alive, and the journal shows starlette `ClientDisconnect` tracebacks | The orchestrator's single event loop is blocked by synchronous work, and the in-process escalation server shares that loop | `journalctl --user -u orchestrator-<name>.service \| grep loop_stall:` — the `blocked for Ns so far` WARNING from `shared/src/shared/loop_stall.py::LoopStallMonitor` carries the loop thread's stack, which names the blocking call. File it as an INV-8 defect with that stack (recursive deletes already run off-loop through `orchestrator/src/orchestrator/tree_removal.py::remove_tree`). A call that failed during a stall may still have applied, so re-read state before retrying a `resolve_issue` |
| Reconciliation escalation queue looks permanently poisoned for a project | The project's `project_id` was never registered on fused-memory's `DASHBOARD_KNOWN_PROJECT_ROOTS` before its first task was queued | This must be prevented, not fixed after the fact — always complete project registration (factory-init Stage 6) before queuing any task. If it's already happened, this needs an operator-level fused-memory intervention, not a task-level fix |
| A task blocks at VERIFY with failures unrelated to its own changes | Verification currently runs test/lint/typecheck **repo-wide** by default, not scoped to the task's own modules | Check whether the failures are pre-existing on main outside the task's scope; if so, fix main's cleanliness first (module-scoped verification is planned but not yet implemented) |
| An agent reports `AttributeError` / assertion mismatches **in its own shell** for code it just wrote in a worktree | An interactive session inherits its launching shell's environment, often the MAIN checkout's `VIRTUAL_ENV`, so a first-party `import` resolves main's editable source rather than the worktree's edits. Dispatched agents are scrubbed of Python-env selection (`shared/src/shared/python_env.py::without_python_env_selection`, which Claude spawns reach via `shared/src/shared/secret_env.py::agent_subprocess_env`; task 7399), so they hit this only by naming main's `.venv/bin/python` in a worktree without its own `.venv`; a bare `python` there is the system interpreter, which fails the import instead. A worktree gets its own `.venv` only once it has been cold-verified (`verify_cold_preprovision_command`, `uv sync --all-packages && npm ci …`, runs inside it). **Verify itself is insulated and this cannot cause a VERIFY-stage failure**: every verify command is spawned through `orchestrator/src/orchestrator/verify.py::_target_subprocess_env`, which strips `VIRTUAL_ENV` and drops the venv's `bin` from `PATH` so the target resolves its OWN `.venv` (the 2026-05-29 ghost-venv fix) | Trust verify's result over a hand-run import — verify is the one reading the worktree. In a dispatched agent, name the worktree's own `.venv/bin/python`. Use the one-line provenance check in `### Locating installed code` in `CLAUDE.md` to see which tree a shell import actually came from. A genuine verify-stage interpreter fault looks nothing like this (hundreds of `could not be resolved` imports, `pytest` among them); it is detected by `orchestrator/src/orchestrator/verify_classify.py::is_interpreter_missing_workspace_packages` and held as an infra issue rather than blamed on the branch |
| A verify fails with category `type_error`, but the type leg's log under `data/verify-logs/<task_id>/` ends `FATAL ERROR: Reached heap limit Allocation failed - JavaScript heap out of memory`, pyright printed no diagnostics, and the reported cause is a node native frame such as `22: 0x…` | pyright's Node process hit V8's old-space ceiling; this is not a type error in the branch. The pinned pyright (`package.json`) empties its type cache only near 0.9 of the heap limit, so the orchestrator leg runs right at whatever limit node gives it, and node v22's default (~4144 MB) is not enough (esc-11756-1) | Confirm the live orchestrator's top-level `verify_env` carries `NODE_OPTIONS` (`--max-old-space-size`). It is green-tier, so a yaml edit applies only after `reload_config` or a redeploy. If a leg still OOMs, raise it the same way, weighing the raise against host RAM: peak RSS grows toward the limit. Then re-verify the task. To prove it is infra, compare the leg's `/usr/bin/time -v` peak RSS on base versus branch. The floor is pinned by `orchestrator/tests/test_verify_env_node_heap.py` |
| A fused-memory offline-lane pass is recorded as an outage on a line starting `falkordb: ` (with the container stopped, measured: `falkordb: connect: ConnectionError`), or a fused-memory test session under the lane exits 4 at start with `the scratch FalkorDB at redis://localhost:6380 is not reachable` | The scratch FalkorDB (compose service `falkordb-scratch`, `127.0.0.1:6380`) is not running. Docker restarts it on its own unless someone stopped it, and nothing else starts it; see [§8 The scratch FalkorDB](#the-scratch-falkordb) | `docker compose -f /home/leo/src/dark-factory/fused-memory/docker/docker-compose.yml up -d --no-deps falkordb-scratch`, then `docker exec docker-falkordb-scratch-1 redis-cli ping`. If `GRAPH.LIST` there lacks `evalmem_lme_ref_incumbent_a`, seed it with `scripts/seed_scratch_reference_graph.py`. The next lane pass runs normally |
| All work across the fleet stalls; every account shows capped | The multi-account usage gate is **all-or-nothing per scope**: capacity in a scope only frees up once at least one account is uncapped for it | Check account-level cap/reset times; this self-heals once any single account resets — it is not a per-request failure to retry individually |
| A burst of zero-output invocations across many tasks at once | Usually a transient upstream 5xx (529 overloaded), not a real failure. Since task 3316 an execute-phase zero-output result carrying a 5xx requeues through the scheduler's transient lane instead of blocking | Read the task's evidence under its TASK root, `<worktree base>/.task-meta/task-<id>/` (for this repo `.worktrees/.task-meta/task-<id>/`; path owner `orchestrator/src/orchestrator/artifacts.py::TaskArtifacts.zero_output_evidence_path`): execute writes `zero_output_evidence-iter<N>.json` and planning writes `zero_output_evidence-plan<N>.json`, and both carry `proc_tree` (its WCHAN column shows where a local wedge is blocked). A `ZERO_OUTPUT_HANG_REASON` block's detail names the exact glob. `api_error_status` in 500-599, with the provider's error in `output_tail`, is a provider outage: wait it out, and do not switch accounts or treat it as a code regression. `api_error_status: null` with `transcript_turns: 0` is a local wedge: read `proc_tree` and `stderr_tail`. Check host health via PSI (`full` pressure), not load average |
| An `api_degraded` L1 on `__api_degraded__` (role `orchestrator-api-health`), or a born-at-L2 of that category | The provider-health breaker tripped: enough 5xx invocations across enough distinct tasks, at a high enough rate, inside `api_health.window_secs` (`orchestrator/src/orchestrator/api_health_policy.py::ApiHealthPolicy`). Dispatch is throttled to one probe, and the stewards of 5xx blocks are deferred. The L2 means the outage has outlived `api_health.max_open_before_l2_hours` and steward suppression has ended | Nothing, for the L1: it resolves itself (benign) when the gate closes on two consecutive successful invocations (`orchestrator/src/orchestrator/api_degraded.py::ApiDegradedLifecycle`). For the L2, check the provider's status. To turn the breaker and all its effects off, set `api_health.enabled: false` (green tier, hot reload); the next invocation then resolves the record. The dashboard Overview's "Provider health · 5xx" strip shows the `api_error` rows. A restart resolves a prior run's record, because the gate lives in memory |
| Every open Claude session's fused-memory MCP calls fail at once, each within a second, with the harness's `Unable to connect. Is the computer able to access the url?`; on Claude Code ≥2.1.280 the server's tools can then be withdrawn from the session until a manual `/mcp` | Port 8002 is **closed**: the request never reaches the server, so no backing store is involved, and nothing is worktree-specific (8002 is host-global). Under socket activation a `restart`, a watchdog revive (`scripts/_systemd.py::Systemd.revive`) or a crash keeps 8002 bound, and a client waits rather than being refused. The port closes only on a deliberate `systemctl --user stop`/`disable` of `fused-memory.service` (its `ExecStopPost` stops the socket), on the port-change stop-then-start, when a crash loop exhausts the service's `StartLimitBurst` (systemd fails the socket with result `service-start-limit-hit`; the crash is in `journalctl --user -u fused-memory.service`), or on a host where `fused-memory.socket` is not installed — see [§8 Socket activation](#socket-activation-mcp-ports-survive-restarts) and [§8 fused-memory liveness revive](#fused-memory-liveness-revive). Before 2026-09-29 every restart closed it for the whole restart; the 2026-09-19 sighting (codebook `entry-cand-20260919-3`) was two calls refused during a watchdog revive's 40s start | Check that `systemctl --user show fused-memory.service -p TriggeredBy` prints `TriggeredBy=fused-memory.socket`; if it does not, install the socket per [§8 Socket activation](#socket-activation-mcp-ports-survive-restarts). Prefer `restart` over `stop` then `start`. Run `/mcp` in any session whose fused-memory tools were withdrawn, then retry the failed call: its payload never left the client. A **manual** stop or restart of fused-memory still needs explicit operator sign-off, because it is one shared process and affects the whole fleet, not one project |
| An agent reports `get_task` answering `error_type: ReadDeadlineExceeded`, or `journalctl --user -u fused-memory.service` shows `get_task read deadline exceeded` | The read stalled in the named `stage` for longer than `server.read_deadline_seconds` (default: `fused-memory/src/fused_memory/config/schema.py::ServerConfig.read_deadline_seconds`), and the server answered before the client's own 60 s timeout (`fused-memory/src/fused_memory/server/read_deadline.py::ReadDeadlineExceeded`). A `loop_overshoot_s` near 0 means the read was awaiting. In `task_store.read_row` it was queued behind the per-project read connection's lock, typically held by a large concurrent `get_tasks`. In `task_store.read_connection` it was a cold connection bring-up or migration, which carries on past the deadline and is cached for the retry. A large `loop_overshoot_s` means synchronous work blocked the event loop itself | The read is safe to retry, so a one-off needs nothing. The WARNING line carries every completed stage's timing. For a large overshoot, read the adjacent `loop_lag` WARNINGs to find what blocked the loop. `server.read_deadline_seconds` is restart-only: keep it below 60 s, or Claude Code clients give up first with a bare `The operation timed out.` |
| `Permission denied` reading `/proc/<pid>/environ` while diagnosing a systemd --user unit's `PATH` or environment, or a unit failing `ENOENT` on a binary that `which` finds | That pid is the user manager, whose environ is readable or not depending on its capabilities, and is the wrong layer anyway. Or the unit is `DRIFTED`: it still has the environment of its last start | [§3 Inspecting a unit's live environment](#inspecting-a-units-live-environment) |
| `escalation-watcher-auto` rotations respawn continuously while the L1 queue shows only `esc-task-path-guard*` records, and each rotation resolves nothing | The path-scope guard files its rejection / advisory audit records at `level=1` under a **synthetic anchor** `task_id` — no such task exists. Until the record reaches a terminal state it stays `pending`, and the supervisor's pre-boot precheck (`orchestrator/src/orchestrator/harness.py::_watcher_has_actionable_l1`) counts any pending un-promoted L1 whose triage stamp is not current as actionable, so it keeps spawning rotations. The respawn symptom therefore comes from UNSTAMPED records: a `stamp_triage` hides a record from the precheck for up to `escalation/src/escalation/triage_ack.py::TRIAGE_ACK_STALENESS` (6 h), after which a rotation's carve-out closes it | Expected, and clears on the first rotation that actually reaches the record — the watcher's `scope_violation` recipe has an audit-only branch that closes these `close_only`/`benign` (see `skills/escalation-watcher-auto/SKILL.md`). **Do not `stamp_triage` these records**: a stamp reaches no terminal state, so the record only sits uncleared, hidden from the precheck, until the stamp goes stale, and a rotation that does run before then drops it at the drain filter before the auto-close branch is consulted. The recipe carves these out of that skip; a rotation running an older copy will not. If they persist beyond that, check the drain-filter carve-out is present, then compare the branch's tokens against `_ANCHOR_TASK_ID` / `_AGENT_ROLE` in `fused-memory/src/fused_memory/middleware/scope_violation_escalator.py` for producer drift. Do **not** "fix" this by re-gating the producer — the guard is the census, and the one deliberate bypass (`routing_override_reason`) already returns before any verdict or escalation fires (`fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._path_guard_or_skip`), so there is nothing left to gate |
| Two branches that each moved `orchestrator/tests/merge_lane_ratchet_baseline.json` conflict on it (a probe bounce or a stopped merge), although they moved different code | The structured merge driver `.gitattributes` names (`merge=ratchet-baseline`) is not installed in this host's `.git/config`, so git falls back to its line merge, which conflicts whenever two branches touch one baseline row; or the driver REFUSED this pair (it says why on stderr: two different changes to one scalar, a row deleted on one side and changed on the other, two insertions at one place in a path list) and wrote git's own text merge with markers. The probe (`git merge-tree` at `project_root`) reads attributes from `project_root`'s working tree, so it composes only once `.gitattributes` is on main and `project_root` has re-synced | `git config --get merge.ratchet-baseline.driver` on the host: empty means run `python3 scripts/merge_lane_ratchet_merge.py install` from the main checkout (it writes the shared `.git/config`, so it covers every linked worktree; `scripts/setup-host.sh` step 9 does the same on a new host). A merge or probe that instead DIES with `fatal: custom merge driver ratchet-baseline lacks command line` (exit 128) means a `merge.ratchet-baseline` section without its `driver` key: `git config --remove-section merge.ratchet-baseline`, then install. A refusal is an ordinary conflict: resolve the code, then regenerate the baseline with `python scripts/merge_lane_metrics.py --write-baseline orchestrator/tests/merge_lane_ratchet_baseline.json`. While a driver merge runs under the probe, git leaves transient `.merge_file_*` files in `project_root`; they are untracked and gone when the probe returns. A raise is never authorized in the baseline file itself: it is one new file under `orchestrator/tests/merge_lane_ratchet_raises/`, which never conflicts |
| `git commit` finishing a merge (one stopped on another file) is refused by the ratchet commit gate for a baseline raise over its 3-way bound, and `--write-baseline --authorize-raise` then prints `no measure rose; nothing recorded` | The staged baseline holds more than merging both parents can (`scripts/merge_lane_ratchet.py::_both_moved_bound`; two raises of one measure compose, so the ratchet-baseline merge driver's own `ours + theirs - base` passes), and the excess is the merge's own raise; but the file on disk already holds that value, so the write gate sees nothing rising | `git checkout HEAD -- orchestrator/tests/merge_lane_ratchet_baseline.json` (ours; `--ours` does nothing once the driver resolved the file), then `python scripts/merge_lane_metrics.py --write-baseline orchestrator/tests/merge_lane_ratchet_baseline.json --authorize-raise <task-id> --reason "<why>"`: it measures from ours, records the merge's own entry file, and the commit passes. The gate's refusal prints the same recipe |
| `scripts/setup-host.sh` §11 prints a `Network exposure:` FAIL, or `python3 scripts/check_network_exposure.py` exits 1 | Read the kind on each tagged line. `[exposed]`: a listener is bound to a wildcard address. That is `fused-memory.socket`'s `ListenStream` (`scripts/fused-memory.socket.template`), fused-memory's `server.host`, which binds `:8003` itself (`fused-memory/config/config.yaml`), or a compose `ports` entry without a `127.0.0.1:` prefix (`fused-memory/docker/docker-compose.yml`). `[not-listening]`: the named owner is down, or bound somewhere other than `127.0.0.1`. `[timed-out]`: an off-loopback connect was neither accepted nor refused, typically because a DROP rule hides whatever listens there; a timeout counts as a failure. `[unverified]`: an off-loopback connect failed with the errno the line names, so that address was not checked. `[source-error]`: `systemctl`, `ip` or the `docker container ls` query could not be read, usually because there is no user bus for `systemctl --user`, no `ip` binary, or no reachable docker daemon; every port it could still find was probed, and when the docker query failed, the port it asked about stays a `[not-listening]` failure. `[no-container]` is informational and never the cause of exit 1: an optional compose service has no container on this host, so nothing is expected on its port yet ([§8 Network exposure check](#network-exposure-check)) | Bind the named owner to `127.0.0.1` in its committed home and restart it. A socket's `ListenStream` change needs the stop-then-start in [§8 Socket activation](#socket-activation-mcp-ports-survive-restarts); for fused-memory that is `scripts/restart-fused-memory.sh --rebind-socket`. `plans/mcp-network-exposure-prd.md` tracks the loopback flip of today's known wildcard binds. Start a not-listening owner. For an unverified address, read the errno (a link going down, say) and rerun once the link has settled. For a source error, run the check as the login user with `XDG_RUNTIME_DIR` set; for the docker query, also check that this user can run `docker ps`. How to run the check: [§8 Network exposure check](#network-exposure-check) |
| A `recon_missing_index` escalation appears on the reconciliation queue (port 8103, `task_id` `graph:<group_id>`) | A registered graph lacks indices in the expected set, typically because a provisioning statement failed or the graph was born after the last restart and its first-write provisioning did not complete. `index_health.missing` names the specs | Read the `Index provisioning statement failed on graph` (or `did not complete`) journal line for that graph in `journalctl --user -u fused-memory`, fix what it names, then restart fused-memory (`scripts/restart-fused-memory.sh`, with operator sign-off): startup provisioning creates only what is missing. That restart is how the escalation's `ensure_indices(group_id=...)` suggestion is carried out, since no tool exposes it. The next reconciliation cycle re-checks it. See [§8 FalkorDB index provisioning](#falkordb-index-provisioning-expected-set-drift-the-bm25-canary-the-composite-trap) |
| A `recon_cycle_stalled` escalation appears on the reconciliation queue (port 8103, `task_id` `recon-<run8>`) | A reconciliation full cycle stopped advancing (no stage transition and no stage-CLI transcript write for longer than `reconciliation.cycle_progress_stall_threshold_seconds`) while `/alive` and `/health` stay green: a half-wedge. The detail names `project_id`, `run_id`, `stage`, `stage_run_id` and `last_progress_at` | First record whether the run is still in flight: from the checkout root, `curl -s --max-time 5 http://127.0.0.1:8002/health | python3 scripts/recon_busy_check.py` prints `busy` with one `recon_busy_cycle` line per run, or `idle`. Then read the journal (`journalctl --user -u fused-memory`) around `last_progress_at` for that `run_id`. A `cycle_progress_alarm: a check is still running` WARNING there means the alarm's own worker thread is blocked on transcript or queue I/O. No tool on this host shows the stuck coroutine's await chain: `py-spy dump --pid <pid>` shows thread stacks only, which helps when a worker thread is blocked, not when a coroutine awaits forever. Do not send SIGUSR1 for a stack dump: in fused-memory it starts a harness drain (`fused-memory/src/fused_memory/server/main.py::_register_drain_signal_handler`), which changes the state you are diagnosing. Do not restart without a diagnosis: a restart destroys the in-flight cycle and the evidence. The alarm never resolves its own record; `/recon-escalation-watcher` closes it once the run has advanced or ended. See `fused-memory/src/fused_memory/reconciliation/cycle_progress_alarm.py::CycleProgressAlarm` |
| A `durable_write_dead_letter` escalation appears (`esc-durable-write-dead-letter-N`, agent_role `fused-memory/dead-letter-guard`) | A durably-queued memory write exhausted its attempts and was **permanently abandoned** — `add_episode`, `add_memory`'s Graphiti leg, or a derived `mem0_classify_and_add` fact. The caller was already told it succeeded: the record's `reported_to_caller=` line says exactly what it was told (`add_episode` returned `status='queued'`; `add_memory` returned `stores_queued` containing graphiti), or says plainly that no synchronous claim was made — an `add_memory_graphiti` death carrying that neutral line came from `replay_from_store`, the operation's second producer, which has no caller and mints no `write_op_id`, so there is nobody to warn. One record folds every death sharing `(project_id, operation, error class)` — deliberately keyed on the error CLASS, not its message, because the esc-3561-3 errors carried a different uuid per write — so `dedupe_count` is the VOLUME, not the record count: 28 lost writes page once | Read **`post_execute` first**; it decides the remedy and the two are opposites. `True` means the backend write LANDED and only the post-write callback kept failing (`durable_queue.py::POST_EXECUTE_DEAD_PREFIX`), so a blind replay **duplicates** it — check `backend_ops` joined on `write_op_id`, never on `backend_ops.operation`, which is the literal `'add_episode'` for both the add_episode and add_memory_graphiti paths, before acting. `False` means the write never landed: `replay_dead_letters` is the safe default once the cause is fixed, `delete_dead_letters` only when the item is known unrecoverable. The escalation is self-sufficient for triage by design — corroborating PULL surfaces exist but are not substitutes: `dead_by_operation` on `get_queue_stats` / `memory_service.py::MemoryService.get_status`, and `reconciliation/queue_health.py::summarize_graphiti_queue_health`'s aggregate `dead_count`, both read the LIVE `write_queue` table and go to zero once `delete_dead_letters` sweeps the rows (that sweep had already erased 26 of the 28 rows in esc-3561-3). `dead_by_operation` is also GROUP-scoped, so a `project_id`-scoped call covers that project's Graphiti group only: a dead `mem0_classify_and_add` for the same project appears under group `mem0_<project_id>` or in the unscoped call, and `{}` from the scoped probe does not contradict the alarm. Anyone holding a `write_op_id` can read the durable per-write record via `write_journal.py::WriteJournal.get_write_op` (`terminal_status`/`terminal_error`, task 3582) |
| A `watcher_supervisor_down` L2 escalation appears (`task_id` `__watcher_supervisor__`, agent_role `orchestrator-watcher-supervisor`, born at L2) | The summary names the reason, and the effect depends on it; the detail says what stopped and how it recovers, and a different cause that starts while the L2 is open is appended to it as an amendment, so read the newest one. After a `watcher_crashloop` or `watcher_misconfigured` guard trip (`orchestrator/src/orchestrator/harness.py::Harness._check_watcher_guard`, which stops only the supervisor), or with `watcher_supervisor_enabled=false`, the escalation-watcher-auto supervisor is not running: no L1 is being triaged, and the digest stops too, because the supervisor loop writes it. After `cost_ceiling_watcher_exceeded` (the watcher cost ceiling, `orchestrator/src/orchestrator/harness.py::Harness._watcher_supervisor_loop`; the summary names the trailing-24h spend and the ceiling) the supervisor is alive but launches no rotation while that spend stays at or above `watcher_daily_cost_ceiling_usd`, and the digest is still written. None of these causes pauses dispatch: it keeps running unless the summary says `scheduler paused (...)`, an unrelated hold, so L1s accumulate untriaged while tasks run | Read the reason in the summary. For a guard trip, read the `Escalation-watcher-auto ... guard tripped` ERROR and the rotation lines before it in the orchestrator unit's journal, fix the cause, then restart the orchestrator; for the flag, re-enable it and restart. For the cost ceiling nothing is required: rotations resume and the L2 closes by itself once the spend falls under the ceiling; to resume sooner, raise `watcher_daily_cost_ceiling_usd` and reload the config (`mcp__escalation__reload_config`, green tier). Triage the pending L1s meanwhile. Once the supervisor runs, the L2 resolves itself at the next healthy rotation, drained rotation or drained poll while no pause holds; while any scheduler hold stands it stays open, and while `watcher_supervisor_enabled=false` nothing resolves it, so dismiss it if the disable is intended |
| A `watcher_drained_claim_disputed` L2 escalation appears (`task_id` `__watcher_supervisor__`, agent_role `orchestrator-watcher-supervisor`, born at L2, category `design_concern`) | An escalation-watcher-auto rotation ended with `exit_reason=drained` while an L1 that was already actionable at its launch was still actionable after it exited; the summary names those L1s and the detail the rotation's session id, duration and launch time. An L1 that only became actionable after launch (a new filing, a triage ack gone stale, an amend newer than its ack) is a late arrival, not a dispute: the supervisor relaunches at once and files nothing. A drained claim the queue contradicts is the charter-loss signature (`plans/resume-charter-loss-remediation-prd.md` INV-3). The supervisor refused the guard bypass and treated the exit as an unmarked one (`orchestrator/src/orchestrator/harness.py::Harness._report_unhonoured_drained_claim`): a `watcher_misconfigured` fast exit when shorter than `watcher_misconfigured_min_rotation_secs`, so repeated fast disputes trip that guard, and otherwise a healthy clean exit | Find that rotation's transcript with the session id the detail names (`python3 scripts/locate_session_transcript.py <session-id>`) and read why its drain saw nothing, then check the named L1s and triage them. The watcher cannot auto-close this category; resolve it yourself once explained |
| A `watcher_drained_exit_storm` L2 escalation appears (`task_id` `__watcher_supervisor__`, agent_role `orchestrator-watcher-supervisor`, born at L2) | At least `watcher_drained_exit_alarm_threshold` (default 20) honoured `exit_reason=drained` rotations (corroborated, or racing an L1 that became actionable after launch) ended within `watcher_drained_exit_alarm_window_secs` (default 3600); the summary names the count and window. Drained exits bypass the `watcher_misconfigured` guard, so this alarm is their only bound. It is never a trip: the supervisor keeps running | Either an L1 arrival storm (each L1 launching a rotation that drains it: look at what is filing L1s) or a rotation claiming drained too readily (read recent rotation transcripts). Tune both keys with `mcp__escalation__reload_config` (green tier); resolve the L2 once explained |
| A reviewer verdict carried `note_dispositions` that were not applied: the info note is still pending after the review, or was later closed by the router or promoted instead of carrying the reviewer's class | One of four mechanisms. (i) The workflow rejected the entry: `orchestrator/src/orchestrator/escalation_router.py::reviewer_note_refusal` admits only a pending, router-owned info L0 of the reviewed task that is agent-filed, not mechanical, and not already held on a curator ticket, so an unknown id, another task's record, a non-info or eval-lane record, a harness or mechanical notice, or a router-disabled config is refused; a refusal logs the WARNING `info-l0-router: rejected the reviewer disposition` with the reason and emits `info_l0_dispositioned` with class `rejected_disposition`. (ii) `work` never closes a note, by design: it stamps the reviewer mark (triaged_by `reviewer-comprehensive/workflow`) and the exit router converts the note. (iii) The verdict was lost or errored, so nothing was applied: `TaskWorkflow._salvageable_verdict_payload` drops a malformed payload whole, and an ERROR verdict carries no dispositions (`orchestrator/src/orchestrator/review_payload.py::normalize_review`). (iv) Applying raised, which logs an exception and emits class `router-error` | Read the task's `info_l0_dispositioned` events (`class`, `reason`) and the journal WARNING to see which case applied. Nothing needs repairing, and a pending note must not be hand-closed: the exit finalizer, or the orphan reaper or startup amnesty, routes it, which is the designed backstop (`plans/info-l0-disposition-router-prd.md` boundary row 17). A `convert_to_task` L1 under `harness-info-l0-router` with reason `router_error` means the router already dismissed the note (`orchestrator/src/orchestrator/escalation_router.py::_promote` dismisses before it files the L1), so act on that L1, not the note. If the journal shows the ERROR `could not file its fallback L1`, the note is dismissed and its text survives only in that log line. A recurring (i) for the reviewer's own notes points at a briefing/eligibility mismatch; file it against `reviewer_notes` / `reviewer_note_refusal` |
| A `legibility census commit did not land`, `legibility census refused by its landing gate` or `legibility trickle codebook commit failed` escalation, or one that repeats nightly | The target's pre-commit hook or the census landing gate (direct route), or the merge queue (queue route), refused a machine-written legibility write, which was quarantined and rolled back | [§12 Unlanded legibility writes and the quarantine](#unlanded-legibility-writes-and-the-quarantine) |
| An orchestrator unit restarts every ~100 s | A startup step, or a crash site between steps, raises a process-killing fault on every start (a `BaseException` such as `SystemExit`, or a fatal step's refusal), so systemd's `Restart=` loops the unit. A non-fatal step that raises an ordinary `Exception` is reported on `orchestrator-startup-<step>` and skipped instead, and does not loop | `journalctl --user -u orchestrator-<name>.service` for the traceback. Then `sqlite3 <project_root>/data/orchestrator/runs.db "SELECT run_id, started_at, startup_completed_at, exit_reason FROM runs ORDER BY rowid DESC LIMIT 10"`: `startup_crash:<site>` names the step, or `before-first-step` / `after-<step>` for a crash between steps; `cancelled` is a SIGTERM; `startup_completed_at` is written the moment startup finishes (`orchestrator/src/orchestrator/run_store.py::RunStore.mark_startup_completed`), so a NULL `exit_reason` with it set is a start that came up: still live, returned cleanly, or killed later (SIGKILL included). Both NULL is a start still in startup, or one killed before it came up, unless the journal shows the WARNING `Failed to record startup completion for run <run_id>`: that start came up but its stamp failed (`orchestrator/src/orchestrator/harness.py::Harness._stamp_startup_completed`). `cat <project_root>/data/orchestrator/startup_failures.json` shows the current streak. After 3 consecutive crashes at one non-fatal step, the next start skips that step and files the born-at-L2 `orchestrator-startup-crash-loop` (`orchestrator/src/orchestrator/startup_steps.py::page_crash_loop`); a fatal step, or a crash outside any step, still runs and pages the same way. The `finish_startup` of a start that comes up clears the journal, so fix the cause before the next restart. A crash the process cannot record itself (SIGKILL, an import error) is the [§8](#8-fleet-redeploy--watchdog) watchdog's `orchestrator-crash-loop-<unit>` page instead |
| An agent reports its `plan-tools` or `verdict-tools` tools absent, or a task blocks with "required MCP server(s) [...] never registered" | The Claude CLI dropped a per-invocation stdio server that missed `MCP_TIMEOUT` (60000 ms code default; see [The MCP connect limit](#the-mcp-connect-limit-mcp_timeout)) or exited at startup, and it reports no MCP status of its own. The run's watchdog stops a session as soon as its own transcript lists a required server in a `deferred_tools_delta`'s `failedMcpServers` (kill regime `mcp_connect_failed`; an optional server such as `reify-debug` never triggers it); a session that ends without the server is caught afterwards from its transcript. Either way `TaskWorkflow._invoke` resumes the SAME session with a reconnect prompt, up to `orchestrator/src/orchestrator/session_mcp_registration.py::MCP_RECOVERY_MAX_ATTEMPTS` sessions, and once a resume registers the server it dismisses the agent's own pending `infra_issue` escalation that names it. A `.claude.json` showing `mcpServers: null` is expected and is NOT evidence: `--mcp-config` is a temp file | Read the task's `mcp_server_unregistered` events, one per session that lost a server. `attempt` counts sessions; `path` is `startup_poll` (the watchdog stopped it) or `post_session` (caught afterwards); `error_codes` gives the CLI's `errorCode` per server (`CONNECT_TIMEOUT` is a slow start, `CONNECTION_CLOSED` a server that crashed at startup, null when the transcript gave none); `resumed` says whether the workflow resumed that session. A run that failed with "required MCP server(s) [...] never registered" ends with a `resumed: false` event: the attempts ran out, the prompt builder declined the resume, or the backend cannot resume. Then read the CLI's own connect log at `~/.cache/claude-cli-nodejs/<cwd with / and . as ->/mcp-logs-<server>/<timestamp>.jsonl`, matching the session by each line's `sessionId` field: "connection timed out" is a slow start, `CONNECTION_CLOSED` is a server that crashed at startup. Go straight to the worktree's own subdirectory; never glob the whole cache dir, which holds ~19k entries |
| Cross-process identity holds: a maintenance script or MCP identity tool refuses with `IdentityLockBusy` naming a holder pid; `get_queue_stats` shows `foreign_hold` (scoped call) or `foreign_holds` (unscoped) for a group; the fused-memory server log (`journalctl --user -u fused-memory`) shows a `queue_foreign_hold_alarm` WARNING; or a fused-memory script exits with `QueueNotServed` | Identity changes take a host-wide per-group hold, a listening abstract Unix socket that the kernel releases when its holder dies (`fused-memory/src/fused_memory/backends/identity_holds.py`). `foreign_hold` `{pid, state, since}` means the durable queue's worker is deferring that group's writes because another process holds the group; the deferral holds no write slot and spends no attempt (`fused-memory/src/fused_memory/services/foreign_hold_deferrals.py`). `QueueNotServed` means a FULL maintenance opening found a queue folder no server has ever started (no `served_by` stamp in its `queue_meta`), typically a script run from a worktree's own environment, whose `data/queue` no server drains (`fused-memory/src/fused_memory/maintenance/_utils.py::QueueNotServed`) | Read the holds from the main checkout with `.venv/bin/python -m fused_memory.maintenance.identity_holds status`: one line per held name, ending `pid N (state S)`. A live holder in state `T` is stopped, not stale, and nothing breaks its hold automatically (PRD D7): resume it with `kill -CONT <pid>` or end it with `kill <pid>`, then check that `status` no longer lists it. A dead holder needs nothing: the kernel has already released its hold. For `QueueNotServed`, re-run the script from the main checkout's environment, whose queue the server serves, or use its read-only (READS) mode. Never stamp a queue folder by hand. Design: `plans/fm-cross-process-identity-exclusion-prd.md` |

---

## 11. Cost & capacity

**Daily cost ceilings** — two trailing-24h USD trip wires. The watcher
ceiling suspends the escalation-watcher supervisor's rotations
(`cost_ceiling_watcher_exceeded`, filed as the born-at-L2
`watcher_supervisor_down` escalation) and never pauses dispatch; rotations
resume by themselves once the spend falls under it (task 14413, ruling at
gate 14412). It is **green-tier**: raising it and reloading resumes rotations
at the next poll. The orch-wide ceiling pauses the scheduler
(`cost_ceiling_orch_exceeded`) and is **restart-tier** (not in the hot-reload
allowlist — unlike the per-role `budgets.*` knobs, which are green-tier; when
in doubt, check `applied`/`restart_required` on your reload call, per
[§6](#6-config-reload-vs-restart)):

| Knob | Default | Scope |
|---|---|---|
| `watcher_daily_cost_ceiling_usd` | `500.0` | All `escalation-watcher` (L1 auto-triage) invocations for the day |
| `orch_daily_cost_ceiling_usd` | `10000.0` | All orchestrator invocations (every role) for the day |

**Multi-account failover (`usage_cap.*`)** is on in every shipped config. A
pool whose roster resolves no token is EMPTY, and every invocation then raises
in `UsageGate.before_invoke`: the gate never adopts the operator's `~/.claude`
login unless told to (ruling 2026-11-01, task 8161). A
`usage_cap.accounts_file` that names no file is not a silent empty pool: it is
refused at config load (`shared/src/shared/config_models.py::UsageCapConfig`,
task 6628). On a unit that means a startup crash loop whose journal names the
path, and a hot reload that would load it is refused. A single-user setup has two
supported routes: `usage_cap.enabled: false`, or
`usage_cap.fallback_to_default_credential: true` (interactive or single-user
only: the whole fleet then rides that login). The pool
(`usage_cap.accounts_file` → an external YAML of `oauth_token_env` entries
resolved from `.env`) gives the orchestrator per-account failover when
one account gets capped, plus the per-(account, model) scoped-cap
dimension described in [§7](#7-model-routing). This whole block is
restart-tier, not hot-reloadable.

**Scheduler holds.** Dispatch is held while any hold is active, with at
most one hold per pause class (`operator`, `cost_ceiling`, `no_landings`).
Park-stop, the EWA and the watcher guard escalate and never hold (tasks
4688, 4687 and 6473); a legacy `watcher_guard` row left in `runs.db` is
declined and cleared at restart. `mcp__escalation__resume_scheduler` clears ONE class: the
default is `operator`, the class `halt_scheduler` sets; pass `pause_class`
to clear `cost_ceiling` or `no_landings`. Its reply lists
the surviving `active_holds`, and dispatch resumes only when that list is
empty. Resolving the `__scheduler__` L1 releases the automatic holds but
never an operator hold. `get_scheduler_state`'s `active_holds` shows the
whole set. Check `get_pending_escalations` before clearing an automatic
hold, so you triage its cause rather than resuming blind.

### The allowance reserve (`reserve:` in `config/usage-accounts.yaml`)

The shared accounts file names one account, `max-h`, as a reserve (design:
`plans/allowance-reserve-by-account-prd.md`; rulings Leo 2026-11-16, amended
2026-11-17). Until 36 hours before its Monday 21:00 UTC reset, `max-h` serves
only `pinned`, `critical` and `high` tasks, essential calls and reconciliation.
From then until the reset it serves everyone, and is tried first. `max-b` stays
listed too (ruling 2026-10-06: never disabled or commented out).

- **It takes effect per process.** The accounts file is read only at process
  start, so each orchestrator, the memory service (its curator and its
  reconciliation) and the nightly jobs pick the block up at their next
  restart. Until the next redeploy
  ([§8](#8-fleet-redeploy--watchdog)) the fleet is mixed.
- **Turning it off.** Remove the `reserve:` block from the accounts file and
  restart. `max-h` stays listed and returns to being an ordinary last-in-order
  account. To stop admitting pinned work only, remove `pinned` from
  `admit_tiers`. To stop admitting reconciliation only, remove `reconciliation`
  from `admit_background_roles` and restart fused-memory: reconciliation then
  steps aside again while the reserve refuses it (PRD D13).
- **What is admitted.** A task with an operator pin, and the unfinished
  prerequisites of one (task 9939). A pin set by the starvation watchdog
  does not admit a task, because that pin is dropped the moment the task
  starts; such a task is judged by its own tier. Reconciliation, through
  `admit_background_roles: [reconciliation]` (Leo's ruling 2026-12-17, task
  14415): all its stages (`memory_consolidator` and `task_knowledge_sync`
  included), its judge and its verifier. Like any admitted caller it reaches
  `max-h` only once every other account is capped. Other background work
  (evals, the nightly jobs, a caller that declares no class) and `medium` and
  `low` tasks are still held.
- **A held task** keeps its fairness parks. A held pinned task loses its pin
  reservation.
- **Report** (delivered by task 10433).
  `scripts/allowance_reserve_report.py` prints one section per
  reserve week (reset to reset). `--state --since TIME` prints only the state
  each store's process last reported, and exits non-zero if any store has no
  `active` row newer than `--since`: use it to see which processes have picked
  the block up. Reconciliation's reserve spend is the week's
  `Reconciliation on max-h in the protected window` line. Its gate records to
  the memory service's store, so pass
  `--store /home/leo/src/dark-factory/data/reconciliation/curator_events.db`;
  without it the line reads `not read`, never a count.
- **Events.** In each caller's `account_events`: `reserve_config` (`active` or
  `invalid`, with the next reset and release), `reserve_wait_started` and
  `reserve_wait_ended`, `reserve_served`, `reserve_schedule_drift` and
  `reserve_account_unavailable`. In the orchestrator's event store:
  `dispatch_reserve_hold`, `reserve_slot_wait` and `run_slots_opened`, one row
  per process start with its general slot count, which the report's
  "every slot held" is measured against.

Check what the live file says, from the repo root. It prints the details the
`reserve_config` event records (state, reason, next reset, release time), or
`no reserve: block` when the block is absent or the file does not resolve.
From a Wednesday the release is a Sunday at 09:00 UTC; a `release_at` in the
past means the reserve is released now, until `next_reset`:

```bash
uv run --project shared python -c "from datetime import UTC, datetime; from shared.config_models import UsageCapConfig; from shared.account_reserve import config_event_details; r = UsageCapConfig(accounts_file='config/usage-accounts.yaml').reserve; print(config_event_details(r, datetime.now(UTC)) if r else 'no reserve: block')"
```

### What caused an agent session

Every task-scoped agent session writes one `invocation_end` row to `runs.db`,
and since task 12339 its `data['trigger']` says what caused the session. The
shape and the closed vocabulary (`TriggerKind`, `SpawnSite`, `SITE_KINDS`) are
`shared/src/shared/session_trigger.py::SessionTrigger`. The payload is flat: the
`kind`, its references, the `site` that started the session, and
`resumed_session_id`. A row without a `trigger` predates task 12339. It reads
as *not recorded*, never as `first_attempt` or `unclassified`.

| Kind | What started the session | References |
|---|---|---|
| `first_attempt` | the task's forward path, before any rework | none |
| `task_verify_red` | a red task verify, answered by the debugger | `event_id`: the `task_verify_red` row |
| `review_issues` | review issues: blocking ones replan, then the implementer runs; suggestions are amended | `review_cycle`, and `event_id`: the `review_completed` row when one exists |
| `merge_red` | a blocked merge, whose L0 the steward answers | `merge_request_id`, and `event_id`: the `merge_blocked` row |
| `escalation` | an escalation: the steward handling it, or the implementer resumed after its ruling | `escalation_ids` |
| `conflict` | a merge conflict, answered by the merger | `merge_request_id` at `merger_conflict`; `event_id`, the `dispatch_base_conflict` row when one exists, at `merger_settle` |
| `unclassified` | no recordable cause: a dry-run unblock investigation, the contested scope-drift follow-up, an escalation resume with no known ids, a resume whose sidecar recorded no trigger | none |

**The pass cause.** Forward-path sites, such as the architect planning or
revising, implementer iterations, the judge and the reviewers, record the task's
current pass cause, not a cause of their own. That cause is `first_attempt`
until a rework cause replaces it: review issues, an escalation resume or a
blocked merge. It is persisted as `session_cause.json` in the task root, so it
survives a redispatch.

**Resumes.** A resumed session records the trigger of the session it resumes,
plus `resumed_session_id`. That covers a crash-recovery resume from the
`agent_session.json` sidecar, the progress-timeout ceiling-kill resume and the
MCP-loss recovery resume. The sidecar has carried the trigger since schema v3,
so a sidecar written before that resumes as `unclassified` at
`resume_without_recorded_trigger`. A resume vetoed for a lost transcript
dispatches fresh and records its call site's own trigger.

**Revalidation.** A requeue revalidation records `architect_plan_revision`. A
growth revalidation (task 5732) records `architect_growth_revalidation`, and so
does its done-step integrity remedy pass.

**Reading it.** `scripts/session_trigger_spend.py` is strictly read-only. Its
queries are `shared/src/shared/runs_read/session_triggers.py`.

```bash
python3 scripts/session_trigger_spend.py task <TASK_ID> --project-root <MAIN_CHECKOUT>
python3 scripts/session_trigger_spend.py caused-by --event-id <ROW_ID> --project-root <MAIN_CHECKOUT>
python3 scripts/session_trigger_spend.py caused-by --escalation-id <ESC_ID> --project-root <MAIN_CHECKOUT>
python3 scripts/session_trigger_spend.py caused-by --merge-request-id <REQUEST_ID> --project-root <MAIN_CHECKOUT>
python3 scripts/session_trigger_spend.py caused-by --review-cycle <N> --task <TASK_ID> --project-root <MAIN_CHECKOUT>
```

`task` prints the sessions, cost, duration and tokens per kind, plus a
`not recorded` line. `caused-by` lists the matching sessions with role, site,
cost, duration and tokens. `--db <runs.db>` replaces `--project-root`, and
`--json` emits one object. Exit 1: no session matches. Exit 3: the path is not a
readable `runs.db`, or a row breaks the trigger invariants.

### Per-write telemetry (duration + tokens)

Every Layer-2 `backend_ops` row in the fused-memory write journal records how
long its backend call took. Every graphiti write that ran the LLM extraction
pipeline also records the tokens its LLM client recorded for it. To read both
per write:

```bash
uv run --frozen --project fused-memory python \
    fused-memory/scripts/telemetry_query.py --since 2026-10-04T00:00:00Z --limit 50
```

It prints one JSON object per row, most recent first. `--since` is the lower
`created_at` bound, any ISO-8601 timestamp (a naive one is UTC), and defaults to
24 hours ago. `--limit` defaults to 50. The script runs
`fused-memory/src/fused_memory/services/write_journal.py::OPERATOR_TELEMETRY_QUERY`,
the only copy of the SQL, over a read-only connection. The query range-seeks
`idx_bo_created`, so it is safe against the serving instance's live journal.
That journal is the script's default `--journal`:
`/home/leo/src/dark-factory/data/reconciliation/write_journal.db`. A journal
that no serving instance has opened since this column shipped has not been
migrated yet, and the script reports `no such column: bo.duration_ms`.

How to read the columns:

- **`duration_ms`**: NULL means the row predates the column, since it is not
  backfilled. A value is the measured backend-call time in milliseconds. It
  excludes durable-queue wait and identity-lock wait, so it is the backend's
  own latency.
- **`input_tokens` / `output_tokens` / `total_tokens` / `llm_calls`**: populated
  only on graphiti writes that ran the LLM extraction pipeline (`add_episode`
  and `add_memory_graphiti`). They are NULL everywhere else, including on every
  historical row. Attribution is exact: each write is credited by asyncio
  context, so concurrent writes sharing the one LLM client do not bleed into
  each other. What gets credited is what upstream graphiti's client records,
  which is not every token spent. On the OpenAI-shaped arms (the shipped
  `openai` default and both `openai_generic` modes), a call records only its
  successful attempt, as one `llm_calls`. An attempt that failed validation and
  was re-prompted is not counted, and a call that exhausted its retries records
  nothing. So on a retried or failed write these columns under-count the real
  spend. Other providers follow their own upstream client's accounting.
- **`operation`** comes from `write_ops`, joined through `write_op_id`, so
  `add_episode` and `add_memory_graphiti` stay distinct.
  `backend_ops.operation` reads `add_episode` for both.

### Rejected add_memory writes (`rejected_writes`)

The same write journal,
`/home/leo/src/dark-factory/data/reconciliation/write_journal.db` (the server's
`reconciliation.data_dir`), has a `rejected_writes` table. Each row is one
add_memory write that a gate soft-blocked: the full submitted content and
metadata, the project and agent, the session where it is known, which gate
refused it, and what the caller was told.

- **`gate`** holds one of the nine
  `fused-memory/src/fused_memory/services/rejected_writes.py::RejectingGate`
  values: `mcp_markup` (the boundary markup guard), the six recon and flag
  gates in the add_memory tool body, `topic_cluster` and `near_duplicate`.
- **`refusal`** is the JSON block or guard payload the caller received, and
  **`error_type`** is its `error_type`. `near_duplicate` rows also fill
  `matched_memory_id` and `similarity` (the cosine the block reported).
- **`mcp_markup`** rows are recorded at the dispatch boundary, before the
  add_memory body runs. Their `category`, `project_id`, `agent_id`,
  `session_id` and `metadata` are what the caller sent or, for a parameter the
  leak swallowed into the content, the value the guard recovered into
  `refusal`'s `repaired_call`. `project_id` is canonicalized as the tool-body
  gates record it, except a path-shaped one, which is kept as sent. `content`
  is always the raw submission. Unlike
  the eight tool-body gates they get no fallback from the MCP session: no
  client-name `agent_id` and no `mcp-session-id` `session_id`
  (`fused-memory/src/fused_memory/server/tools.py::_resolve_identity`), so a
  markup row's `session_id` is usually empty.
- The startup retention sweep never prunes the table
  (`fused-memory/src/fused_memory/services/journal_retention.py::TABLES_WITHOUT_RETENTION`).

In code, read it with `WriteJournal.get_rejected_writes(since=..., until=...,
gate=...)` or `WriteJournal.count_rejected_writes_by_gate(since=..., until=...)`
(`fused-memory/src/fused_memory/services/write_journal.py`). Ad hoc, a read-only
sqlite3 query works against the live journal; `created_at` is indexed:

```bash
sqlite3 -readonly /home/leo/src/dark-factory/data/reconciliation/write_journal.db \
    "SELECT gate, COUNT(*) FROM rejected_writes
     WHERE created_at >= '2026-12-01T00:00:00+00:00' GROUP BY gate ORDER BY gate"
```

To get a guard's false-positive rate without agent transcripts, read its rows'
`content` and `refusal` and judge each refusal. The two procedural_knowledge
guards (`topic_cluster`, `near_duplicate`) fire only where `write_triage` is
off. Production runs it on, and there an explicit Mem0-primary write is
redirected instead of refused, so expect few such rows.

---

## 11a. Verify-result cache

The verify-result cache replays a unit's recorded green instead of re-running
it, when the unit's spec hash and every keyed input are identical. It never
narrows a plan: the plan is computed exactly as without the cache, and the
cache only decides whether a planned unit executes or replays. Design, keys,
registry and amendments A1–A6 are in
[`plans/verify-result-cache-prd.md`](plans/verify-result-cache-prd.md); this
section is the operator surface only.

**Rulings.** R-cache-1 (Leo, 2026-09-19): a per-unit green replay is evidence,
not a skipped gate. R-cache-2 (Leo, 2026-11-14): greens serve across hosts. The
ruling text has one home, the PRD's § "Pre-conditions for activating"; read the
conditions there.

### Modes

`verify_cache` in `dark-factory-orchestrator.yaml`
(`orchestrator/src/orchestrator/config.py::VerifyCacheConfig`) holds one mode
per verify role. Each is its own green-tier reload leaf, so
`mcp__escalation__reload_config` applies a change without a restart.

| Key | Values | Default |
|---|---|---|
| `verify_cache.task_mode` | `off` \| `log` \| `on` | `off` |
| `verify_cache.merge_mode` | `off` \| `log` \| `on` | `off` |
| `verify_cache.remote_task_mode`, `verify_cache.remote_merge_mode` | `off` \| `log` \| `on` | `off` (arrive with task 9123, γ2) |
| `verify_cache.remote_candidates_per_unit` | int cap on shipped candidates per unit | arrives with task 9123 |
| `verify_cache.units_rust`, `verify_cache.units_infra`, `verify_cache.units_gui` | `off` \| `auto` | `off` |
| `verify_cache.units_spot_check_share` | share from 0 to 1 | `0.02` |
| `verify_cache.units_offline_recording` | list of `rust`, `infra`, `gui` | `[]` |

The `units_*` keys belong to the test-unit cache
([`plans/verify-result-cache-prd-a8-recorded-runs.md`](plans/verify-result-cache-prd-a8-recorded-runs.md)),
one switch per class of test unit: `auto` lets the registry's class state decide
how far that class acts, whatever the role modes say, and `off` forbids it.
`units_spot_check_share` does nothing until a later A8 leaf acts on it.

`units_offline_recording` lists the classes that are too expensive to trace in a
verify. Their units run untraced in every verify, and are recorded by an
offline-lane command instead, which the project adds to
`git.offline_lane_commands`:

```yaml
- name: verify-units-record-infra
  command: 'PROJECT_ROOT="$PWD" uv run --project /home/leo/src/dark-factory/orchestrator orchestrator verify-cache units record --class infra --config dark-factory-orchestrator.yaml -- <the command that runs the infra units>'
  names_tests: false
```

The command records the checkout that the configuration's `project_root` names,
and the lane runs it in its own worktree of the landed head. So the project's
configuration must let the entry move `project_root` there:

- `project_root` is templated on the variable the entry sets, as dark-factory's
  own is: `project_root: "${PROJECT_ROOT:/home/leo/src/<project>}"`.
- No `fused_memory.project_id` is declared. The id is derived from
  `project_root`, and a declared one that disagrees with the worktree's is
  refused when the configuration loads.
- `uv run --project` names the dark-factory checkout, which another project's
  worktree does not contain. In dark-factory's own entry a relative
  `--project orchestrator` runs the code of the landed head instead.

When it is not run in the checkout `project_root` names, it starts nothing and
exits 1, naming both. So an entry whose configuration still names the main
checkout fails, and does not record that checkout.

Do not set `DF_VERIFY_CACHE=off` on it, as the audit's entry does: it would then
record nothing. It exits 0 when it recorded, also when a unit failed; 77 (no
verdict) when there was nothing to do, because the class is off or not listed or
the cache is off by rule; and 1 when it was to record and could not, which its
printed lines explain. That includes a run in which units passed and none was
recorded, unless the policy never traces them; the lines count the units that
were not recorded by reason. The project command's own output is in
`data/orchestrator/verify_units/offline-<class>.log` of the main checkout,
replaced at each run.

The role modes mean:

- `off`: no decision, no recording.
- `log`: every unit still runs and its green is recorded; a unit whose key
  matched a recorded green is stamped `would_hit`. A matched unit that then
  runs red is stamped `ran_red` with the matched green's `evidence_event_id`:
  a red the cache would have landed
  (`orchestrator/src/orchestrator/verify_evidence.py::VerifyUnit.would_have_leaked`).
  Nothing is replayed.
- `on`: a matching unit is replayed and not run.

Each mode rolls out `off` → `log` for three days → `on`, per role and (once
γ2 lands) per remote mode, each with its own three-day `log` window.

**Task and merge are independent values.** The task role may go `on` before the
audit (task 5655) lands while the project's merge gate runs
`merge_verify_breadth: "full"` (the default): that gate still runs every unit a
task-role replay skipped, so a task-role false hit cannot land a red on main. A
project set to `scoped` keeps `task_mode` behind the audit too. The merge role (and `remote_merge_mode`) stays
behind the audit: `merge_mode: on` waits for task 5655 and task 9094.
`orchestrator/src/orchestrator/merge_lane/gates.py::_type_covered_modules`
counts a `cache_hit` type unit as coverage, so a replayed pyright unit is not
re-checked by the pre-advance unscoped type gate; only the audit, which runs every
module's lint and type legs since task 9094, catches its leak. Before flipping a role
to `on`, check its `log` window for a `ran_red` unit carrying an
`evidence_event_id` for a cause the branch's own diff explains; spurious reds (infra kill, worker crash,
deploy clock, known load flake) do not block the flip.

A remote dispatch (verify on a `verify_runners` host) runs under the more
conservative of the role's mode and the remote mode, so a runner never replays
while the role is still in `log`. A runner's own config cannot turn replay on:
the mode and the kill-switch state ride the dispatch. The runner decides against
a view of recorded greens the dispatcher ships; the dispatcher re-reads the
registry before it uses a returned hit. These keys arrive with task 9123; until
it lands, a remote dispatch carries no view and every cacheable remote unit
reports `unavailable` (see "Reading a verify event" for the units that do not).

Current state: `orchestrator verify-cache status --config <path>` prints each
role's mode, the registry's recorded greens by tier, and the kill switch. It is
read-only and never creates a registry.

### Reading a verify event

`merge_verify` and `workflow_verify` events carry `plan_hash`, `cache_mode` and
`units: [{unit, tier, key, outcome, evidence_event_id, reason}]` (shape:
`orchestrator/src/orchestrator/verify_evidence.py::VerifyUnit.to_dict`). A unit's
`key`, `evidence_event_id` and `reason` can be null. `plan_hash`, `cache_mode`
and `units` are all null on a verify with no verdict
(`orchestrator/src/orchestrator/verify_evidence.py::verify_event_fields`);
`plan_hash` is also null when no plan ran, and `units` when the result recorded
none (an older remote's). The pre-merge re-verify emits its own
`workflow_verify` row, distinguished by its site. Both events also carry
`test_unit`, what the test-unit cache did in the verify; its fields are under
"Red task verifies and the green that follows".

| Unit outcome | Meaning |
|---|---|
| `ran_green` / `ran_red` | The unit executed; nothing was replayed. Without an `evidence_event_id` there was no cache involvement (`off` mode, a miss, or a never-cache class), or the red ran under an `unavailable` or `disabled` decision, which the unit's `reason` names. In `log` mode a `ran_red` may carry `evidence_event_id`, naming the green a replay would have served: that unit is a leak the cache would have landed (`VerifyUnit.would_have_leaked`) |
| `cache_hit` | Replayed, not run. `evidence_event_id` names the verify event whose green it replays; that event names the host that ran it, so a cross-host replay is traceable through it |
| `would_hit` | `log` mode: the key matched a recorded green, and the unit ran anyway and passed. A matched unit that ran red is a `ran_red` with `evidence_event_id` (row above) |
| `unavailable` | The cache could not decide, and the unit ran and passed. Causes include no registry on this host, an unreadable registry, a code identity its keys need was missing, a working copy that differed from HEAD, a toolchain (venv, lockfile) that could not be read, and a decision that itself failed (`orchestrator/src/orchestrator/verify_cache/replay.py::plan_replay`, `orchestrator/src/orchestrator/verify_cache/policy.py::decide`). The unit's `reason` names the actual cause and is the authority. A red is `ran_red`, with no `evidence_event_id`. It is never an error |
| `disabled` | A decision, never an event value. Under the kill switch every unit runs, and a cacheable unit shows as `unavailable` if green or `ran_red` if red, the unit's `reason` naming the disable deadline (`orchestrator/src/orchestrator/verify_cache/policy.py::_decide`) |

Some units are settled before the registry or the kill switch is read, so they
show plain `ran_green`/`ran_red` under the kill switch and on a host with no
registry alike:

- every unit of a role in `off`, which decides nothing
  (`orchestrator/src/orchestrator/verify_cache/replay.py::plan_replay`);
- a never-cache module's units, settled as misses
  (`orchestrator/src/orchestrator/verify_cache/policy.py::_decide`);
- a unit with no planned run, whose `reason` begins `not keyed:`
  (`orchestrator/src/orchestrator/verify_cache/replay.py::ReplayPlan.settle`).

The last two show `unavailable` only when the whole verify could not be keyed
(a dirty working copy, an unreadable toolchain, a missing code identity).
Elsewhere in this section a "cacheable unit" is any other unit.

A **no-verdict naming an unbacked cache hit** (γ2) means a remote runner
returned a `cache_hit` for a `(unit_id, key)` the dispatcher's registry does
not hold. The dispatcher refuses the whole result as a no-verdict
(`orchestrator/src/orchestrator/verify_runner.py::RunnerUnavailable`) and the
existing re-dispatch path runs it again with a fresh view, so the same unbacked
hit cannot recur. It needs no action; repeated no-verdicts on one runner are the
signal to look at that runner's toolchain or registry sync. Arrives with task
9123 (γ2); until then no green crosses hosts.

### Cross-host replay

A green recorded on any host serves any host whose own computed key is equal
(R-cache-2, Leo 2026-11-14; PRD § Amendment — 2026-11-14, A6). The runner's name
is not a keyed input. Each runner computes its keys from its own worktree and
toolchain, so a host whose interpreter, lockfile, pyright, ruff or `verify_env`
overlay differs has a different toolchain fingerprint and misses. Whether the
two hosts' fingerprints are equal today has not been measured; the remote `log`
window shows it, as a remote `would_hit` unit whose evidence event ran on another
host. Arrives with task 9123 (γ2); until then no green crosses hosts: a runner
reaches no registry, so its cacheable units report `unavailable` and nothing it
runs is recorded.

### Audit, observation, report, recording and census lanes

Each is a `LaneCommand` entry on `git.offline_lane_commands`, run by the
offline lane at idle nice against the latest landed head. The lane coalesces:
heads that land while a pass runs collapse into one re-run at the then-current
head, so an intermediate head gets no pass of its own
(`orchestrator/src/orchestrator/offline_lane.py::OfflineLaneWorker`). The
table names the task that landed each command.

| Lane command | Task | What it does |
|---|---|---|
| `verify-cache-audit` | 5655 (ε) | Switched off 2026-12-10 (task 13559, Leo's ruling): the cache replays nothing yet, so the audit protects no replay; stage 1's observed pass is the separate `verify-cache-observe` command. When enabled, runs every module's test, lint and type legs uncached (`DF_VERIFY_CACHE=off`) at the head each lane pass runs from (above). A red lint or type leg (exit 1, violations found) is named `<module>::__leg__.py::<leg>`, and a narrowed confirm reruns that whole leg; a leg exiting 2 or more checked nothing (a failed `uv` spawn, a pyright config error), so, like a timed-out leg, it names no failure and withholds the summary. A red attributable to a `cache_hit` unit evicts that unit's entries, bumps the streak and returns the leak record as an evidence note; the lane renders it into the fix task it files once the red persists. A repeated pass of the same leak is counted once. A red pass's confirm reruns only the detect's failing tests (`confirm_appends_ids`: `audit-run <module>::<node id> ...`, task 12491); `scripts/offline_lane_soak_report.py --command verify-cache-audit` reports the command's duty in its `sub_run_hours` figure. Each run's per-module logs, and for a detect its pass record (the head, and each module test leg's CPU user and system time with how it ended), go to a new directory under the main checkout's `data/orchestrator/verify-cache-observations/`, never inside the lane tree, so the `log=` paths the report prints outlive the tree. Directories older than 30 days are pruned at the start of each run, and a store that cannot be used leaves the run's exit status and report unchanged, with the reason in `store.log` of the run's fallback directory, a `df-verify-cache-audit-*` directory under the system temp dir that is pruned after the same 30 days (`orchestrator/src/orchestrator/verify_cache/observation_store.py`) |
| `verify-cache-observe` | 13323, 13326 | Stage 1's observed pass: `orchestrator verify-cache observe-run --every-hours 24`. It starts a pass only when no usable pass of its own has started in the last 24 hours, and otherwise exits at once, so it costs the lane nothing on the other passes. It reports to the observation store and never names a failing test to the lane. What a pass runs, the plain pass, its records and its switch are under "Stage 1" below |
| `verify-cache-report` | 13335 | Stage 1's report, run after the observed pass: it reads the observation store, runs no test, prints four tables and some figures, and files defect tasks itself. Its cadence, its exit status, its records and its switch are under "Stage 1" below |
| `verify-cache-record` | 5656 (ζ1) | Switched off 2026-12-07 (task 13119; see "Per-test recordings" below). When enabled, runs every module's test leg with per-test recording on (`orchestrator/src/orchestrator/verify_cache/record_run.py::run_record`). Only a green module is recorded, and its recordings replace that module's earlier ones wholesale. A red module's red tests are rerun alone and unrecorded, in the audit's narrowed confirm form: only those tests, serial, each under the confirm's per-test timeout and all under the module's unscaled timeout. So the rerun costs what the audit's narrowed confirm of the same tests costs, at most that timeout of lane wall time per red module. A module whose tests are red there too is reported `not recorded`, naming them, and left to the audit. A test red under recording but green rerun alone unrecorded fails the run (task 12728). The rerun differs from the recording session in isolation as well as in recording, so such a red may be order- or xdist-dependent rather than caused by recording. A red the run cannot rerun unrecorded, or whose rerun reaches no verdict, fails it too. Each fails the run alongside the recording failures (no verdict, no shard, a malformed shard, or an unreadable tree or registry), so the lane files its fix task. It consumes green runs only, so it does not wait for the audit |
| `verify-cache-env-census` | 13319 | The test-environment census: runs every module's suite, and each `cost-class-off-gate-*` entry, with `DF_TEST_TEMP_WORKDIR` and `DF_TEST_EMPTY_HOME` both on, and names the tests that fail only then (`scripts/verify_cache_env_census.py`, once a day by `--every-hours 24`). It exits 0 unless it could not run, and files a failing test itself only after two censuses running. Its record is under "Stage 1" below. It must stay after every `cost-class-off-gate-*` entry. Its switch is removing the entry, then a config reload, once both test-environment changes are on |

The audit plugs into the offline lane's red path through the `on_pass_outcome`
hook ([`plans/offline-lane-red-path-prd.md`](plans/offline-lane-red-path-prd.md)
§5.7). When the lane files a fix task and when it escalates are decided in that
PRD (D5, D11); the runbook is "The offline lane's red path" above. A red not
attributable to a replay (main was red anyway) returns no notes and takes that
path untouched. The blocker the audit files itself when it trips the kill switch
is under "Kill switch and re-enabling".

### Per-test recordings

Per-test work has two parts, and only the first is running. **Stage 1** observes
what each test reads and runs, to find the tests whose result a cache could not
key; it replays nothing and changes no verdict. **The recorder as built** is
switched off. Why, and what stage 2 decides, is in
[`plans/verify-result-cache-prd-a7-per-test.md`](plans/verify-result-cache-prd-a7-per-test.md)
(A7.2, A7.4, A7.7, A7.9, A7.21, A7.22); this section says what the code does.

#### Stage 1: what runs

- **One observed pass a day**, the lane command `verify-cache-observe`. The pass
  runs every module's test leg with the observer on, and runs again unobserved
  the tests that failed observed, to tell a defect of observing from a red or
  flaky test. Every seventh due pass runs plain, with no observer
  (`--plain-every`, default 7; task 13736): it takes that day's place, so it
  costs no extra CPU, and is the baseline for the report's cost of observing and
  for the rotating merge-test schedule's replay timing. The cache audit is off
  and does not observe.
- **The report after the pass**, the lane command `verify-cache-report`. It
  reads the store, runs no test, and runs on every lane pass; it files at most
  once per 24 hours (`--file-every-hours`).
- **The census, daily, until both test-environment changes are on**, the lane
  command `verify-cache-env-census`: it runs the suites with
  `DF_TEST_TEMP_WORKDIR` and `DF_TEST_EMPTY_HOME` on and names the tests that fail
  only then. What a test may rely on is
  [`docs/test-environment.md`](docs/test-environment.md).

A pass is **usable** when more than half of all the audit's modules (run or not)
completed their session and, for an observed pass, left observations
(`orchestrator/src/orchestrator/verify_cache/observation_store.py::usability`).
The due rule counts only usable passes, so a pass in which most modules timed
out neither ends the day's attempt nor counts toward the capstone, the milestone
that designs stage 2, due 14 days and 10 usable observed passes after its anchor
(`orchestrator verify-cache report --capstone-check`; plan A7.10). A pass
that was cut short is tried again, with at most two passes starting within 24
hours.

#### Stage 1: where the records are

All paths are under the main checkout.

| What | Where |
|---|---|
| The observation store: one directory per pass of `verify-cache-observe` (named `observed-…`, observed or plain), and per run of the audit when it is on, holding its logs, its observations, and its record `pass.json` (head, observed or plain, which command wrote it, each module's CPU, wall seconds and how it ended, the modules not run and why). Directories older than 30 days are pruned at the start of each pass | `data/orchestrator/verify-cache-observations/` (`orchestrator/src/orchestrator/verify_cache/observation_store.py`) |
| The report's run record: what its newest run read, each section's state and counts, the filing outcome and the keying | `data/verify_cache/report/last-run.json` (`orchestrator/src/orchestrator/verify_cache/stage1_report.py::report_record_path`) |
| The report's filing record: what it filed and when | `data/verify_cache/defect_filing/verify-cache-report.json` (`orchestrator/src/orchestrator/verify_cache/defect_filing.py::run_record_path`) |
| The census's records: one JSON file per census, with the dispatcher's result and each remote verify host's newest result or why it could not be reached | `data/verify_cache/env_census/` (`scripts/verify_cache_env_census.py`); its filing record is `data/verify_cache/defect_filing/verify-cache-env-census.json` |

#### Stage 1: reading the report

Every line it prints is a `# ` comment, so the lane reads no test id from it.
The four tables:

1. **Depends on what it should not.** Test defects: one row per site, with the
   tests it affects and their summed test time. A *site* is the innermost
   repository frame that made the access and is not a test guard's own wrapper;
   for load-time work, the module; for a file a child reads, the program and the
   path. **Filed:** one task per site, largest first by test time, at most ten new
   tasks per `--file-every-hours`, never the same site twice. A row over the cap
   reads `not yet filed`; a row whose path is under the user's home is `held`
   until the empty-home change has landed.
2. **Where the observer could not see.** A child whose trace was not final or
   could not be made, a route the tracer cannot wrap, an access the observer
   could not place or classify, an observer failure. **Printed, not filed.**
3. **Fails only under observation.** Tests that failed observed and passed
   unobserved (tool defects, or flakes). **Filed** once a test has been flagged in
   three observed passes running; from then on later observed passes deselect it
   from their observed legs (`--deselect`) and count it in the pass's
   `no longer observed: N`
   (`orchestrator/src/orchestrator/verify_cache/observed_pass.py::no_longer_observed`).
4. **On the widest key.** One row per fall-back place with the test time it
   reaches; a place that reaches 10% or more of a module's test time is marked.
   **Printed, not filed:** which places to fix is stage 2's decision.

After the tables come the key figures and the cost of observing, which compares
observed passes with plain ones only. A figure that was not measured prints its
state and reason rather than a number; with no plain pass yet the cost reads "no
producer has written here". The figures never change the report's exit status
and never feed filing. The report exits non-zero only when it could not read
what the passes wrote, and then files nothing.

#### Stage 1: switching each off

Each is a change to `dark-factory-orchestrator.yaml` followed by
`mcp__escalation__reload_config`; read the returned `applied` and
`restart_required` rather than the top-level flag.

| To stop | Edit |
|---|---|
| The observed pass (and, with it, the plain one) | set `enabled: false` on the `verify-cache-observe` entry |
| Only the plain pass | add `--plain-every 0` to that entry's command line |
| The report | remove the `verify-cache-report` entry |
| The census | remove the `verify-cache-env-census` entry |

#### Stage 1: a failure of the machinery never changes a verdict

The observed pass reports to the store and exits 0 when a usable pass ran to
its end, whatever its tests did; a failure seen under observation never reaches
the lane as a failing test. It does not fall back to an unobserved pass: if the
store is missing or cannot be read or written, the tree cannot be provisioned,
the observer does not start, or the pass ends unusable, it exits 1 naming no test, and the lane files it as a broken command.
A pass says so in its own output: `unusable: …`, `the observer did not start in
<module> (see <log>); the pass stopped there`,
`verify_cold_preprovision_command failed in <tree>; no module ran`, or `the pass
could not run: …` followed by why, for example `the pass could not run: the
store <path> cannot be read: …`. A module whose time limit no longer fits the
pass's budget is recorded in `pass.json` as not run, with the reason, and goes
first in the next pass.

The retry bound is two passes started within 24 hours without a usable one.
Until the window lets the next pass start, every lane pass prints `the pass did
not run: the retry bound is reached: …; the next may start <time>` and gives no
verdict: it exits 77 (see "A run that gives no verdict"), or 1 when run by hand,
without the lane's handshake. The refusal is no evidence of its own: a start
that failed was already red on its own lane pass, and a start that an
orchestrator restart cut short is not a failure
(`orchestrator/src/orchestrator/verify_cache/observed_pass.py::observe_run`).
When restarts keep interrupting passes, no task is filed. What you see is
`status=NO_VERDICT` lines for `verify-cache-observe` in the journal, pass
directories in the store with a `started.json` and no `pass.json`, and an old
start time in the report's `from the observed pass started …` line.

A real failure can wait too. The lane files at two counted passes, and a
no-verdict pass neither counts nor renews a held red. So when one start fails
and a restart cuts the next one short, the failure stays at one counted pass
while the bound holds and expires unfiled `red_unlanded_hours` after it, about
when the next pass may start. A task is then filed only once two later starts
fail. (When the cut start came first, one later failure is enough.) Before
reading `status=NO_VERDICT` lines as restarts alone, look above them for a
`status=FAIL` line for `verify-cache-observe`.

Of the store's own problems, only a failure to prune old pass directories lets
the pass go on: it is noted in `store.log` of the new pass's directory
(`orchestrator/src/orchestrator/verify_cache/observed_pass.py::_start_pass`). A
store that is missing, cannot be read, cannot start a pass or cannot take the
pass's record stops the pass with `the pass could not run: …` and exit 1
(`orchestrator/src/orchestrator/verify_cache/observed_pass.py::observe_run`).
The observed pass opens no fallback directory: the `df-verify-cache-audit-*`
directory under the system temp dir belongs to the audit alone
(`orchestrator/src/orchestrator/verify_cache/observation_store.py::open_run_directory`),
and the audit is off.

#### What the observer does not see

The observer sees accesses that pass through the entry points of
`df_pytest_interception.py` (its `_ENTRY_POINTS` is the full list), and a
child process's work through the child-trace shim. A child started by
`os.fork`, an `os.exec*`, `os.system`, `os.posix_spawn`/`os.posix_spawnp`, or
`_posixsubprocess.fork_exec` called directly is recorded, but its work is not
traced: Table 2 lists it as a `child started by a route the tracer cannot wrap`.
The observer does not see a route that does not pass through those entry
points, for example a file opened in C by a library, or I/O made by a finalizer
or signal handler while the interception layer is dispatching a call. Table 2
prints what it knows it missed; what it does not know it missed is not printed.
The routes the recorder as built cannot see are listed under "Known residuals"
below.

#### The recorder as built: switched off

As of 2026-12-07 (task 13119, Leo's ruling) the `verify-cache-record` lane command is switched off (`enabled: false`), so no new recordings are made: it recorded one small module and refused every other whole, while each run took 1.5 to 4.7 hours and slowed every offline-lane pass; existing `sampler` recordings stay in the registry and age out. Its code stays, because the test fixtures of the keyer a verify uses today make their recordings with it, and stage 2 decides that keyer. The **enforcement mode is gone**: task 13325 retired it, `df_verify_cache_plugin.py` no longer reads `DF_VERIFY_CACHE_ENFORCE_REPO_STATE`, and setting it arms nothing.

The `verify-cache-record` report prints, per module, one
`# <module>: recorded N` line, ending `, refused <reason>=<n> …` when any test
was refused; then, per test whose run saw an unkeyable input, one
`# unkeyable <module> <nodeid>: <reason>` line.
A module whose red tests are red rerun unrecorded too prints
`# <module>: not recorded: its session ended red (rc=N)`, then one
`#   FAILED|ERROR <module>:<nodeid> - <reason>` line per red test. Each of
these ends the run with exit 1:

- `# <module>: recording failed: M red under recording, green rerun alone unrecorded (rc=N, rerun log=<path>)`,
  then those tests' lines;
- `# <module>: recording failed: its red tests cannot be rerun unrecorded (rc=N)`,
  then one `#   <module>:<nodeid>: unrunnable (<reason>)` line per red test
  the audit cannot run;
- `# <module>: recording failed: its red tests reached no verdict rerun unrecorded: ended=<end> rc=N log=<path>`,
  then every red test's line, then the quoted end of the rerun's output.

Node ids are printed with `::` as `:`, so the lane lifts none of them.
`orchestrator verify-cache status` prints `recordings: <total> (<module>=<n> …)`.
A recording keys its test only while it is at most 30 days old and was
recorded under the current interpreter and uv.lock blob
(`orchestrator/src/orchestrator/verify_cache/recording.py::liveness`).

`record-run` writes a coverage rc per module
(`orchestrator/src/orchestrator/verify_cache/recording.py::coverage_rc`) and
sets `COVERAGE_PROCESS_START` to it, so coverage's installed `a1_coverage.pth`
starts ctrace coverage at interpreter startup, in pytest and in every xdist
worker. The root plugin `df_verify_cache_plugin.py`, which every test-root
conftest arms, records on that coverage and never starts coverage itself. A
recording keys its test by:

- its test file and conftest chain, by object id (as
  `orchestrator/src/orchestrator/verify_cache/tree_objects.py::keyed_ids` reads
  it: an executable or a symlink's id is led by its git mode, so a mode-only
  change moves it);
- the files it covered, by object id, including the setup of every fixture
  scoped wider than a test that is visible from it (defined in its file, or
  in a conftest whose directory holds it);
- its repository reads, by object id (a path absent when read keys as absent;
  a read through a symlink keys the link and also the file it leads to whenever
  either end lies in the repository, so a tracked link leading outside the
  repository and the scratch dirs is unkeyable), existence and stat probes (`os.path.exists`/`isfile`/`isdir`/
  `lexists`/`islink`/`getsize`/`getmtime`/`getatime`/`getctime`, `os.access`,
  `Path.exists`/`is_file`/`is_dir`/`stat`/`lstat`/`is_symlink`, and `os.stat`/
  `os.lstat` called by repository code) among them;
- each tracked repository directory it listed (`os.scandir`, `os.listdir`,
  and through them `os.walk`, `glob` and `Path.glob`/`rglob`/`iterdir`), by
  tree object id, so a file added there moves the key;
- the session reads, by object id: the root plugins, the ini file, files read
  at collection, and files a function body of which may have run at import or
  collection (see the one-line def residual below);
- the import print
  (`orchestrator/src/orchestrator/verify_cache/keys.py::import_print`) of every
  other imported module that is not a collected test module. The print keeps
  each function's name, signature (defaults and annotations included),
  decorators and docstring and drops its body, so a body-only edit reruns only
  the tests that ran it.

An unkeyable access at collection, or an import of an untracked repository
file, refuses every test of that shard as unkeyable. So does, for its test, a
listing of a repository directory git tracks nothing in, and a subprocess
that runs in the repository, runs Python (a child imports repository code
through the editable install), or names a repository path in its argv or in
`GIT_DIR`/`GIT_WORK_TREE`, wherever it runs. The observer sees subprocesses
started through `subprocess.Popen` (and so asyncio's subprocess transport),
`os.system` and `os.posix_spawn[p]`, through the shared interception layer
`df_pytest_interception.py`, which the cost-class raiser listens to as well.
The plugin hides its own environment contract from each test, so a test's
child processes neither record, replay nor observe; the set is
`df_verify_cache_plugin.py::_SESSION_ONLY_ENV`.
An access a test makes through a helper in `df_pytest_isolation.py` or
`df_pytest_child_env.py` (`run_in_new_session` and its siblings) is the test's;
their guard fixtures and hooks, which pytest calls, are attributed to no test.
Work a test hands to a thread or to the event loop (`asyncio.to_thread`, an
executor, a gathered Task under pytest-asyncio) is the test's too.
An access the observer itself cannot place (a relative path, or a spawn with no
`cwd`, after the test removed its working directory) is unkeyable; the call it
observed runs exactly as it would unobserved.

Known residuals:

- Function bodies run during a lazy first import inside a test are attributed
  to that test only.
- A shared fixture's teardown is attributed to the test whose teardown ran it.
- A test module's import-time side effects on other files' tests are not keyed.
- A listing of a tracked directory is keyed by its tree, so untracked or
  ignored entries there (`__pycache__`, a stray untracked file) are not keyed.
- A non-Python child that reads the repository without naming a repository
  path (a path it derives itself, or one passed on stdin) is not seen.
- `os.stat`/`os.lstat` called by library code are not probes (`realpath`
  lstats every ancestor of what it resolves), so a library helper without its
  own entry point in `df_pytest_interception.py` that stats a repository path
  on a test's behalf is not seen.
- A child forked without exec (`os.fork`, multiprocessing's fork context)
  carries no argv or cwd to key, so it is not seen.
- A call made on a thread while `df_pytest_interception.py` parses a call or
  runs any listener there (the observer's own bookkeeping: resolving a path,
  probing whether it exists, locating a spawned program; the cost-class
  raiser's PATH search) is recorded by no one: that layer's per-thread
  dispatch guard is the mechanism. A test that has installed its own wrapper
  over `os.stat`/`os.lstat` still sees those calls. So I/O that a finalizer, a
  signal handler, or a user object's `__fspath__` or `Mapping`/`Sequence`
  method runs in that window on that thread is not observed.
- While a test's own wrapper over `os.stat`/`os.lstat` is armed, a stat that
  other infrastructure makes through it (coverage resolving each file it
  meets for the first time, every ancestor included; pytest reporting a
  failure) is recorded as that test's, because the wrapper is the test's own
  code. Such a test is usually refused as unkeyable, depending on which files
  are first met under its wrapper and so on test order. That costs hit rate,
  never soundness (task 13026). Arming the wrapper in `monkeypatch.context()`
  around only the code it guards narrows the window.
- Any thread whose stack holds only library frames is attributed to the test
  running when it acts: a thread or loop callback still running work of an
  earlier test, and equally a background thread a library starts on its own
  (a telemetry or exporter thread), which is no test's work. An unkeyable
  access by such a thread refuses, whichever test it lands in,
  nondeterministically. Before marking a test `repo_state`, check that its flag
  repeats across record runs and names its own access, not such a thread's.
- A one-line def (`def m(self) -> int: ...`, `def f(): return x`) shares its
  def line with its body, so line data cannot tell defining it at import from
  calling it. A file whose import defines one is therefore a session read keyed
  by object id, and a body-only edit to any function of it reruns every test of
  the shard, not only the tests that ran it. That costs hit rate, never
  soundness; ζ2's hit-rate measurement should expect it (77 source files under
  `orchestrator/`, `shared/` and `fused-memory/` hold a one-line def).
- Accesses made before the plugin is armed (modules imported by initial
  conftests, data files read in `pytest_configure` hooks) are not observed;
  startup coverage keys their code, but not a data file they read.

Enforcement, which would have failed a task-role verify for an unmarked test
that reads outside the tracked tree, was retired by task 13325 (plan A7.9).

### Kill switch and re-enabling

Two attributable leaks within seven days set `policy_state.disabled_until` (14
days from the second leak, with a reason and the leak evidence) and file an L2
blocker naming both. If that filing fails, every later reproduced audit red
files it from the policy row
(`orchestrator/src/orchestrator/verify_cache/audit_hook.py::VerifyCacheAuditHook`);
a green pass asks no hook, so a queue still broken when the audit goes green
leaves the blocker unfiled until the audit's next reproduced red. An audit with
no escalation queue wired files on the project's on-disk queue
(`orchestrator/src/orchestrator/offline_lane_pass.py::lane_pass_outcome_hooks`).
While `disabled_until` is in the future **both roles run every unit**,
whatever the modes say, and remote dispatches carry it. A cacheable unit shows
as `unavailable` (or `ran_red`; see the `disabled` row above). The units settled
before the switch is read (listed under "Reading a verify event") show plain
`ran_green`/`ran_red`; seeing them does not mean the switch failed to take
effect. The switch lives in the
registry, not in config, so a reload does not clear it.

To re-enable once the leaks are fixed, an operator runs `orchestrator
verify-cache enable --reason "<why the cache is safe again>" --config <path>`,
which clears `disabled_until` with that reason and resolves the pending
blocker. Resolving the blocker by hand (`resolve_issue`) does **not** re-enable
the cache: while `disabled_until` is in the future, the audit re-files a
hand-resolved blocker at its next reproduced red. Waiting out `disabled_until`
also re-enables, and the audit's next reproduced red resolves that disable's
blocker. `orchestrator verify-cache status` shows the switch meanwhile
(`policy: DISABLED until …` with the reason and leaks).

### Never cached

- Flake-suppressed greens, truncated sessions and TRIVIAL runs: refused at
  recording, so they can never serve.
- Units of a module flagged `verify_cache: never` in the module table: the
  repo-wide guard module, which runs at every gate.
- A red: the registry stores and serves greens only.
- A remote dispatch that carries no view decides nothing; its cacheable units
  report `unavailable`.
- An entry recorded under a different spec hash never serves another spec's unit.
- Per-test tier (recordings from task 5656, ζ1; replay arrives with task 5657, ζ2):
  - Tests marked `repo_state`, and tests whose recorded run saw an unkeyable
    input: neither has a recording.
  - A test whose file or conftest chain differs in object id from the one it
    was recorded against has no recording and runs.

The registry is derived state in its own sqlite file; deleting it is a cold
start, not a data loss.

### A test leg that is not pytest

A test leg's green, and so the tree's, is recorded only when the leg's test
counts are known and agree. A pytest leg gets its counts from the injected junit
report and pytest's own tally. Any other test leg (Reify's `verify.sh`) must
attest them: it writes the JSON described in
`orchestrator/src/orchestrator/verify_cache/attested_counts.py` to the path in
`$DF_VERIFY_TEST_COUNTS`. The variable is offered only when the leg has a
planned report (a full-breadth merge, or a task verify with an attempt), the
role's cache mode is not `off`, and the leg runs as one command (a task verify
splits an `&&` chain into segments, which are not offered it). Without an attestation the test unit's admission
reads `test counts unknown`, and the tree's `units neither admitted nor
replayed`.

### Pointer table

| Item | Disposition |
|---|---|
| R-cache-1 (2026-09-19), R-cache-2 (2026-11-14) | Rulings; text in the PRD § "Pre-conditions for activating" |
| Task 5294 (duplicate pyright leg) | Superseded by γ (task 5653): γ's unscoped-typecheck consult, `orchestrator/src/orchestrator/merge_lane/gates.py::_type_covered_modules`, is its dedupe. Closing 5294 as superseded is an operator action; its status lives in the task store |
| Task 5410 (task-leg disjoint-rebase skip) | Cancelled 2026-10-09 (Leo) as superseded: task 6580 removed the merge-phase verify it targeted, and its predicate never fired (0/40 DF, 0/20 reify). The per-test tier (task 5657, ζ2) remains the long-run owner of green reuse. No retirement action remains; the reasoning is in task 5410's `details` |

---

## 11b. Task-role test selector

The task-role test selector (task 8396) decides each registered module's task
verify test leg from failure history, import reachability and blanket triggers.
`task_test_selector` in `dark-factory-orchestrator.yaml`
(`orchestrator/src/orchestrator/task_selector_config.py::TaskTestSelectorConfig`)
holds its mode and knobs; every leaf is green-tier, so
`mcp__escalation__reload_config` applies an edit. This project runs it in
`log`: each task verify records the would-be selection and still runs the
floor. Turning it `on` is task 8397's human gate. The design is in
`docs/task-role-pytest-floor.md` §"The task selector"; this is the operator
surface only.

**Reading the demotion.** While the mode is `on`, the hourly
`task-selector-governor` service can demote the selector to `log`. It does so
when det escapes, merge-side recall or registry drift breaches its
`task_test_selector.governor` threshold for its streak of all-`on` weeks. The
demotion is the active row of the `task_selector_demotion` table in the
project's runs.db. That row records when, which condition (`escapes`,
`recall` or `drift`) and its per-week values and threshold. The governor logs it
as a WARNING naming the verdict. Read it read-only:

```bash
sqlite3 -readonly data/orchestrator/runs.db \
  "SELECT demoted_at, reason, metrics_json FROM task_selector_demotion WHERE cleared_at IS NULL"
```

While it is active, a configured `on` runs as `log`; a reload does not clear
it, because it lives in runs.db, not in config.

**Resuming.** Once the misses are understood, run
`uv run --project orchestrator orchestrator task-selector resume --project-root <root>`.
It reads `task_test_selector.governor.resume_after_days` from
`<root>/dark-factory-orchestrator.yaml` (or `--config`), and refuses, exiting
non-zero and naming the earliest resume time, until the demotion is that old.

**Rebuilding the index by hand.** The `task-selector-index` service rebuilds
the reverse-import index when main moves, attempting at most once per
`index_refresh_secs`; a failed attempt also waits that long, so a build that
keeps failing logs one WARNING per interval. To build one now, run
`nice -n 10 uv run --project orchestrator orchestrator task-selector index --project-root <root> --commit main`.
The `nice` prefix makes a hand build yield to verifies and agents, as the
service's build does (the service's niceness is
`orchestrator/src/orchestrator/task_selector_reach.py::INDEX_NICENESS`). Its output names the stored file and the counts, and the newest
three indexes are kept. Without a readable index no would-be leg narrows: each
records `graph_unavailable`, or an earlier reason, in `full_reasons`.

**Switching it off.** Set `task_test_selector.mode: off` and reload: task
verifies record the floor selector again and both services go idle.

---

## 12. Nightly maintenance timers

Recurring maintenance runs as systemd **user** timers, not as orchestrator
work. Each job is the same four files — a committed wrapper `.sh` (all the
logic, so it is testable and runnable by hand), a thin `Type=oneshot`
`.service` whose `ExecStart` is that wrapper, a `.timer` carrying the
cadence, and an idempotent self-verifying `install-*-timer.sh`. On-demand
sweeps that have no timer, and so none of those four files, are grouped after
the timer jobs at the end of this section.

The cadence lives in the unit's `OnCalendar` — **not** in
`dark-factory-orchestrator.yaml`. The orchestrator process is not the thing
being scheduled, and that file loads once at startup with no hot-reload, so
a re-cadence there would cost a cross-repo commit plus a fleet redeploy
instead of a one-line unit edit and a re-run of the installer.

### The nightly ladder

Slots are staggered deliberately: these jobs share one machine and, in two
cases, the same backing stores. **Check this table before adding a job** —
three recurrence chains, for two jobs, start at 04:00 and drift later each
night, as described below the table.

**A row here is a claim about the host, not about `scripts/`.** An installer
committed to main installs nothing; only running it does. So a timer job is
done when its timer is armed, not when its installer lands.
`scripts/user_timers.py check` reads every timer declared in
`scripts/expected_user_timers.py` (each row here, plus the load sampler and
the ten-minute [declared-files remap](#declared-files-remap-every-10-minutes-outside-the-ladder)) and
exits non-zero naming each one that is not loaded, enabled and active, with
the installer that arms it. `scripts/user_timers.py arm` runs the installer of
each unarmed one and leaves a masked one alone; `scripts/setup-host.sh` §7b
runs it, and a deterministic `before_done` deploy can run it too. Adding a row
here means adding a `scripts/expected_user_timers.py::EXPECTED_TIMERS` entry,
which `scripts/tests/test_expected_user_timers.py` enforces for every
committed `.timer`. Both commands bind a templated `@` unit to the main
checkout's own `@<project_id>` instance; an instance for any other project
remains that project's own deploy task. `systemctl --user list-timers --all`
stays the manual cross-check. An agent cannot run an installer, because
`~/.config/systemd/user/` is outside the sandbox write-set
(`orchestrator/src/orchestrator/agents/write_set.py`). The deploy is therefore
a `task_kind='deterministic'` `before_done` task, one per project, paired with
a liveness predicate so that a timer which stops firing is loud. History:
tasks 2901, 4557 and 5351 (rows that were never installed); task 5400 (the
declared registry and its `LoadState`-aware detector).

| Slot | Job | Units |
|---|---|---|
| 01:15 | Transcript archive retention sweep (age/count prune; escalates off its JSON report) | `transcript-retention-sweep.timer` |
| 01:30 | Timeout-headroom self-check (per-test ceiling anchors and family leg budgets against the verify archive; files `escalate_info`) | `timeout-headroom-selfcheck.timer` |
| 01:45 | Cross-repo lock-charter drift check (reify vs dark-factory allowlists; files one heal task / escalate_info) | `lock-charter-drift-check.timer` |
| 02:00 | Shared-repo incremental repack + commit-graph (every orchestrator root, one at a time) | `shared-repo-git-maintenance.timer` |
| 02:15 | link-heal sweep (adjudicate new triage children; records + report; writes gated) | `fused-memory-link-heal.timer` |
| 02:30 | Transcript secret sweep (leo-laptop runs its own copy) | `transcript-secret-sweep.timer` |
| 02:45 | Overtaken-claim adjudicator (landed-files rebuild, then judge declared blocker/fix and file claims; ledger + report; writes per kind gated on calibration) | `fused-memory-overtaken-claims.timer` |
| 03:00 | Legibility trickle coder | `legibility-trickle@.timer` |
| 03:15 | Scheduled memory evals (produce, judge, file `eval_regression`); runs for hours because of e6, see its section | `fused-memory-memory-eval.timer` |
| 03:30 | fused-memory flag-marker drain | `fused-memory-flag-marker-sweep.timer` |
| 03:45 | Quality-metrics snapshot of main, one instance per Python project (no LLM, never commits) | `quality-snapshot@.timer` |
| 04:30 | Legibility trickle health probe (starts once that project's 03:00 run has ended) | `legibility-trickle-health@.timer` |
| 05:00 | Canonical/topic coverage census + retro-stamp rehearsal | `memory-metadata-coverage-census.timer` |
| 05:30 | Cross-project return brief (Fable prepare + render) | `return-brief.timer` |
| 06:00 | INV-12 owner sweep | `exception-owner-sweep.timer` |
| Sun 06:30 (weekly) | Duplicate-cluster report (detector per category, report + regrowth diff; files nothing) | `fused-memory-duplicate-audit.timer` |

All ladder timers carry `Persistent=true` (a night missed to a sleeping laptop is
caught up on next boot/login rather than silently skipped) and
`RandomizedDelaySec=300`.

The orphaned-worktree reclaim and the legibility transcript check have run as
three recurrence chains since task 4681, with no timer: each run is a
deterministic predicate task in dark_factory's task store. Their first links
fire at 04:00, but no chain holds that slot. Each link's `at` is its
predecessor's terminal time plus 86400 s
(`fused-memory/src/fused_memory/middleware/recurrence_mint.py::_build_successor`),
so every night starts later, by that run's dispatch latency plus its
duration, and a link held on a failure moves its chain by however long it was
held. Over weeks a chain can reach the 04:30 and 05:00 slots. A chain's
current `at` is in the `chains` section of `/api/v2/dashboard/invariants`;
read it before placing a job near them. See
[Orphaned-worktree reclaim (04:00)](#orphaned-worktree-reclaim-0400),
[Nightly legibility transcript check (04:00)](#nightly-legibility-transcript-check-0400)
and [Retiring a user timer for a recurrence chain](#retiring-a-user-timer-for-a-recurrence-chain).

Per-job docs: [Transcript retention sweep (01:15)](#transcript-retention-sweep-0115)
for the 01:15 job; [Timeout headroom self-check (01:30)](#timeout-headroom-self-check-0130)
for the 01:30 job; [§9a Cross-repo lock-charter reconciliation](#9a-cross-repo-lock-charter-reconciliation)
for the 01:45 job; [docs/shared-repo-git-maintenance.md](docs/shared-repo-git-maintenance.md)
for the 02:00 job; [docs/flag-marker-sweep-recurring.md](docs/flag-marker-sweep-recurring.md)
for the 03:30 job; [Nightly link-heal sweep (02:15)](#nightly-link-heal-sweep-0215) for the
02:15 one; [Nightly overtaken-claim adjudicator (02:45)](#nightly-overtaken-claim-adjudicator-0245)
for the 02:45 one; the sections below for the 02:30, 03:00, 03:15, 03:45 and 05:00 ones,
[Cross-project return brief (05:30)](#cross-project-return-brief-0530) for the 05:30 one, and
[The owner sweep timer (06:00) and its age](#the-owner-sweep-timer-0600-and-its-age) in §12a
for the 06:00 one, and
[Weekly duplicate-cluster report (Sun 06:30)](#weekly-duplicate-cluster-report-sun-0630)
for the weekly one.

**The 03:30 job is an adjunct, not the collector.** Both Mem0 marker pools
are already drained in-cycle, unconditionally and per-project, by
reconciliation itself — task 2853 for the `source`-tagged pool this timer
targets, task 2966 for the `flag_for_stage2` relay pool. So a night that
deletes **zero** records is the healthy steady state, not evidence the
timer is broken. A zero is not self-certifying either: since task 3897 each
run emits a `cross_check` block whose `blind_spot: true` means "saw
nothing" rather than "there was nothing" — see the per-job doc's "Reading
the output" section before reading a clean count as a clean bill. The
nightly run passes no `--check`, so it reports a blind spot in `cross_check` and never
goes `failed` on one; since task 3923 an observed blind spot fails an
ad-hoc `--check` run by default.
`scripts/fused-memory-flag-marker-check.sh` is the read-only ad-hoc census
counterpart for running that same probe by hand (its `before_done` gate
role was retired by task 3923; it refuses `--apply` outright).

**04:30 was freed by task 5247 and is taken as of task 4514** by the legibility
trickle health probe (see below). The nightly reify closure-staleness sweep and
its `consume_redispatch_requests` drain that used to hold that slot were retired
by task 5247 (Leo's 2026-09-09 ruling): the sweep's `gate_closure` predicate was a
second, opposite-policy owner of the stranded-blocked population, and over the
15 retained journal runs it cancelled 7 reify tasks as collateral. Its tracked
units, wrapper, consumer and installer are deleted; the timer is **disabled**
on this machine, but its unit files are **still installed** at
`~/.config/systemd/user/reify-closure-staleness-sweep.{service,timer}` — the
retirement ran sandboxed and could not remove them (esc-5247-1 carries the
`rm` + `systemctl --user daemon-reload` an operator should run to finish the
job). Until that runs, `systemctl --user enable --now
reify-closure-staleness-sweep.timer` still re-arms the unit; its `ExecStart`
names the deleted wrapper, so once this retirement is on main it fails
`203/EXEC` nightly rather than sweeping anything. That population is now owned
by the orchestrator scheduler's `_phase_redispatch_stranded_blocked`, the
harness deterministic-recon sweep, and fused-memory's Stage 2 task-knowledge
reconciliation. Those residual units do **not** collide with the new 04:30 job:
they carry a different unit name, and a re-armed sweep would merely fail
`203/EXEC` alongside it rather than contend for anything.

### The account pool a maintenance adjudicator runs on

The nightly link-heal sweep and the overtaken-claim adjudicator ask the Claude
CLI for verdicts. Every such call runs on the fleet account pool, never on the
host's `~/.claude` login (Leo's ruling 2026-12-18, task 10768). So do the real
arms of `fused-memory/scripts/eval_link_adjudicator.py`; a run of only its
`fake` arm needs no account. Each job's section names which of its commands
call the adjudicator, and the role they call it under.

- **The pool.** It is the roster that fused-memory's top-level `usage_cap`
  names (`config/usage-accounts.yaml`). The script opens it itself
  (`fused-memory/src/fused_memory/maintenance/adjudicator_pool.py::maintenance_pool`),
  with the default-credential fallback forced off.
- **The tokens.** The `CLAUDE_OAUTH_TOKEN_*` variables come from the
  checkout's `.env`. The wrapper sources it and the script loads it as well, so
  a hand run needs no exported token; one that is exported wins over the
  file's. The script reads the `.env` of the checkout its source was imported
  from, so a hand run from a task worktree's own venv looks in that worktree,
  which carries none.
- **The refusal.** A run where no pool account resolves is refused with exit 2
  before any run starts. The message names the roster, each account and its
  token variable, and the `.env` file the script loaded, or says that file
  does not exist.
- **The reserve.** The calls are background work under the job's own role, so
  during the reserve account's protected window they are kept off it unless
  the roster's `reserve.admit_background_roles` lists that role
  (§"The allowance reserve").
- **The record.** In the two nightly jobs, each call's invocations row names
  the account it ran on. The gate's account events are recorded under the same
  run id, and the pool writes every event still owed before it closes.

### Transcript retention sweep (01:15)

Each night this job prunes the agent-transcript archive,
`data/orchestrator/agent-transcripts/` in the main checkout (task 5278). The
script is `scripts/gc_agent_transcripts.py`. Its four files are
`scripts/transcript-retention-sweep.{sh,service,timer}` and
`scripts/install-transcript-retention-sweep-timer.sh`, which kicks no immediate
run. It runs ahead of the 02:30 secret sweep, so that sweep never redacts files
this one is about to delete. Arming it is a separate deploy step, as described
above; this section does not claim the timer is armed.

- **What it prunes.** Each `<task_id>` dir is aged by its newest transcript's
  mtime. A dir is pruned when it is older than 90 days (`max_age_days`) or
  falls outside the newest 100,000 dirs (`max_task_dirs`): the union of the
  two, oldest first. The caps are `RetentionConfig`'s defaults, mirrored in the
  script.
- **The report is the signal.** The sweep never raises and always exits 0, and
  so does the wrapper, for the reason every §12 job shares. The sweep prints
  one JSON report line; the wrapper journals it and hands the same line to
  `scripts/gc_agent_transcripts_alarm.py` on stdin, then narrates
  `transcript-retention-sweep: done (sweep=<rc> alarm=<rc>)`. The alarm exits
  2 when an escalation it owed did not land, and 3 when a dry run would have
  filed one. It needs Python to start, though:
  when the wrapper cannot resolve `uv`, or `uv run` cannot start Python, the
  alarm fails with the sweep and files nothing. That narrated line, both codes
  non-zero (`sweep=127 alarm=127` for an unresolvable `uv`), is then the only
  trace in the journal.
- **What the alarm files.** One `escalate_info` per reason, under task id and
  agent role `transcript-retention-sweep`, with the kind as its evidence `ref`.
  A condition that still holds files again the next night.

  | Kind (`ref`) | Category | Keyed on |
  |---|---|---|
  | `report-unreadable` | `infra_issue` | No report line, or one missing a field the alarm reads: the sweep did not run to its end. |
  | `prune-failures` | `infra_issue` | `failed > 0`; the detail quotes the first 20 of `failed_paths`. |
  | `window-truncated` | `risk_identified` | `count_cap.bound` and not `count_cap.age_axis_disabled`: the count cap dropped dirs the age policy keeps. |
  | `derived-bound-breached` | `risk_identified` | `derived_bound.breached`: the cap is below `required_max_task_dirs` at the raw-max daily peak x 3, a warning before it binds. |

  `derived_bound` breaches above 100,000 / (90 x 3) = 370.4 dirs/day. It is the
  nightly form of the live guard that used to run in every merge verify
  (`plans/transcript-preservation-seam-prd.md` D11). To act on either risk,
  re-derive the cap as the alarm's detail says: record the peak in
  `scripts/gc_agent_transcripts.py::MEASURED_PEAK_PER_DAY`, and raise every
  site `git grep -n max_task_dirs` finds in one commit (D8).
- **A dry run files nothing.** The wrapper passes `--check` to the alarm as well
  as to the sweep, so the alarm prints what it would file, on stderr, and posts
  nothing, even when the sweep died before printing a report. A `check: true`
  report is a dry run for the alarm too.

To look now, deleting nothing and filing nothing:

```bash
/home/leo/src/dark-factory/scripts/transcript-retention-sweep.sh --check
```

**First enablement.** The archive has never been pruned, so the first real run
deletes the whole >90-day backlog at once. The reading taken 2026-12-02 00:36Z
from task 5278's branch (base main `b41d0999c5`): 7,321 task dirs scanned,
1,121 would be pruned, all by age (`reason_counts` `{"age": 1121}`),
`count_cap.bound` false, `failed` 0. `derived_bound` measured a raw-max peak of
170/day over 136 complete days, requiring 45,900 against the 100,000 cap, so
not breached. That reading is days old by the time anyone arms the timer, so
the installer takes its own. It dry-runs the sweep and refuses to arm, exiting
non-zero with `transcript-retention-sweep.timer NOT armed`, while the dry run's
alarm would file anything: no readable report, `window-truncated` or
`derived-bound-breached`. What it would file is printed above that line. A
`window-truncated` refusal means the first run would delete history the age
policy keeps: re-derive the cap first.

**Installing** is a post-merge operational deploy:
`scripts/install-transcript-retention-sweep-timer.sh`, or
`scripts/user_timers.py arm`, which runs that installer and so the same gate.
Neither kicks a run; for one now,
`systemctl --user start transcript-retention-sweep.service`, and read it with
`journalctl --user -u transcript-retention-sweep.service`.

### Timeout headroom self-check (01:30)

Each night this job re-measures the figures that the per-test timeout ceilings
and the family verify-leg budgets were sized from (task 10940). The script is
`scripts/timeout_headroom_selfcheck.py`. Its four files are
`scripts/timeout-headroom-selfcheck.{sh,service,timer}` and
`scripts/install-timeout-headroom-selfcheck-timer.sh`, which kicks no immediate
run. Arming it is a separate deploy step: the deterministic `before_done` deploy
or `scripts/user_timers.py arm`, as described above. This section does not
claim the timer is armed; `scripts/user_timers.py check` answers that.

- **What it reads.** The main checkout's verify archive,
  `data/verify-logs/<task>/`: the archived junits, the attempt summaries and
  the dispatch records. Each junit row is judged at its own run's tree, which
  is the dispatch's `tip_sha`, else its `base_sha`, else `HEAD`. An xdist
  worker-crash row and a row pytest-timeout killed carry no duration of their
  own, so each anchor lists them as `censored` and `timed_out` and never judges
  them: a hung test's junit time says where the timeout fired, not how long the
  test takes. A judged worst row names its outcome. Nothing is kept between runs. The archive holds about seven
  days, so the nightly scan sees every run about seven times before it ages
  out.
- **Check 1, per-test headroom.** Each anchor in
  `shared/src/shared/testing_ceiling_anchors.py::registered_anchors` has a
  population: the tests whose closest `timeout` mark is spelled through the
  anchor's constant, or the unmarked tests for the ini default. The worst
  member's per-test total must not exceed the ceiling divided by
  `shared/src/shared/testing_timeout_headroom.py::UNDER_LOAD_HEADROOM_FACTOR`.
- **Check 2, leg budget.** A registered verify leg whose collectable tests
  spell an anchored ceiling must declare a `verify_command_timeout_secs` of at
  least
  `shared/src/shared/testing_ceiling_anchors.py::min_leg_budget_for_ceiling(W, ceiling)`.
  The ceiling is the longest one the leg's tests hold
  (`shared/src/shared/testing_ceiling_anchors.py::longest_spelled_ceiling`),
  and each report line names it. W is the leg's longest green `test` command
  in the archived summaries, except those a registered leg-run retirement
  covers (`scripts/timeout_headroom_selfcheck.py::registered_leg_retirements`):
  runs started before the leg's definition changed. The cut is on each
  command's own `started_at`, and a run with no readable start is always
  judged. Each leg line shows how many green runs were judged and how many
  retired, and the cut and citation of the retirement that retired them. A
  retirement is registered only once enough post-change green runs exist. The
  orchestrator row cuts at the landing of the last orchestrator-suite trim
  task, ruled under esc-13848-3, -6 and -8. A leg with no
  green run is reported `no_run`, and so is a leg whose every green run is
  retired, never `ok`: a retirement cannot clear a leg on no evidence. A leg
  holding no anchored ceiling is reported `no_anchored_ceiling`. Neither
  is judged. The merge gate's
  `tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry`
  applies the same floor. It also covers the repo-root fallback chain and the
  merge-history leg. The fallback chain is a recorded exception
  (`LEGS_SHORT_OF_THEIR_CEILING`, esc-9396-1).
  The module-independent rules for sizing and raising a module's budget are
  in `docs/module-verify-budgets.md`.
- **Where findings go.** Each breach is one `escalate_info` (`risk_identified`,
  agent role `timeout-headroom-selfcheck`). Its opaque `task_id` slot is
  `timeout-headroom:<kind>:<subject>:<bound>`, where `<kind>` is
  `per_test_headroom` or `leg_budget`. `<subject>` is the anchor id or the
  leg's archive infix (`tests/scripts` files as `tests_scripts`), because the
  escalation server mints `esc-<slot>` files from the slot, so it must be one
  file-name component. A run skips any slot that has escalation
  history (archive-inclusive), so an unresized breach is filed once however
  its 7-day window worst drifts, up or down; the required value travels in the
  record. A re-size changes `<bound>` and re-arms the check. The info-L0 router turns each record
  into owned work. Ceiling re-sizing belongs to task 9396; the ini default and
  the headroom factor belong to task 7013.
- **The stamp.** A real run writes `data/timeout-headroom-selfcheck/state.json`
  in the main checkout. It holds `ok`, `measured_at`, `failure`, `findings`,
  `filed`, `skipped` and the full report of every anchor and leg. A run that
  could not measure or act records `ok` false with the stage that failed
  (`config`, `tree`, `archive` or `escalation`, or `unexpected` for an
  exception none of those anticipated) and exits 2. The wrapper still
  exits 0, for the reason every §12 job shares, and narrates `selfcheck=<rc>`
  in `journalctl --user -u timeout-headroom-selfcheck.service`. Nothing
  watches the stamp's age.

To look now, without filing or stamping anything:

```bash
cd /home/leo/src/dark-factory
uv run --no-sync --project shared python scripts/timeout_headroom_selfcheck.py --dry-run          # one line per anchor and leg
uv run --no-sync --project shared python scripts/timeout_headroom_selfcheck.py --dry-run --json   # the structured report
```

The default `--project-root` is the main checkout even from a task worktree,
so a dry run always reads the host's archive.

### Nightly link-heal sweep (02:15)

The sweep asks the link adjudicator about the write-triage links made since
the last complete sweep, and heals the misfiled ones. The contract is
`plans/write-triage-link-healing-prd.md` H1 and H2 (task 7159). Its four files are
`scripts/fused-memory-link-heal.{sh,service,timer}` and
`scripts/install-link-heal-timer.sh`, which kicks no immediate run. Installing
it is the post-merge deterministic deploy described above. This section does
not claim the timer is installed: `systemctl --user list-timers --all` is the
check.

- **What one run examines.** `fused-memory/scripts/link_heal.py sweep` plans
  over every link in each project of `link_heal.projects` (else the home
  project) whose child was created inside that project's window. Each project
  has its own window, which runs up to now from the end of the project's own
  unbroken run of complete sweeps, or from `link_heal.sweep_window_hours` back
  for a project no sweep has covered. So a project that joins late, or is held
  at an old start, does not move another project's window. A failed
  adjudication does not move its own project's window, so the next run examines
  that project's links again; when a project's first run was the failed one,
  the next run starts from that run's start. A failed read holds no window.
  The following sweeps re-read that link, whatever their windows admit, until a
  complete sweep of its project without `--dry-run` has read it
  (`fused-memory/src/fused_memory/maintenance/link_heal_ledger.py::LinkHealLedger.unread_links`).
  A link that fails 7 sweeps running (`MAX_UNREAD_SWEEPS` in the same file) is
  given up on: it is not carried again, and the report names it. A project
  window still held over that link keeps reading it each night. Once the
  window has completed, fix the read and run `sweep --since` from before the
  link's creation to examine it. A writing run's
  report also counts the heals it wrote that earlier runs staged. A run over fewer projects leaves the
  other projects' windows for the next run. A run starting after a project's
  start (`--since`) leaves the gap before it, so the next run covers that gap.
  A parent missing from its child's project is looked for in every project of
  `link_heal.projects` as well as the ones examined, and one found there is
  reported cross-project, never detached. A parent hosted in a project outside
  `link_heal.projects` reads as absent, so list every project that hosts
  parents there.
  Examining a link again is harmless: verdicts are reused and pending heals are
  deduped. A pending heal that a later run's verdict on the same link, at the
  same texts, no longer supports is recorded `superseded` and never written:
  the newest ruling stands. Only the heals in `link_heal.sweep_actions` (default `detach`,
  `relabel`) are staged; every other heal is recorded as `not_enabled`.
  A run asks the adjudicator about at most `link_heal.max_adjudications_per_run`
  (200) pairs it has no verdict for; verdicts it reuses do not count. The pairs
  are taken from each project in turn, so one project's backlog cannot starve
  the others. The rest are recorded `unexamined`, the run is partial
  (`adjudication_capped`, exit 0) and does not move the window of any project
  with a link left waiting, so later runs drain a backlog a batch at a time
  (task 6188).
  Each run also re-reads, whatever their creation time, the links of the sweep
  heals that ended `withheld_uncalibrated`, `skipped_stale` or `failed` since
  the project's last complete sweep without `--dry-run`
  (`fused-memory/src/fused_memory/maintenance/link_heal_ledger.py::LinkHealLedger.sweep_revisits`).
  Such a link is examined again, asked about again where its texts or the
  adjudicator changed, and its heal staged afresh. A dry run or an incomplete
  run leaves it for the next run, and a link a landed heal already removed
  simply reads as no link (task 9602). Two consequences follow. When a
  revisited link's read fails and the project's window completes, the heal is
  settled and its link is carried as unread instead, within the same bound of 7
  sweeps; the sweep that reads it stages the heal afresh. And a heal
  whose write fails every time (a record the server always refuses) is
  revisited, staged and attempted again by every complete writing sweep, one
  new ledger row a night; several such links trip `write_failure_streak` and
  escalate nightly. Find them as repeated `failed` rows on one child across
  runs, and fix the record or the server's admission rather than the sweep.
- **Which account it runs on.** Every adjudicator call of `sweep`,
  `plan --from-adjudicator` and `calibrate` runs on the fleet account pool
  under the role `link_adjudicator`, never on the host login
  (§"The account pool a maintenance adjudicator runs on").
- **When it writes.** It writes only when `link_heal.writes: true` is set, no
  `--dry-run` is given, and the latest calibration of the adjudicator's exact
  model and prompt version passed. The prompt version is the sha256 of the
  rendered system prompt together with `link_heal.field_chars`, the cap the
  pair texts are cut to. The model is keyed as `link_heal.adjudicator_model`
  spells it: an alias such as the default `opus` stays the same key when the
  Claude CLI moves the alias to a newer model, so the old calibration and old
  verdicts keep counting. Re-run `calibrate` after a CLI upgrade moves the
  alias, or set `link_heal.adjudicator_model` to an exact model id.
  Otherwise the report's Writes line says `dry-run` or
  `withheld (uncalibrated)` / `withheld (calibration_failed)`, or
  `withheld (plan_stopped)` when the run's own plan document could not be
  written: nothing is written after that, older pending heals included. A writing run
  keeps the per-run cap and the backlog, share-ceiling and write-failure
  escapes, and also files the adjudicator failure storm. A verdict is reused
  only by the same model and prompt version, so a model or brief change asks
  again. At write time
  (`fused-memory/src/fused_memory/maintenance/link_heal_executor.py::run_apply`)
  every sweep heal whose verdict came from an adjudicator without a passing
  calibration is withheld, not written. That includes a heal staged before a
  model or brief change. Each one is recorded as `withheld_uncalibrated`, and the
  report's Writes line counts them. A writing sweep withholds them before it
  stages its own heals, so a link its window re-examines under a newly
  calibrated adjudicator is staged afresh and written in the same run. The
  next sweep re-examines every withheld heal's link outside its window under
  the adjudicator it then asks, so no manual step follows a recalibration;
  `--since` stays the way to re-read everything created since a time. The
  report's Writes line and its `withheld_heals.oldest_child_created_at` still
  give the oldest withheld child, and its tables count every heal the run
  withheld or superseded. A write whose reply was lost (a client timeout) is
  settled by the verification read
  (`fused-memory/src/fused_memory/maintenance/link_heal_executor.py::_write_and_verify`):
  a record showing the planned after-state is recorded `applied`, and is
  undoable, with the lost reply kept in its detail as `reply_lost`; anything
  else is recorded `failed`. The read can be served before a late write lands,
  so a `failed` row whose detail is `failure: write` with a timeout
  `error_type` (`ReadTimeout`, `TimeoutError`) may still have landed: read the
  child before treating it as unwritten. `undo --run` does not take such a
  write back, and when it removed the link the revisit reads no link and
  stages nothing.
- **Calibrate first, and again after any change of model, alias target, brief
  or `link_heal.field_chars`.** From the
  main checkout (the soak data is gitignored there), in the same environment
  as `scripts/fused-memory-link-heal.sh`:

  ```bash
  CONFIG_PATH=fused-memory/config/config.yaml \
  uv run --no-sync --project fused-memory python fused-memory/scripts/link_heal.py calibrate \
      --ratings data/write-triage-soak-2026-10-19/correctness/adjudications.jsonl \
      --items data/write-triage-soak-2026-10-19/correctness/items_all.json
  ```

  A bare `python` is the system interpreter, which has no `fused_memory`. Without
  `CONFIG_PATH`, calibrate reads the default config, so a `config.yaml` override of
  `link_heal.adjudicator_model`, `link_heal.field_chars` or
  `reconciliation.data_dir` would record the calibration under a key or ledger
  that the sweep never checks, and nothing would report the mismatch.

  It asks the adjudicator about every rated pair and scores the misfile and
  CORRECTS binaries against the final rater verdict. A binary passes when its
  kappa is at least the raters' own kappa, minus
  `link_heal.calibration_kappa_margin` (0.10). The raters' kappa is the second
  rater against the primary, recomputed from the file. That floor applies
  pooled, and to each project with at least
  `link_heal.calibration_min_project_items` (60) rated pairs. At most 5% of
  pairs may go unanswered. Exit 0 is a pass. Exit 1 is a fail, and files a
  blocking `link-heal-calibration` escalation naming the report.
- **Run it by hand.** `link_heal.py sweep [--dry-run] [--project P ...]`. The
  one-off backlog run, covering everything since triage went live, is
  `link_heal.py sweep --since 2026-10-11T00:00:00+00:00`. `--since` needs a UTC
  offset. A `--dry-run` writes nothing to the store. It still ledgers its
  examinations and stages its heals, marked dry-run only, and no unattended
  run writes those: they are released only by an approved `apply --sweep`, or
  by a later sweep without `--dry-run` that re-examines their link. A dry
  run's window does not move a project's sweep watermark, so the next nightly
  starts where the last sweep without `--dry-run` ended and re-examines them. A
  writes-off run (`link_heal.writes: false`, no `--dry-run`) is different: its
  heals wait for the first writing run. The write cap,
  `link_heal.max_actions_per_run`, drains a large backlog over several nights.
  To drain it at once, run
  `link_heal.py status --pending-plan [PATH] --sweep [--project P ...]`. It
  prints the plan pending now and its sha, read-only, and writes the plan
  document to PATH when given, plus the exact
  `link_heal.py apply --sweep --project … --approved-plan-sha <sha>` to run
  with the same flags. `apply` drains only its `--project` scope (default
  `link_heal.projects`, else the home project), and the nightly run drains
  `link_heal.projects`. A run's counts name the heals it left, by project:
  `left_out_of_scope` (pending in other projects) and `left_dry_run_only`
  (staged only by a dry run). `apply --sweep` is refused (exit 2) while
  `link_heal.writes` is off, and applies the same write-time calibration gate.
- **Undo.** A report whose run applied anything names that apply run as
  `undo_run_id`, with the literal command
  `fused-memory/scripts/link_heal.py undo --run <apply run id>`. The run-report
  escalation prints the same command, from
  `fused-memory/src/fused_memory/maintenance/link_heal_executor.py::undo_command`.
- **What it leaves.**
  - A JSON and a Markdown report,
    `<reconciliation.data_dir>/link-heal-reports/link-heal-sweep-<date>-<run8>.{json,md}`.
    They give counts by project × decision × verdict × action, the escapes
    filed and would-escape, the calibration status and the undo run, and
    `windows`: each project's window and whether this run completed it. Their
    "Actions this run took" section counts the apply run's own ledger rows by
    project × action × state, and names the heals the run left pending outside
    its projects or behind a dry run. Their `revisited` block counts, by
    project × state, the earlier heals whose link the run set out to re-read
    because they ended withheld, stale or failed; the Markdown gives it a
    `- revisited:` line when there are any. Their `unread` block covers the
    links this run could not read: `carried` counts those later sweeps re-read,
    `not_carried` those only a `--dry-run` failed to read, which a later sweep
    reads only if its window admits them, and `given_up` names each link given
    up on, with its project and its count of failed sweeps. The Markdown gives
    them an `- unread:` line, an `- unread, not carried:` line and one
    `- given up:` line per link. The run-report escalation's detail carries
    `windows` and both blocks.
  - One info escalation per run naming the report, or naming why the report
    could not be written (the run then exits 1): category
    `link_heal_run_report`, anchor `link-heal-run-report`, never folded.
    Filing it dismisses the previous run's record if that is still pending, so
    only the newest report is open work; every report stays on disk.
  - The records, in `<reconciliation.data_dir>/link_heal.db`. Each examined
    link has its child and parent exactly as read, the verdict with its
    model, prompt version and reason, the decision and its disposition, and
    each write's before and after snapshots. An undone heal keeps its action
    and after-state and names the undo run that took it back. The records are
    append-only and never pruned.
  - The run's M1 metric series, through `shared.memory_eval_metrics`, in the
    main checkout's `fused-memory/data/memory-evals/link-heal/metrics-<STAMP>.json`
    (with `report-<STAMP>.txt`), its `limits-current.json` and the rolling
    `summary.json` beside it. Every metric is a reported scalar, so the limits
    artifact never alarms; it is there because the dashboard reads a
    memory-eval directory with runs and no limits as a failed evaluator. The
    summary holds eight contract numbers over the runs stamped in the last 7
    days: `runs_7d`, `run_days_7d`, `writing_runs_7d`, `would_escape_7d`,
    `would_escape_non_backlog_7d`, `adjudication_failure_rate_7d`,
    `actions_planned_7d` and `skipped_cap_7d`, plus `would_escape_backlog_7d`,
    `adjudications_asked_7d`, `adjudication_failed_7d` and
    `adjudication_capped_7d`. Gate θ (task 6191) reads `run_days_7d`,
    `would_escape_non_backlog_7d` and `adjudication_failure_rate_7d`.
    `would_escape_non_backlog_7d` is `would_escape_7d` less the count of the
    backlog anchor (`link-heal-backlog`), so a series written before task 10218
    counts all its would-escapes as non-backlog until it leaves the 7-day
    window. Every sweep run counts,
    `--dry-run` and `--since` runs included, so a burst of hand runs raises
    `runs_7d`; `run_days_7d`, the distinct UTC days with a run, does not.
    `skipped_cap_7d` stays 0 while writes are off. The rate is 0.0 when nothing
    was asked, and `adjudications_asked_7d` shows the denominator. The run-report
    escalation names `summary.json`, and its summary line also names the failure
    when the metrics could not be written (`metrics_unwritten`). The summary
    also carries `expires_at`, 28 h after its window ends
    (`fused-memory/src/fused_memory/maintenance/link_heal_metrics.py::SUMMARY_TTL`).
    That is the longest gap between two 02:15 runs (25 h, at the autumn clock
    change) plus the 5-minute jitter, and leaves a run just under 3 h to write
    its summary. `scripts/check_write_triage_readiness_gate.py` fails any gate
    on a report past its `expires_at`, so θ's own predicate run fails closed on
    a summary no run has replaced, whether the run was refused (exit 2),
    crashed, or the timer stopped firing; one missed night is enough. θ's
    delivered-checks re-run fails closed only once main next advances: the
    scheduler caches a passing delivered check per main SHA
    (`orchestrator/src/orchestrator/scheduler.py::Scheduler._compute_delivered_check_cache`).
    A summary without `expires_at`, as written before task 11287, never
    expires; the first run that writes its metrics replaces it. A run whose metrics could
    not be written also removes the previous `summary.json`, because it no
    longer counts tonight. If even that removal fails, the run-report
    escalation's detail (not its summary line) and the sweep's JSON output
    name the failure as `stale_summary_unremoved`.
- **Exit codes.** 0 when the run is complete, or partial only by the write or
  adjudication cap or stale skips. 1 on a read, adjudication or write failure,
  a stopped run, or a report or metrics it could not write. A night whose only
  fault is a read it carried to the next sweep still exits 1, so the unit reads
  failed; the report's `unread` block tells that night from a broken sweep.
  2 when the run was refused before it started, including when no pool
  account resolved.

### Transcript secret sweep (02:30)

Agent subprocesses inherit no secret-bearing variable except the credentials
their backend names (`shared/src/shared/secret_env.py::agent_subprocess_env`).
A Claude child keeps only its own `CLAUDE_CODE_OAUTH_TOKEN`. codex and pi
keep only their provider keys
(`orchestrator/src/orchestrator/agents/codex_login.py::CODEX_CREDENTIAL_VARS`,
`orchestrator/src/orchestrator/agents/invoke.py::PI_CREDENTIAL_VARS`). An eval
or shadow codex child keeps none of the codex ones: `EVAL_PROFILE` sets
`codex_auth` to the ChatGPT login only. A gemini (agy) child keeps none: it
signs in from the copy of the Antigravity sign-in file in its run home
(`orchestrator/src/orchestrator/agents/agy_backend.py::agy_spawn_env`). The
`CLAUDE_OAUTH_TOKEN_*` pool never reaches any agent child. Verify children, a
target project's build and test runs, inherit no secret-named variable
(`shared/src/shared/secret_env.py::without_secret_env`, task 15250). A
verify-time test that needs a live key therefore skips, as know-live's live
director probe does. Offline-lane children inherit every credential except the
`CLAUDE_OAUTH_TOKEN_*` account pool (`without_account_pool`, task 6828),
because the lane's fused-memory live tests need `OPENAI_API_KEY`. Both rules
govern what a child inherits, not what a test later loads into its own process.
Transcripts are redacted as they are archived (task 6820). This sweep is the backstop for
everything already on disk.

- **What it scans.** Every regular `*.jsonl` file under each orchestrator
  unit's `data/orchestrator/agent-transcripts` (the roots
  `scripts/orchestrator_projects.py` reads from
  `~/.config/systemd/user/orchestrator-*.service`) and under
  `~/.claude/projects`, subagent transcripts included. It also scans the
  `*.jsonl.archive-tmp` staging copies a hard kill can strand mid-archive,
  which are redacted only after they are staged. Under each of those project
  roots it also scans `data/verify-logs` and `data/orchestrator/offline-lane`.
  In both it scans `*.log`, `*.json` and `*.xml`, and the gzipped junit
  `*.xml.gz`. A `*.xml.gz` is redacted by decompressing it, replacing the
  value and recompressing it, with mode and mtime kept. These logs were added
  after failing pytest env assertions printed live tokens into them (task
  10144). `~/.claude/projects` is still scanned for transcripts only. Last,
  it scans pytest's per-user base temp (`/tmp/pytest-of-<user>`,
  `--pytest-tmp-dir`), where env-capturing tests leave raw environment
  dumps, but only files named like one
  (`scripts/transcript_secret_sweep.py::PYTEST_ENV_DUMP_SUFFIXES`). Reading
  every file there is not cheap: the 2026-11-15 run read 821,808 files, and
  every one of its hits had one of those names. A file or directory pytest
  prunes mid-walk is passed over, not reported unreadable. An orchestrated
  project's transcript archive and `~/.claude/projects` are required roots;
  `data/verify-logs`, `data/orchestrator/offline-lane` and the pytest base
  temp are optional, because most projects have no offline lane, a project
  has no verify logs before its first verify, and a host that has not run
  pytest has no base temp. The full tree list, with each root's required
  flag, is `scripts/transcript_secret_sweep.py::swept_trees`.
- **What it matches.** Only live values, from two sources. The first is the
  sweep's own environment, for which the wrapper sources the repo `.env`. The
  second is the host CLI proxy's client keys, which
  `shared/src/shared/cli_proxy.py::proxy_client_keys` reads from `client.env`
  and `config.yaml` in `~/.config/cliproxyapi` (`--cli-proxy-dir`). A report
  names this host's own key `CLI_PROXY_CLIENT_KEY`, and names each other key
  `CLI_PROXY_ACCESS_KEY_<n>`: entry n, counted from 1, of `access.api-keys` in
  `config.yaml` when the sweep ran. That entry is the key to rotate. A key
  `.env` also holds keeps its `.env` name. The proxy's keys are matched because
  a line-based `sed` over `config.yaml` hides none of them: they are list items
  on the lines below `api-keys:` (task 15604). It never matches a token-shaped
  pattern, nor a value shorter than
  `shared/src/shared/secret_redaction.py::MIN_REDACTABLE_LEN` characters. A
  proxy key that short is reported as a shortfall; a short environment value is
  not. A value is matched in the form the file holds it: JSON-escaped in
  `*.jsonl` and `*.json`, raw or JSON-escaped in a `*.log`, a `*.bin` or an
  `env-dump`, and entity-escaped in junit text and attribute values. A value a
  log cut short is matched too: at least
  `shared/src/shared/secret_redaction.py::MIN_TRUNCATED_PREFIX_LEN` leading
  characters of it, followed by `...`, `…` or a closing quote or bracket (in
  the file's escaped form), are replaced by a placeholder of the same length.
  Each hit is replaced in place, by the
  2026-10-11 method: a
  `<redacted:VAR>` placeholder padded with `x` to the same length, mode and
  mtime kept, no backup. In XML the placeholder is entity-escaped
  (`&lt;redacted:VAR&gt;`), so a junit report still parses and reads as
  `<redacted:VAR>`. `scripts/suite_census_evidence.py` reads these reports as
  census evidence. A rewrite that would break a JSON line is refused
  for that line only: the line keeps its value, the rest of the file is still
  redacted, and the escalation names the path, the line and the variable.
- **What it cannot see.** A secret defined only in another factory project's
  own `.env` (simple-algo's `KRAKEN_API_KEY`, say). The wrapper sources
  dark-factory's `.env` alone, and the only other files the sweep takes values
  from are the CLI proxy's, so such a value is never matched. Task 7542 tracks
  this gap.
- **What it files.** One `risk_identified` info escalation per sweep that
  redacted or refused anything. Its detail lists each refused line first
  (path, line number, variable), then one line per directory group: the first
  directory under the swept root (an archive or verify-logs task dir, an
  offline-lane lane, a `~/.claude/projects` session dir, a pytest `pytest-N`
  session dir), with its file count, occurrence count and variable names. The
  detail is bounded at `scripts/transcript_secret_sweep.py::MAX_DETAIL_BYTES`
  UTF-8 bytes and `MAX_DETAIL_LINES` lines. When it overflows, its last line
  gives the `journalctl ... -o json | jq ... | head -n 1` command that rejoins
  the run's full record and prints it alone, even when the next night's run
  falls in the same window: journald splits that line into 48 KB entries and
  keeps it about three weeks. The record line names each path with its per-variable counts.
  It prints one JSON record line to the journal, and never prints a value.
  A `*.xml.gz` that does not decompress is listed under `unreadable` in that
  record line and left as found.
- **What it files when it cannot cover its roots.** When the sweep cannot run
  (no secret-bearing values in its environment, e.g. `.env` moved or its
  variables renamed), cannot find a required root, cannot read an
  orchestrator unit, finds no unit naming a project root (a renamed or
  moved unit), finds a CLI proxy file that does not parse or lists no
  client key (the other file's keys are still swept), or finds a proxy key too
  short to match, it files one `infra_issue` info escalation (task_id
  `transcript-secret-sweep-shortfall`) naming each shortfall, and exits 2.
  The wrapper still exits 0, as every §12 job does, so the escalation is the
  signal. A failing night re-files: one escalation per night until it is
  fixed. Each orchestrator creates its archive directory when it starts
  (startup step `1c1h-archive-root`,
  `orchestrator/src/orchestrator/harness.py::Harness._ensure_transcript_archive_root`),
  so a missing archive means the project's orchestrator has not started since
  it was onboarded, or the project archives somewhere else
  (`transcript_archive.root`). A root a host config names
  (`--host-configs-dir`, the laptop) has no archive requirement: a verify host
  archives no agent transcripts, and none of the laptop's four roots had an
  archive when measured on 2026-11-19. Under `--dry-run` or `--no-escalation`
  a shortfall is printed and exits 2 but is not filed. A host with no CLI proxy
  files has no proxy, which is not a shortfall. The wrapper resolves
  `uv` via `scripts/lib/resolve_uv.sh`, so a boot catch-up run without the
  login PATH still finds it.
- **What it skips.** Files modified in the last 15 minutes, which a live
  session or test run may still be appending to. The next night picks them up.
- **A dry run.** `--dry-run` rewrites nothing and files nothing. Its record
  line lists under `matched` every file a real run would redact, with
  per-variable counts. The wrapper forwards its arguments and sources `.env`,
  so on the workstation run
  `/home/leo/src/dark-factory/scripts/transcript-secret-sweep.sh --dry-run`.
  After a real run, a dry run should list nothing.

Installing it is a post-merge deterministic deploy
(`scripts/install-transcript-secret-sweep-timer.sh`, which kicks no immediate
run). For a run now: `systemctl --user start transcript-secret-sweep.service`.

At archive time a refused redaction is counted like any other archival
failure (`transcript_archive: failed to redact` WARNING), and the transcript is
held rather than archived with its value. At teardown, its other lines are
still redacted in place.

**On leo-laptop.** The laptop runs the same timer, service and wrapper from
its own checkout. They are installed from the workstation by
`scripts/deploy/install_laptop_transcript_secret_sweep.sh`, a post-merge
deterministic deploy (run it with `--check` first). The laptop sweep sources
the laptop's own `.env`, which holds a different slice of the pool, so no
value crosses the wire. A drop-in (`scripts/transcript-secret-sweep.laptop.conf`)
adds two flags:

- `--host-configs-dir /home/leo/.config/orchestrator`, because the laptop has
  no orchestrator units. Its verify configs there name its project roots.
- `--no-escalation`, because the escalation server binds 127.0.0.1 on the
  workstation. Laptop findings are therefore in the laptop journal only:
  `ssh leo-laptop journalctl --user -u transcript-secret-sweep.service`.

It is a user timer, so it fires only while leo's user manager runs. Lingering
was off on the laptop when measured on 2026-11-16, and `Persistent=true`
catches up a missed night. A laptop dry run:
`ssh leo-laptop 'PATH=$HOME/.local/bin:$PATH /home/leo/src/dark-factory/scripts/transcript-secret-sweep.sh --host-configs-dir /home/leo/.config/orchestrator --no-escalation --dry-run'`
(uv is not on a non-login ssh PATH).

### Nightly overtaken-claim adjudicator (02:45)

The job asks a judge whether a note's declared claim has been overtaken: a
`blocker` or `fix` link to a task that has since finished, or a declared file
that a later commit on `main` touched. The contract is
`plans/fused-recall-relations-and-routes-prd.md` C7 (task 12466). Its four
files are `scripts/fused-memory-overtaken-claims.{sh,service,timer}` and
`scripts/install-overtaken-claims-timer.sh`, which kicks no immediate run.
Installing it is task π 12468's deployment. This section does not claim the
timer is installed: `systemctl --user list-timers --all` is the check.

- **What one run does.** The wrapper first reads `DASHBOARD_KNOWN_PROJECT_ROOTS`
  from the installed `fused-memory.service` (`systemctl --user show
  fused-memory.service -p Environment`, through
  `scripts/lib/known_project_roots.sh`) and exports it to `roots`, the
  rebuilds and `sweep`, so the covered roots are exactly the server unit's.
  Adding a project to `fused-memory.service` needs nothing on this timer. No
  drop-in should set the variable for this timer: the unit's value replaces an
  inherited one, and a WARNING names the difference. When the unit cannot be
  read, a WARNING names it and the run knows only the roots in its own
  environment, the home project's; `roots` then names each project it lacks
  on stderr, and those projects' file claims are counted under
  `file_markers_without_root`. The wrapper then runs `overtaken_claims.py roots`
  and rebuilds the landed-files index of each root it prints, one
  `fused-memory/scripts/rebuild_task_landed_files.py --project-root R --apply`
  at a time, then runs `overtaken_claims.py sweep`. A failing `roots` or
  rebuild is named on stderr and never stops the sweep, since a stale index
  only delays a file claim; the run then exits 1, unless the sweep itself
  failed, whose status wins. The sweep
  (`fused-memory/src/fused_memory/maintenance/overtaken_claim_sweep.py::run_sweep`)
  covers each project of `overtaken_claims.projects`, else the home project.
  It lists the notes that declare a task link or a file by scanning each
  project's notes collection directly, skipping superseded notes and its own
  amendments. A `task_link` claim is due when a declared `blocker` or `fix`
  task is done or cancelled, whichever project holds it. A `file_marker`
  claim is due when a commit on `main` touched the declared path after the
  note was created. A project with no known root cannot be checked, and the
  report counts its file claims under `file_markers_without_root`; a path
  whose history git could not read is listed under `unread`. A run judges at
  most `overtaken_claims.max_adjudications_per_run` (200) claims, oldest note
  first, and counts the rest as backlog per kind.
- **The judge.** `overtaken_claims.adjudicator_model` (default `opus`),
  briefed by `fused-memory/calibration/overtaken_claims_brief.md`, sees the
  note's text, capped at `overtaken_claims.field_chars`, and the kind. For a
  task link it also sees the relation and the task's title, status and how it
  finished; for a file, the path, the titles of the tasks that landed on it
  since the note was created, and a capped diff of the path over that period.
  It answers `overtaken`, `holds` or `unclear` with one sentence. Its
  **identity** is the model as configured together with the sha256 of the
  prompt. Each judge call is recorded in the invocations ledger under the
  `overtaken_claim_adjudicator` role.
- **Which account it runs on.** Every judge call of `sweep` runs on the
  fleet account pool under the role `overtaken_claim_adjudicator`, never on
  the host login (§"The account pool a maintenance adjudicator runs on").
- **Each claim is judged once.** A task link is judged again only after its
  task was seen unfinished since the verdict. An `overtaken` file marker is
  never judged again; a `holds` or `unclear` one waits for a further commit
  and `overtaken_claims.rejudge_after_days` (30). The exception is an
  `overtaken` verdict whose write a writing run tried and did not land: it
  stays due (task 13915). After `failed` or `withheld`, the next run in which
  the kind may write writes the same verdict again with no judge call,
  through the same re-read and adopted-amendment check as a first write, and
  outside the `max_adjudications_per_run` cap. If the judge's identity
  changed since the verdict, that run records `stale_input` instead. After
  `stale_input` the claim is judged again. A verdict whose write failed
  `overtaken_claims.max_write_attempts` (3) times is given up and counted
  under the report's `counts.writes_given_up`; raising the leaf re-drives
  it. A verdict given in shadow is ledgered and counts as that judgment, so
  switching a kind's writes on later writes nothing for it. A `--dry-run`
  run's verdicts are ledgered too but bind nothing: the next run judges
  those claims again, and a dry run's backlog does not count toward the
  backlog alarm.
- **Shadow, and when it writes.** As shipped the job only records verdicts and
  writes its report: `overtaken_claims.writes.task_link` and
  `.file_marker` are `false`, and no calibration file exists. A kind writes
  only when its switch is `true`, the run is not a `--dry-run`, and
  `fused-memory/calibration/overtaken_claims_calibration.json` holds a record
  for that kind under the judge's current identity. That tracked file is
  created only by leaf λ (task 12470) from gate θ's ruling (task 12469); an
  invalid one refuses the run. The report's `standing` names each kind's
  state: `writes_off`; `allowed`; `identity_unmatched`, where records exist
  for the kind but none for the current model and prompt, so the model or
  brief changed since the ruling; or `uncalibrated`, with no record for the
  kind. A kind whose switch is on but whose standing is not `allowed` records
  each `overtaken` verdict as `withheld` and files the writes-withheld alarm.
  An allowed write first re-reads the task's facts (or the path's newest
  commit) and the note's text hash, and records `stale_input` with no write
  if either changed since the judgment. Otherwise it adds one amendment
  through the server's `add_memory` tool. The amendment attaches to the note
  itself, or to its parent when the note is a child (grouping is one level
  deep), and takes that note's category. It carries `parent_id` naming that
  note, `x_overtaken_note` naming the judged note, `kind: amendment`,
  `x_contested: true`, `source: overtaken_claims` and agent id
  `overtaken-claims-adjudicator`; its text is the judge's sentence. An amendment a crashed run already left is
  adopted, not repeated. When a task whose claim got an `overtaken` amendment
  is later seen unfinished, the next run with `writes.task_link` on adds a
  second amendment with a fixed sentence saying it was reopened, with no
  judge call. `holds` and
  `unclear` write nothing.
- **Where it records.** The ledger is
  `data/reconciliation/overtaken_claims.db` (`<reconciliation.data_dir>`): one
  row per run with its backlog per kind and whether it was a dry run, every
  judgment with what was seen
  and the identity, the last time each task was seen unfinished, and each
  write outcome (`written`, `adopted`, `stale_input`, `failed`, `withheld`).
  Each run replaces one report,
  `data/reconciliation/overtaken_claims_report.json`, which lists every
  judgment with its verdict and sentence, the earlier verdicts written again
  under `retried`, the standing, the counts, the
  backlog, what could not be read and the alarms filed. A run that raises
  after it began still replaces the report, with `complete: false` and the
  error under `aborted`; its ledger row stays unfinished, and the process
  exits 1 with the traceback. No run-report
  escalation is filed. A sweep started while another runs is refused: the
  first holds `overtaken_claims.lock` in the same directory.
- **Alarms.** These are the job's only route to a human. Each is filed at
  level 1 into the home project's escalation queue, folded under its own
  anchor, so a repeat while one is pending adds nothing
  (`fused-memory/src/fused_memory/maintenance/overtaken_claim_alarms.py`):
  - `overtaken-claims-batch-failures`: `overtaken_claims.shard_failure_streak`
    (3) judge calls failed in a row and the run stopped judging. Read the
    newest run's failed judgments in the ledger, check the judge model is
    reachable, and re-run the sweep.
  - `overtaken-claims-unclear-share`: more than
    `overtaken_claims.unclear_share_ceiling` (25%) of a kind's verdicts in one
    run were `unclear`, over at least `share_alarm_min_verdicts` (20). Review
    those verdicts; improve the brief or raise the ceiling.
  - `overtaken-claims-overtaken-band`: a writing kind's `overtaken` share in
    one run fell outside the band of its calibration record, over the same
    minimum. Compare the verdicts with the record; if the judge drifted,
    switch the kind off and recalibrate.
  - `overtaken-claims-backlog`: each of the last
    `overtaken_claims.backlog_alarm_runs` (3) runs ended with a kind's backlog
    above zero. Raise `max_adjudications_per_run`, or run the sweep again to
    drain it.
  - `overtaken-claims-writes-withheld`: a kind with its switch on withheld
    writes because no record holds the current identity. Recalibrate and
    record the new identity, or switch the kind off.
- **Run it by hand.** From the main checkout, in the wrapper's environment,
  with the fused-memory server running (the sweep probes it and exits 2 when
  it does not answer):

  ```bash
  CONFIG_PATH=fused-memory/config/config.yaml \
  uv run --no-sync --project fused-memory python fused-memory/scripts/overtaken_claims.py sweep --dry-run
  ```

  `sweep` takes `--project P` (repeatable) and `--dry-run`, which judges,
  ledgers and reports but writes no amendment and leaves every claim it
  judged due for the next run; `--config` and `--server-url`
  go before the command. `roots` prints the root of each covered project and
  names any project without one on stderr.
  `scripts/fused-memory-overtaken-claims.sh --dry-run` runs the whole nightly
  job, rebuilds included. A bare `python` is the system interpreter, which has
  no `fused_memory`. A bare `overtaken_claims.py` run knows only the home root
  unless `DASHBOARD_KNOWN_PROJECT_ROOTS` is exported: the wrapper exports it,
  or copy it from `systemctl --user show fused-memory.service -p Environment`.
- **Install the timer.** `scripts/install-overtaken-claims-timer.sh` copies
  both units into the user unit directory, enables the timer and checks
  `list-timers`; re-running it is harmless.
- **Exit codes.** 0 when the run is complete. 1 when a judgment, read or write
  failed, or the report could not be written; for the wrapper, also when
  `roots` or a rebuild failed. 2 when the run was refused before it began: the
  lock is held, the server or the census did not answer, the calibration
  file is invalid, or no pool account resolved.

### Legibility trickle accounts (03:00)

**Which accounts it uses, and how it calls them.** Every model call of the
night goes through the orchestrator's own session runner,
`shared.cli_invoke.invoke_with_cap_retry`, over the shared seven-account pool in
`config/usage-accounts.yaml` and the same `shared.usage_gate.UsageGate` the
orchestrator uses (task 6042). That covers each digest the coder codes, and,
when the trigger fires, every census stage and its headroom probe.
`scripts/legibility/session_runner.py` is the one boundary that does it. Each
call runs `claude` in JSON mode under a per-process `CLAUDE_CONFIG_DIR`, into
which the runner writes the leased account's token, so no call reads the
operator's own `~/.claude` login. The pool never falls back to that login
either: an empty pool defers. Nothing waits for a reset. When no account is
admissible the call fails at once with a typed exhaustion (below), so a capped
night still ends inside the 03:00 run.

Accounts are taken first-available in roster order, the same order the
orchestrator uses; the trickle's old drain-from-the-end order is retired. Since
2026-09-29 the roster lists its org-disabled accounts last, so the trickle
reaches them only once the live ones are capped. Each then costs one rejected
call before the gate marks it AUTH_FAILED for the rest of the process (task
5947). The trickle builds one pool for its digests. The census is a separate
process and builds its own, so the census starts with no memory of the
trickle's caps. Before task 5488 the trickle had no pool at all: it rode
whatever login `~/.claude` happened to hold, so one capped account deferred a
whole night while six live ones sat idle.

**What the unit must supply, and the API-key policy.** This paragraph is the
one statement of that policy; the unit file, `account_pool.build_pool` and the
unit-template test cite it rather than re-argue it.
`legibility-trickle@.service` pins **no** account (choosing one is the gate's
job, per call) and carries three directives:

- `Environment=PATH=...`, an absolute list with `/home/leo/.local/bin` ahead of
  `/usr/bin`. The runner spawns the bare name `claude`, resolved against this
  PATH, and the census grandchild inherits it. It replaces the old
  `LEGIBILITY_CLAUDE_BIN` pin, which nothing reads any more. The reason it is
  pinned is unchanged: on 2026-08-18 the `systemd --user` manager started at
  boot without `~/.local/bin` on its PATH, and the catch-up run failed every
  digest with ENOENT.
- `EnvironmentFile=-/home/leo/src/dark-factory/.env`. This is belt and braces,
  not the pool's lifeline, and the leading `-` makes it optional (task 5635).
  `build_pool` `load_dotenv`s that same file itself and resolves all seven
  accounts even with no `CLAUDE_OAUTH_TOKEN_*` in the environment (measured).
  A missing file must therefore not stop the unit starting: an empty pool
  becomes a recorded deferral. The directive is there so the unit states the
  dependency it runs on instead of burying it in Python.
- `UnsetEnvironment=ANTHROPIC_API_KEY`. This one is load-bearing. The CLI
  prefers an API key over the OAuth token, so a key inherited from the
  `systemd --user` manager would authenticate every call as that one identity.
  The pool's failover would still *look* like it worked.

That `.env` *also* defines `ANTHROPIC_API_KEY`, so the key is stripped at three
points, and none of them covers another's scope:

1. systemd's `UnsetEnvironment=`, for the unit's own process. It is applied
   after `EnvironmentFile=`, so it removes the `.env`'s copy too.
2. `account_pool.build_pool`, in-process, immediately after its own
   `load_dotenv` of that same file. Without it, the load would put the key
   straight back into this process's environment, and from there into the
   census grandchild that inherits it.
3. `shared/src/shared/cli_invoke.py::_invoke_claude`, for every `claude` the
   runner spawns.

**The 2026-09-14 max-h pin is retired.** `legibility-trickle@.service.d/
10-account-pin.conf` reset `ExecStart` and re-spelled it with one account's
token inline. `install-trickle-timer.sh` now deletes that one named drop-in
(and the directory, if that empties it) on every run, leaving any other
`*.conf` there untouched. Confirm with `systemctl --user cat
legibility-trickle@<project>.service`: no drop-in section should appear below
the unit. A drop-in's `ExecStart=` reset REPLACES the unit's own, so one left
behind keeps the trickle pinned and makes the pool inert.

**Reading a night in the journal** (`journalctl --user -u
legibility-trickle@<project>`). The runner's own lines carry its label:
`legibility-trickle[<project>][trickle-coder]` for a digest, and
`legibility-census[<project>][census-mining]` (or `census-verify`,
`census-synthesis`) for the census.

- `legibility account pool: 7 of 7 configured accounts resolved (configured:
  max-b, ...)` at startup. Names only, never tokens.
- `<label>: dispatching on account 'max-b'`, once per call.
- `Account max-b CAPPED: <banner>`, then `<label>: cap hit (1 consecutive),
  ...` and a dispatch on the next account. This is ordinary weather: the same
  digest is retried on the next account, not lost.
- `<label>: account max-h auth-failed (HTTP 403) — failing over`, alongside
  the gate's own `Account max-h AUTH-FAILED: ...`. The account's credentials
  were rejected (for example `Your organization has disabled Claude
  subscription access ...`). The digest is retried on the next account, and
  the gate skips the rejected one for the rest of the process: unlike the
  orchestrator's gate, the legibility pool never re-probes it, because a
  re-probe reloads `.env` into the process. This is **not**
  weather: the account needs an operator or billing decision, and retiring it
  means editing `config/usage-accounts.yaml` (cf. task 5944). An auth
  rejection is recognised from the CLI's JSON `api_error_status` (401 or 403)
  by the same classifier the orchestrator uses,
  `shared.invocation_outcome.classify_invocation`. No wording table is
  involved, so a new rejection text fails over like any other.

When no account is left, every remaining digest fails with one of seven typed
exhaustions, each prefixed with the label:

- `legibility trickle coder DEFERRED: N/M digests found no pool account with
  headroom`, where each per-digest reason reads `<label>: all 7 pool accounts
  capped`. The run exits **0**: a deferral rather than an incident (task
  4736). It self-clears at the weekly reset, and the deferred date is retried
  automatically once a night finishes (see "Retried nights" under "Legibility
  trickle health probe (04:30)"), so there is nothing to do. A DEFERRED night
  posts its WARNING-level info escalation only in two cases. The first is
  when any failed digest carries no promised release: a refusal that named
  none (this all-capped row, the mixed, scope, no-accounts and
  still-live-account rows below, and a reserve refusal that also names
  rejected credentials), or a failure that is not a refusal at all, such as
  an unparseable reply riding inside the deferral. The
  second is when the deferral streak has outlived the release the pool
  promised it, and then the summary ends `, past the pool's promised release
  <iso>`. Otherwise the night is journaled at WARNING as `... ; not
  escalated: the pool promised this deferral clears by itself at <iso>`,
  files nothing, and records the promise as `deferral_release_at` in
  `trickle-state.json` (task 14287;
  `scripts/legibility/trickle_state.py::deferral_escalation_due`).
- `<label>: no pool accounts resolved — check that the unit's EnvironmentFile
  supplies the CLAUDE_OAUTH_TOKEN_* vars named in config/usage-accounts.yaml`.
  This is a config fault and will never clear on its own. It is paired with a
  loud `legibility account pool resolved NO usable accounts` warning naming the
  roster, or with `legibility account pool could not load its roster` when the
  file is unreadable or malformed. The night is still recorded as DEFERRED
  rather than crashing (task 5635), so after a week of it the trickle health
  probe's deferred-streak verdict fires.
- `<label>: no account completed this invocation in one pass over the
  7-account pool and the gate still considers max-c usable — so this is not a
  capacity limit ...`. This is neither weather nor a missing token: every
  account was tried and every one refused, while the gate says the pool is
  fine. Nothing will clear at the weekly reset, because nothing is capped. Read
  the run's per-digest failures for what each account actually reported.
- `<label>: every one of the 7 pool accounts had its credentials rejected
  (HTTP 401/403): max-d, ... — this is not a capacity limit and will not clear
  at the weekly reset; those accounts' access or tokens need operator action`.
  Every digest fails with this, so the night is a `legibility trickle coder
  storm: N/N digests failed` that exits **1** with an ERROR escalation. That
  is deliberate. It is never a DEFERRED night, because nothing here clears at
  the weekly reset.
- `<label>: all 7 pool accounts unavailable — 4 capped, which clears at the
  weekly reset, and max-b, max-c, max-h with credentials rejected (HTTP
  401/403), which will not clear without operator action`. This is a mixed
  exhaustion. The night is DEFERRED as for an all-capped pool, but the reason
  names the auth-failed accounts that will not come back with the rest.
- `<label>: model scope 'claude-fable-5' is exhausted on every admissible one
  of the 7 pool accounts — that clears at the scope's reset, and the fleet
  stays open for other models`. Only a model the gate caps in its own scope
  (`UsageCapConfig.scoped_cap_models`, default `claude-fable-5`) can produce
  it, and only when a stage passes that full id; the shipped stages pass
  aliases such as `fable`. It is weather, and the night is DEFERRED. Any
  auth-failed accounts are named as in the mixed case.
- `<label>: Usage pool refused the reserve 'max-h' until <iso>: no other
  account is admissible among all 7 account(s) — capped: ...; auth-failed:
  ... — background work waits for the reserve until its release`. The reserve
  is the only open account and the trickle is background work, so it may not
  use it yet; see [The allowance reserve](#the-allowance-reserve-reserve-in-configusage-accountsyaml).
  The night is DEFERRED and clears at the reserve's release. It is the only
  exhaustion that names its release as an instant
  (`scripts/legibility/session_runner.py::NoHeadroom`), so it files no
  escalation unless the deferral outlives that release. The exception is a
  refusal whose `auth-failed:` list is not `none`: those accounts will not
  come back at the release, so it promises no release and posts like the
  mixed row above, naming them.

One failure is not an exhaustion. `<label>: claude CLI could not be started
(model='haiku', cwd=...): [Errno 2] ...` means `claude` is missing from the
unit's PATH. Every digest fails with it, so the night is a storm that exits
1. Check the unit's `Environment=PATH=` pin.

### Scheduled memory evals (03:15)

**What it does.** Measures the memory subsystem once a day and files
regressions where the recon-escalation-watcher sees them. The runner
(`fused-memory/scripts/memory_eval_runner.py`, contract in
`docs/prds/memory-eval-program.md` M2/M3) runs each registered producer
read-only, judges each new series against its trailing window, writes the
verdicts and a run report, then files `eval_regression` escalations on the
reconciliation queue (port 8103, `data/reconciliation/escalations`). It never
resolves one: the watcher is the sole closer.

| File | Role |
|---|---|
| `scripts/fused-memory-memory-eval.sh` | Wrapper: service env, then `uv run --no-sync` of the runner |
| `scripts/fused-memory-memory-eval.service` | `Type=oneshot` around the wrapper |
| `scripts/fused-memory-memory-eval.timer` | `OnCalendar=*-*-* 03:15:00` |
| `scripts/install-memory-eval-timer.sh` | Installer |
| `fused-memory/scripts/memory_eval_runner.py` | The runner and its producer registry |
| `fused-memory/config/memory-eval.yaml` | Every threshold, including the storm limit K; `runs_per_quarter` must count the timer's cadence (a test pins it). Also each producer's wall-clock bound: `producer_timeout_secs`, which `producer_timeout_secs_by_eval` overrides per eval |

**Artifacts** live under `fused-memory/data/memory-evals/`: one directory per
eval (its M1 series, reports and `limits-current.json`), plus
`verdicts-<STAMP>.json`, `verdicts-current.json` (what the dashboard reads)
and `run-report-<STAMP>.txt` at the root.

**A run takes hours, because of e6.** `e6-corpus-health` has its own bound in
`producer_timeout_secs_by_eval`: its lexical sweep of all three Mem0
categories runs for hours (task 9961). The runner writes the verdicts and the
run report only after the last producer finishes, so a run's verdicts land
hours after 03:15. e6 finishes its Qdrant reads in its first few minutes. The
rest is single-core CPU, so it overlaps the later ladder slots on CPU only.
To check e6 against its bound in the scheduled context, look in
`journalctl --user -u fused-memory-memory-eval.service` under
`--- producer e6-corpus-health output ---`. Read the timestamps inside its
log lines, not the journal's own, because the runner relays a producer's
output only after the producer exits, and relays its stdout (e6's JSON plan,
which has no timestamps) before its stderr log. The first timestamped line
starts the sweep, and its `Wrote metrics artifact` line marks the end. A
`TimeoutExpired` for e6 in the run report means its sweep ran past the bound.
That run never logs `Wrote metrics artifact`, so it gives only a lower bound,
the bound itself. Size the new bound from the last run that completed, or
raise it and re-measure.

**The first run is the grandfather snapshot.** An eval with no
`limits-current.json` records today's failures as known-bad and alarms on
nothing; its run report lists them under "Initial-state baseline". Deleting an
eval's `limits-current.json` re-snapshots it on the next run. The installer
therefore starts nothing: the first run happens on schedule.

**Exit status and what a failed run means.** 0 means the run completed, even
if it alarmed. 1 means something failed to run: a producer, an evaluation or
the runner itself. Every such failure in one run collapses into one
`eval_regression` (task id `memory-eval-program`) on the 8103 queue, and the
unit is left `failed`. 2 means preflight refused: a bad config, a recon queue
directory that is missing or empty, a malformed `MEMORY_EVAL_RUN_STAMP`, or
another run holding the artifact root's `.runner.lock`. The refusal names
that run's pid and stamp. Two runs at once could file the same fingerprint
twice or interleave a `limits-current.json` update, so the second run writes
nothing.
Nothing is filed then, so the unit state and the journal are the only signal.
A relative `--artifact-root` is resolved against the caller's directory.
Unlike the 05:00 and 05:30 wrappers, this one does not mask a failure with
exit 0: the escalation is the alarm. A failed
unit does not stop its timer. `fused-memory-flag-marker-sweep.service`
failed with status 127 on 2026-08-18, and its timer ran it again on
2026-08-19 (journal excerpt in that unit file).

```bash
journalctl --user -u fused-memory-memory-eval.service -n 100
systemctl --user list-timers fused-memory-memory-eval.timer
```

The run's last stdout line is a JSON summary:
`{"alarms": …, "failures": …, "filed": …, "run_stamp": …, "suppressed": …}`.

**Re-filing.** While a record is pending, the runner files nothing for its
`dedupe_fingerprint`. A regression's fingerprint and the runner-failure
fingerprint carry no stamp, so each stays one record across runs. The storm
aggregate's fingerprint is scoped to its run
(`shared/src/shared/memory_eval_verdicts.py::storm_fingerprint`). So a storm
that persists, such as a corpus migration that trips more than K metrics for
several days, files one new aggregate per run. The watcher folds those into
the oldest one.

**Install.**

```bash
scripts/install-memory-eval-timer.sh
```

**Deploy is a separate task.** An agent cannot run that installer, because
`~/.config/systemd/user/` is outside the sandbox write-set (see "The nightly
ladder" above). The host install is a `task_kind='deterministic'`
`before_done` task of kind `deploy` that runs
`scripts/install-memory-eval-timer.sh`. It can be filed only once the
installer is on main, because
`fused-memory/src/fused_memory/middleware/deterministic_task_guard.py` rejects
a `before_done` script that main does not have yet. The job is done when
`systemctl --user list-timers --all` lists `fused-memory-memory-eval.timer`.

That deploy task must depend on task 3217. The runner writes one verdict
entry per tripwire item. The dashboard reader
(`dashboard/src/dashboard/data/memory_evals.py::_read_verdicts`) still keys
verdicts by `(eval_id, metric_id)` and keeps the first, so it would show an
alarming tripwire as clear whenever its first item passes. Task 3217 re-keys
that reader. Until it lands, the first scheduled run would publish a verdicts
file the Memory tab misreads.

### Nightly quality snapshot (03:45)

**What it does.** Measures each project's `main` once a night, through
`scripts/quality_snapshot_cadence.py` (its module docstring and `--help`), with
the factory instrument the tree's structure selects
(`scripts/quality_snapshot_cadence.py::_instrument_for`). A root
`pyproject.toml` means `scripts/quality_metrics_snapshot.py`. Otherwise a root
`Cargo.toml` means `scripts/rust_metrics_snapshot.py` under the rules file
`scripts/rust_metrics_rules/<project_id>.toml`. A tree with neither fails the
run. The skip of a sha already measured at the same identity, and the pinned
tree the measurement runs in, are `plans/quality-dashboard-prd.md` decisions
18-19. It is pure CPU: no LLM, and it never commits. It is deliberately not
coupled to the legibility trickle.

| File | Role |
|---|---|
| `scripts/quality-snapshot@.timer` | the 03:45 cadence, one instance per project |
| `scripts/quality-snapshot@.service` | runs the wrapper; `OnFailure=` starts the alarm |
| `scripts/quality-snapshot-alarm@.service` | runs the alarm in a unit of its own |
| `scripts/quality_snapshot_alarm.py` | files the failure escalation |
| `scripts/install-quality-snapshot-timer.sh` | installs one project's instance |

**Instances.** The Python projects `dark_factory`, `solar_challenge`,
`solar_challenge_platform` and `scoping_intake`, and the Cargo project `reify`,
whose install is task 11691, the operator gate filed from task 10131.

**What the Rust path needs.**
- tokei and cargo on the systemd user manager's PATH.
  `~/.config/environment.d/995-user-path.conf` puts `~/.cargo/bin` there from
  boot (Linger=yes), so both resolve at 03:45 even after an unattended
  reboot. A missing tokei fails the run naming `cargo install --locked tokei`.
- rustup resolves cargo per tree, from the project's `rust-toolchain.toml`.
  Its version is not part of the identity: cargo supplies only package names
  and manifest paths.
- lizard from the factory `.venv`. It is in orchestrator's dev group, so
  `uv sync --all-packages` installs it, and it runs as `python -m lizard`
  under the measuring interpreter, whose lizard version params record.
- A rules file per Cargo project. A missing one fails the run naming the path;
  write it from the project's `/review-all` overlay, as
  `scripts/rust_metrics_rules/reify.toml` was.

A reify point costs about 10 minutes of wall clock (9m51s measured on a shared
clone, 2026-11-25), well inside the unit's `TimeoutStartSec=2h`.

**Where snapshots land.**
`/home/leo/src/dark-factory/data/quality-metrics/<project_id>/<as_of_sha>.json`,
which is gitignored. The pinned trees live under
`~/.local/state/dark-factory/quality-snapshot/<project_id>/` and are removed
after each run, but a run killed by `TimeoutStartSec` can leave one there:
remove the directory, then run `git -C <project_root> worktree prune`. Nothing
is committed by machine. `/review-all` copies its own baseline to
`plans/quality-metrics/` in its Phase 5, and its Phase 1 reads both homes
(`skills/review-all/SKILL.md`). The dashboard charts Python snapshots only. It
lists a Rust snapshot under "Not placed", with the Python instrument's refusal
naming the `rust-metrics-snapshot` instrument, until the Rust series of task
11692 lands. Until then reify's list grows one line per night.

**Deploy.** From the main checkout after landing, once per project:
`scripts/install-quality-snapshot-timer.sh <project_root>`. The project id
derives from the root, and the instance's root lives in
`~/.config/dark-factory/quality-snapshot/<project_id>.env`. An agent cannot
run it (see "The nightly ladder" above); this landing's deploy is task 9986.
reify's is `scripts/install-quality-snapshot-timer.sh /home/leo/src/reify`,
after `uv sync --all-packages` in the main checkout installs lizard (task
11691). It is done when `systemctl --user list-timers --all` lists
`quality-snapshot@<project_id>.timer`.

**When it fails.** The wrapper's `quality_snapshot_cadence:` line is in
`journalctl --user -u quality-snapshot@<project_id>.service`, and the
`OnFailure=` handler files one `infra_issue` info escalation, task id
`quality-snapshot-<project_id>`, on the dark_factory escalation server. A
handler that could not post shows as a failed
`quality-snapshot-alarm@<project_id>.service`.

**What is not watched.** A timer that stops firing pages no one: the alarm
covers only a run that fires and fails. No liveness predicate watches this
timer yet, which departs from the ladder rule above. Its deploy, task 9986, is
an operational human gate rather than a deterministic `before_done` task,
because `submit_task` refuses a `before_done` script that is not yet on main,
and 9986's morning-after check runs once. The predicate is a follow-up filed
from task 8464, modelled on `scripts/legibility/check_trickle_liveness.sh`.
Until it lands, check `systemctl --user list-timers 'quality-snapshot@*'`.

**Run now.** `systemctl --user start quality-snapshot@<project_id>.service`.

**Backfill.** Measure given shas through the same wrapper, at the unit's
priority:

```bash
systemd-run --user --wait --collect -p Nice=19 -p CPUWeight=10 \
  /home/leo/src/dark-factory/.venv/bin/python \
  /home/leo/src/dark-factory/scripts/quality_snapshot_cadence.py \
  --root <project_root> --project-id <project_id> --sha <sha> ...
```

A point costs about 200 CPU-s for dark_factory. The weekly point for a date is
main's first-parent sha as of 03:45 that day:
`git -C <project_root> log -1 --first-parent --before='<date> 03:45' --format=%H main`.
dark_factory's one-off backfill since 2026-10-08 is task 9986.

### Legibility trickle health probe (04:30)

**What it does.** Runs the three trickle probes once a night and files one
escalation if the pipeline has stopped producing, or if a census the trigger
fired never advanced census-state.

**When it runs.** The timer fires at 04:30, but the unit is `After=` its own
project's `legibility-trickle@`, so the probe starts, and its verdict arrives,
once that night's run has ended, possibly hours later. The slot alone does not
give that order: since task 8260 each pass waits for its merge-queue landing,
and the night of 2026-12-17 took 5h24m. systemd reports an empty
`ExecMainExitTimestamp` while a run is in flight as well as before the first
one since boot, so `check_trickle_liveness.sh` run by hand during a night still
answers "has never run". `TimeoutStartSec=82800` on the trickle bounds the
wait; without it a wedged night would hold the probe back forever, silently.

One case stays unordered: `After=` waits only for a run already queued, and
after a boot each timer's catch-up takes its own random delay of up to 300 s,
so the probe can start first. The progress probe then judges the previous
record, and passes its freshness check unless that record is already past
72 h. The liveness probe fails whatever the window: systemd forgot the exit
timestamp at the boot, so it answers "has never run". That run is DEGRADED in
the journal, and posts nothing unless another probe fails too.

**Why it exists** — this section is the single home for that argument; the
code, unit and test sites cite it rather than restating it. Before task 4514
nothing ran either probe. Every repo-wide reference to them was prose, a
docstring, a test or PRD text, and the only bindings either ever had were the
one-shot `before_done` milestone predicates on tasks 2587/2615 (both `done`;
a completed milestone predicate never runs again). A probe nobody invokes is
documentation. That absence is also why the `classify_run` vocabulary hole
task 4514 closed stayed latent so long: nothing was reading the verdict that
would have shown it.

**Shipping an installer is not binding a probe**, which is why deploying this
is tracked separately from landing it. The adjacent precedent:
`legibility-transcript-check@.{service,timer}` and its installer shipped under
task 2901 ("wire the transcript-persistence detector to run periodically"),
and that task went `done` while the timer stayed uninstalled on this host
until deterministic deploy tasks 5855/5856 installed it on 2026-09-24. Task
4681 later replaced that timer with recurrence chains.
Once the timer below is installed for a project, the "nothing runs the
probes" claim becomes historical **for that project only** — a second project
without the timer is back to the pre-4514 state.

**Five artefacts, five different questions.** Do not merge them again:

| Artefact | Answers |
|---|---|
| `scripts/legibility/check_trickle_liveness.sh` | Did the UNIT run? (reads `legibility-trickle@<project>.service`'s `Result`) |
| `scripts/legibility/check_trickle_progress.py` | Did SIGNAL flow? (reads the recorded run state) |
| `scripts/legibility/check_census_progress.py` | Did a FIRED census advance census-state? (reads the recorded census-fire streak plus the project's `docs/legibility/census-state.json`) |
| `scripts/legibility/check_trickle_health.py` | Runs the three on a timer and escalates |
| `scripts/legibility/check_trickle_health_liveness.sh` | Did the HEALTH unit run and reach a verdict? (reads `legibility-trickle-health@<project>.service`'s `Result` and `ExecMainStatus`) |

`check_trickle_health.py` **executes** the first three as subprocesses rather
than re-deriving any verdict, so there is no lockstep duplication to keep
in sync and `check_trickle_liveness.sh` stays byte-identical as its own
header comment requires.

It also runs in its **own** unit rather than as a second `ExecStart` on
`legibility-trickle@` — a failing probe must not flip the nightly's unit to
`Result=failed`, which is the very thing `check_trickle_liveness.sh` reads.
The full argument lives where the change it forbids would be made, in
`scripts/legibility-trickle-health@.service`.

**Run it by hand:**

```bash
uv run --project shared python scripts/legibility/check_trickle_health.py --project-id <project>
python3 scripts/legibility/check_census_progress.py <project> [N]
```

**Deploy it** — once per project, from the MAIN checkout after this change
has landed on main (the unit templates hardcode
`WorkingDirectory=/home/leo/src/dark-factory`, so a timer enabled against a
checkout without `check_trickle_health.py` goes `Result=failed` nightly):

```bash
scripts/legibility/install-trickle-health-timer.sh <project_id>
```

The installed units are copies, so an edit to a unit template reaches the host
only when its installer is re-run: this one for `legibility-trickle-health@`,
`install-trickle-timer.sh` for `legibility-trickle@`. Every project's instance
shares the one installed template, so a re-run for any project updates them
all.

An agent session cannot run the installer: `~/.config/systemd/user/` is
outside the sandbox write-set
(`orchestrator/src/orchestrator/agents/write_set.py::compute_write_set`), so
each project's deploy is a `task_kind='deterministic'` `before_done` task.
dark_factory's is task 6205; reify's is task 6312. A project's deploy is
done when `systemctl --user list-timers --all` lists
`legibility-trickle-health@<project_id>.timer`, not when the installer lands
on main.

**Liveness.** `check_trickle_health.py` exits 0 when healthy, 3
(`scripts/legibility/check_trickle_health.py::EXIT_DEGRADED`) when every probe
ran and at least one failed, and 1 when it reached no verdict: an unresolved
project id, or any uncaught exception including an `ImportError`, since 1 is
Python's own crash status. So a DEGRADED night leaves the unit `failed` with
status 3. That is the alarm, not a broken unit.
`check_trickle_health_liveness.sh <project_id> <hours>` counts
`Result=success`/`ExecMainStatus=0` and `Result=exit-code`/`ExecMainStatus=3`
as ALIVE. Never-ran, staleness, an abnormal `Result`, or any other status (1,
2 = a usage error or uv, 203 = exec failure) all FAIL. DEGRADED is not exit 1
because a crash would then read as a finding. The probe does not accept 0
alone because it would then fail a health unit that is correctly reporting a
broken trickle, as happened nightly from 2026-09-29 (task 6205). Binding: task
6902 filed one delayed-milestone predicate per project, each running
`check_trickle_health_liveness.sh <project_id> 72` with `after_secs=604800`:
task 10103 for dark_factory (after deploy 6205) and task 10104 for reify (after
deploy 6312). These milestones are one-shot: a `done` predicate never runs
again.

**Reading the verdict.** Each door has its own remedy, and conflating them
is how an operator ends up tuning the sampler for a crashed coder:

- **`failed` streak** — the run did not complete. Read `journalctl --user -u
  legibility-trickle@<project>`. Raising `budgets.max_daily_digest_bytes` or
  `sampling.top_fraction` will **not** help. The verdict reports
  `selected_count` and says only what that counter supports: above zero,
  signal DID reach the digest stage and the pipeline broke downstream of it;
  at zero the night is simply unfinished and where signal stopped is
  **unknown** (the nightly records its crash sentinel before the digest
  stage, so a `failed` night with nothing selected is ordinary).
- **owed date past recovery** — the retry backlog holds an owed date that the
  next night will abandon as older than `RETRY_MAX_AGE_DAYS` (7) days
  (`scripts/legibility/trickle_state.py::unrecoverable_owed_date`); the verdict
  names it. Retries run only after a finished pass, one per night, so it takes
  about a week of passes that did not finish. A pure deferral reaches it on its
  seventh consecutive night. The check reads the backlog, not a streak count,
  so one failed night inside the deferral counts the same, as does a finished
  night whose retry was itself capped, and a manual `nightly.py run --date`
  pass moves it only through what it does to the backlog. One deferred night
  is weather; a week has outlasted a
  weekly cap reset, and each further night that does not finish loses one more
  date. The verdict reports `consecutive_deferred_runs`,
  `consecutive_failed_runs`, `deferral_release_at` and the last recorded
  outcome and exit code. Read
  the DEFERRED reason in `journalctl --user -u legibility-trickle@<project>`
  (the verdict prints the `--since` window), and for a failed run its error.
  `no pool accounts resolved` is a config fault that never clears on its own
  (task 5635), and accounts named with credentials rejected need operator
  action; see the pool exhaustions under "Legibility trickle accounts
  (03:00)". Only an all-capped pool, or a reserve refusal with its release
  (`deferral_release_at`) still ahead, is weather, and then there is nothing
  to do. The abandoned dates' sessions stay minable by the census within
  `census.ledger_retention_days`. A failed streak takes precedence over this
  verdict, and this verdict takes precedence over the barren ones; it names no
  door and reports the carried `consecutive_barren_runs`.
- **`barren` streak** — the run completed and the sampler's doors dropped
  everything. Compare `budgets.max_daily_digest_bytes` against
  `sampling.top_fraction` / `per_stratum_min`; the verdict names which door
  the records went out of.
- **barren streak *carried forward*** — the streak is at threshold but the
  last recorded run was `failed`, not `barren` (the recorder carries the
  barren streak across a crash rather than advancing or resetting it). Both
  findings are real and the crash is the one you can act on: clear it from
  the journal first, then re-read the probe once a run has completed and
  re-observed the doors. The verdict deliberately names **no** door — the
  counters in that record belong to the crashed night, which legitimately
  has none.
- **barren streak *carried under a deferral*** — the streak is at threshold
  but the last recorded run was `deferred`: the usage cap deferred its
  coding, so it re-observed neither door. The streak is still unresolved.
  There is no crash to clear and no door to name; the deferral clears at the
  cap reset, so re-read the probe once a run has completed. This applies only
  while no owed date is past recovery; once one is, the owed-date verdict
  above replaces it.
- **`missing` / `malformed` / stale** — the recorder itself stopped. The
  nightly is not writing state at all, so neither streak means anything yet.
- **`quiet`** — a legitimately quiet night. Never alarms, by construction.
- **`deferred`** — a usage-cap night (`coder.is_cap_deferral`): its digests
  were selected and the cap deferred their coding. No action; it self-clears
  at the reset. It keeps `last_productive_at`, the barren streak and the
  failed streak unchanged, adds one to `consecutive_deferred_runs`, and owes
  its date a retry (see "Retried nights"). A finished night resets
  `consecutive_deferred_runs` and a failed one carries it. No verdict reads
  that count; the OK line reports it. `deferral_release_at` follows the same
  streak: the earliest release the pool promised it, kept by a failed night
  and cleared by a finished one. The nightly escalates a deferral that has
  outlived it.
- **census fired without advancing** — the census trigger FIREd on at least N
  (default 3) consecutive recorded trickle nights while `last_census_at`
  stayed put, and every such night launches a paid census. A census deferred
  for usage headroom **counts**, so check the census's own `legibility census
  deferred` info escalations first. Otherwise read `journalctl --user -u
  legibility-trickle@<project> --since <since>` for the census child's lines;
  the verdict names `<since>` and the outcome lines to look for. Nights where
  the trigger was not evaluated (a failed or capped trickle) neither break nor
  extend the streak. A census that advances clears the verdict at once,
  because the probe re-reads census-state live. For the `census: commit did
  not land` and landing-gate shapes, see
  [Unlanded legibility writes and the quarantine](#unlanded-legibility-writes-and-the-quarantine).

**Retried nights** (task 5678). A night that did not finish (a non-zero exit,
or a usage-cap DEFERRED night) leaves its date in the `retry_backlog` key of
`trickle-state.json`, as `{date: unfinished attempts}`. A DEFERRED night
records `outcome: deferred` and `capped: true`, and leaves
`last_productive_at` unchanged, since it coded nothing.
The next night whose own pass finishes runs one extra pass for the oldest
owed date, with its own byte budget. That pass skips sessions the session
ledger already holds and never launches a census. It rewrites only `retry_backlog`, so the rest of the
file, and the progress probe's verdict, still describe the scheduled night. A
failed retry exits the unit non-zero, exactly like a failed night. In the
journal, grep `retrying <date> from the retry backlog`, and the WARNING
`abandoning <date>`: a date past `RETRY_MAX_AGE_DAYS` or `RETRY_MAX_ATTEMPTS`
(`scripts/legibility/trickle_state.py`) is dropped from the backlog. Its
sessions stay minable by the census within `census.ledger_retention_days`.
A date the timer never ran at all (the host down across several 03:00s, or a
catch-up that starts after UTC midnight) enters `retry_backlog` with 0
attempts (task 6548). The gap is measured from `last_scheduled_target_date`,
the target of the last SCHEDULED pass
(`scripts/legibility/trickle_state.py::never_run_dates`). A manual
`nightly.py run --date` pass never moves that cursor, so a backfill is not
mistaken for a gap. When every later night finishes, an outage of up to
`RETRY_MAX_AGE_DAYS` missed nights is fully recovered, one date per night;
each later night that does not finish costs the oldest owed date. Never-run
dates already past the window are abandoned in one WARNING,
`abandoning <n> never-run date(s) <first>..<last>`.
The 03:00 scheduled pass after a post-midnight catch-up re-targets the date
the catch-up already ran. Because the schedule cursor has already reached
that date, that pass draws the night's full sample again and codes only the
selected sessions the session ledger does not hold, so it never re-codes a
session the catch-up ledgered (task 7025;
`scripts/legibility/nightly.py::_ledger_skips`). Its journal says how many
it left out: `<k> of <n> selected session(s) already-coded, not re-coded`.
The sample is not guaranteed to be the catch-up's: a session that was still
running at the catch-up has grown by 03:00, which can change its stratum,
its dedupe representative or the budget cut, so the pass may code a session
the catch-up did not select. A manual `--date` pass still re-codes
everything.
The progress probe's OK line prints `consecutive_deferred_runs=<n>`,
`deferral_release_at=<iso>` (`None` when no promised release stands) and
`retry_backlog=<n> owed (oldest <date>, window 7 days)` (`retry_backlog=0 owed`
when nothing is owed), so a growing deferral or backlog, and when a deferral
should clear, is visible before any verdict fires.

**The escalation it files.** `task_id=legibility-trickle-health-<project_id>`
(deliberately distinct from the nightly's own
`legibility-trickle-<project_id>`, so the two histories stay separately
readable), `category=infra_issue`, `severity=info`. It stays **silent** in two
cases: a liveness-only failure (a unit that ran and failed is already owned by
the nightly's own escalation for that same run), and a night for which
`trickle-state.json` **records** `barren_escalated: true` — the nightly posted
its barren-streak escalation and wrote down that the post landed — **and only
while that record is still fresh** (within the same `max_age_hours` window the
progress probe uses). The probe never re-derives the nightly's threshold, so a
nightly whose post failed, or one running at another threshold, does not
silence it; and a recorder that stops on the threshold night goes stale, so
nothing silences it permanently. A document written before the field existed
reads `barren_escalated unrecorded` and does not suppress: at most one extra
info escalation, on the first night after deploy, and its detail says why.
Those silence cases apply to the progress and liveness probes only: a
census-probe failure **always** posts, because nothing else escalates an
unadvanced-fire streak. A non-zero exit is the authoritative signal whether or
not the POST landed. The owed-date-past-recovery verdict posts like any other
failing progress verdict. When its last night was deferred or failed, that
night recorded `barren_escalated: false`, so nothing suppresses it.

Two liveness-only failures have no nightly escalation behind them, so only the
journal shows them. One is the boot catch-up under "When it runs" above. The
other is a night stopped by `TimeoutStartSec` (`Result=timeout`). A pass
stopped inside its own landing still posts the refused commit; stopped anywhere
else, it posts nothing and records nothing. If that was the retry pass, the
scheduled pass had already recorded, and nothing posts unless the owed date
nears the end of its 7-day window. If it was the scheduled pass, the previous
record stands, and posts once past 72 h unless a later night records first.

The nightly escalates when the barren streak reaches its threshold
(`trickle_state.DEFAULT_MAX_BARREN_RUNS` (3), or
`nightly.py run --max-barren-runs N`), again on a bounded doubling of it (the
threshold times each entry of
`scripts/legibility/trickle_state.py::BARREN_ESCALATION_MULTIPLES`), and then
not again for that streak. The schedule counts streak values, not nights: a
failed or deferred night carries the streak without advancing it. A productive
or quiet night resets the schedule. On
every other night of a streak at or past the threshold this health probe posts,
because that night's record says `barren_escalated: false`. To read whether the
nightly escalated, run
`python3 scripts/legibility/check_trickle_progress.py <project> <N>`: every
verdict on a readable record, and its OK line, prints `barren_escalated=` as
`True`, `False`, or `unrecorded`.

**Where the state file lives.**

```
<passwd home>/.local/state/dark-factory/legibility/<project_id>/trickle-state.json
```

Resolved from the invoking user's **passwd entry**, and deliberately **not**
from `XDG_STATE_HOME` or `HOME`. This looks like an XDG violation and is not:
the file's identity is "this host's legibility state for this user and
project", not "this process's state dir", and two processes that must agree on
one file cannot each resolve it from their own environment. The writer is
`legibility-trickle@<project>.service` under the `systemd --user` manager
(user-record `HOME`, no shell rc); the reader is this timer, a dev shell, or a
future orchestrator-exec'd `before_done` predicate inheriting whatever shell
launched the orchestrator. Nothing pinned those to agree, and under the old
resolution they silently read and wrote different files.

`DARK_FACTORY_LEGIBILITY_STATE_ROOT` is the single supported relocation
lever. **No shipped unit sets it** — production always takes the anchored
branch — and if you do set it, set it for **both** units at once: pinning one
half is exactly how the writer/reader divergence comes back.

### Unlanded legibility writes and the quarantine

**What happens.** The trickle's codebook dump
(`scripts/legibility/nightly.py::_commit_stage`) and the census's outputs
(`scripts/legibility/census_run.py::persist`: the report `.md`, its `.json`
record, the codebook, `census-state.json`, and the payloads file under
`--dry-run-filing`) land by one of two routes, picked once per run from the
target's `legibility.yaml` `landing` field
(`scripts/legibility/landing_route.py::open_write_landing`). Dark-factory is
`merge_queue`; every other target is `direct` (the default) until task 7501
decides theirs.

- **`direct`.** The outputs are written in, and committed into, the target's
  main checkout by `scripts/legibility/unlanded.py::commit_only`, which never
  skips the hooks. A write does not land when the pre-commit hook refuses it,
  when a lock is still contended after `unlanded.py::COMMIT_ATTEMPTS`
  attempts, when git fails for any other reason, or, for the census only,
  when its `census.landing_gate` command does not pass
  (`scripts/legibility/landing_gate.py`).
- **`merge_queue`.** The run reads its tracked legibility files from, and
  writes its outputs into, a detached generation worktree of main's tip in a
  scratch dir, and lands them as one merge request through
  `scripts/legibility/queue_landing.py::land`
  (`scripts/_merge_queue_landing.py::land_files`, deploy label
  `legibility-<project_id>`, waiting up to
  `queue_landing.py::LANDING_TIMEOUT_SECS`). The main checkout is never
  written. A write does not land when the queue refuses the request or the
  wait times out; the queue's reason is in the escalation detail. The
  census's local landing gate is not run (its verdict is `merge-queue`): the
  codebook yaml and the census json are outside
  `narrow_merge_gate.docs_paths`, so the request is not docs-only and takes
  the full merge gate in the normal lane, which runs the same tests.

  A run first asks whether an earlier legibility landing of its project may
  still land (`queue_landing.py::in_flight`, which tears down every deploy
  branch that no longer can). If one may, the run writes nothing, and this is
  benign: the trickle raises a `landing_in_flight` alarm and records the
  night `failed`, so its date is retried like any failed night; the census
  prints `census: SKIPPED for <project_id> -- <reason>` and exits 0, and the
  next fire tries again. If the generation worktree cannot be made (main is
  missing, or `git worktree add` failed), that is a fault
  (`landing_route.py::SkipCause.NO_GENERATION_TREE`): the trickle raises a
  `no_generation_tree` alarm and records the night `failed`; the census
  escalates it as a failed precondition and exits 1.

  A landing git confirms on main whose copy in the main checkout is not yet
  synced is a landing on this route (the route never reads the main
  checkout): it is journaled and treated as landed. A landing that timed out
  or was interrupted, whose cancel the queue refused, keeps its deploy and
  may still land: the escalation then says it may still land instead of
  "NOT advanced", and its quarantine must not be re-applied until that
  request settles (`merge_status` on the deploy branch named in the detail).

Then `unlanded.py::roll_back` copies every written file into a fresh
quarantine dir FIRST, and only then restores those paths to HEAD in the index
and the worktree; a path HEAD does not track is deleted. On the direct route
that is the main checkout, and if the copy cannot be made, the checkout is
left untouched (dirty) instead. On the queue route the copies come from the
generation worktree, which is removed once the roll-back completes, so the
main checkout is never dirty. If the quarantine cannot be written there, or
the restore fails, that worktree is KEPT
(`scripts/legibility/queue_landing.py::roll_back`): detached, registered in
the target repo's `git worktree list`, under a `legibility-generation-*`
scratch dir, and the escalation names it. `census-state.json`
rolls back with the rest, so `last_census_at` and the session watermark do not
move, and the trigger fires again on its next evaluation. Three effects are
not undone, or were never made:

- Census remediation tickets are filed before the commit; the escalation
  lists them.
- Census sessions are ledgered only after a landed commit, so none are
  ledgered.
- A trickle night is recorded `failed`, and neither its ledger nor its census
  stage runs. Its date is re-coded later (see "Retried nights" under
  [Legibility trickle health probe (04:30)](#legibility-trickle-health-probe-0430)).

**Reading the escalation.** Each is an `escalate_info` with
`category=infra_issue` and `severity=info`
(`scripts/legibility/alarm.py::raise_alarm`), under
`task_id=legibility-census-<project_id>` or
`legibility-trickle-<project_id>`. Summaries
(`census_run.py::_unlanded`, `_commit_refusal`, `_gate_refusal`;
`nightly.py::_commit_stage`):

- `legibility census commit did not land (<project_id>): outputs rolled back, census-state NOT advanced`
- `legibility census refused by its landing gate (<project_id>): outputs rolled back, census-state NOT advanced`
- either census headline followed by `(<project_id>): rollback INCOMPLETE, outputs left in <dir>`, where `<dir>` is the main checkout on the direct route and the kept generation worktree on the queue route (`unlanded.py::Rollback.left_in`)
- `legibility census landing unconfirmed, its merge request may still land (<project_id>): outputs rolled back here, census-state may still advance on main` (queue route only)
- `legibility trickle codebook commit failed`
- `legibility trickle codebook landing unconfirmed: it may still land` (queue route only)
- `legibility trickle did not run for <project_id>: it cannot land tonight` (queue route: the `landing_in_flight` alarm, its detail naming the in-flight deploy branches, or the `no_generation_tree` alarm, its detail naming why no generation worktree)

The detail opens with git's diagnostic (the trickle's may be the committer's
traceback instead), or with the gate command's verdict and its output tail. Next
comes `refused content quarantined at <dir>; restored to HEAD: <paths>`, or
`rollback INCOMPLETE: <why>`, either one ending with a pointer to this section.
A census detail then lists the tickets filed before the commit. The census
child's own stderr line (`census: commit did not land -- ...` or
`census: landing gate refused the census -- ...`; census.py exits 1) is in
`journalctl --user -u legibility-trickle@<project_id>`.

**Where the quarantine is.** `<quarantine root>/<label>-<random>/<repo-relative path>`,
where `<quarantine root>` is `quarantine/` in the directory holding
`trickle-state.json`; its resolution and the
`DARK_FACTORY_LEGIBILITY_STATE_ROOT` lever are in "Where the state file lives"
above. Print it from its one home, `scripts/legibility/unlanded.py::quarantine_root`,
in a dark-factory checkout root:
`python3 -c 'import sys; sys.path.insert(0, "scripts"); from legibility import unlanded; print(unlanded.quarantine_root("<project_id>"))'`.
`<label>` is `trickle-<target date>` or `census-<census date>`. Use the dir the
escalation names. To list them newest first, `ls -lt <quarantine root>`; to see
what one holds, `find <dir> -type f`.

**Recovering.**

1. Fix why the write did not land first: the escalation names git's
   diagnostic, the queue's refusal reason, or (direct route) the gate
   command, which you can re-run by hand in the checkout.
2. Diff before you copy, for each file:
   `git diff --no-index <project_root>/<path> <dir>/<path>`. Lines the copy
   would REMOVE (`-` lines) are content that landed after the refusal, such as
   a later trickle night's sightings; then do not overwrite. Never re-apply a
   census's `census-state.json` once a later census has landed.
3. Decide whether to re-apply at all. For the trickle it is optional: the
   retry backlog re-codes the date. For the census it is optional too, since
   the next fire re-mines the window, but that pays for another census and
   files its tickets again, relying on the curator's dedup. Re-applying keeps
   the codebook's back-links to the tickets already filed
   (`census_run.py::_after_filing`). It does not ledger the census's sessions,
   which only a run whose own commit landed does
   (`census_run.py::_ledger_census_codings`), so the next census re-mines any
   of them its window still covers, the same re-mine cost a failed ledger
   write has.
4. On the queue route, re-apply through the merge queue from a worktree, per
   [§9](#9-working-in-the-main-checkout): add a worktree on a branch from
   main's tip, copy the files to their repo paths there, commit them on the
   branch, and land it with `/merge-queue`. The rest of this step is the
   direct route's re-apply: a normal hooked commit in the target's checkout.
   Copy the files to their repo paths,
   then `git -C <project_root> add -- <paths>` and
   `git -C <project_root> commit --only -m '<msg>' -- <paths>`. **Never
   `--no-verify`.** If the hook refuses again, the cause is not fixed: put the
   paths back with
   `git -C <project_root> restore --source=HEAD --staged --worktree -- <paths HEAD tracks>`
   and `git -C <project_root> rm -f -- <paths HEAD does not track>`, and
   return to step 1.

**Cleaning up.** Once the content is on main, or you have decided to drop it,
`rm -r <dir>`. Nothing else reads a quarantine dir, and nothing expires one.

**Rollback INCOMPLETE.** The escalation names `<dir>`, where the written
outputs still are.

- Direct route: `<dir>` is the main checkout. The paths are still dirty
  there, which blocks the target's redeploys and trips the dirty-tree guard
  ([§10](#10-troubleshooting)), so fix this first. If a quarantine dir is
  named, confirm it holds every written file by comparing it with the
  checkout; if none is named, copy the files out yourself. Then restore those
  paths to HEAD as in step 4.
- Queue route: the main checkout is clean and main's census-state did not
  advance. `<dir>` is the kept generation worktree. Copy the outputs out of
  it, into a quarantine dir or into a branch worktree to re-apply per step 4.
  Then remove the tree with
  `git -C <project_root> worktree remove --force <dir>` and `rm -r` its
  `legibility-generation-*` parent. Nothing expires a kept tree.

**Breaking a repeated-unlanded-census loop.** The signs: the same census
escalation recurs on every FIRE night, each adding a `census-<date>-*` dir
(`ls -d <quarantine root>/census-*` counts them), and after
`trickle_state.DEFAULT_MAX_UNADVANCED_CENSUS_FIRES` fires the 04:30 probe's
"census fired without advancing" verdict appears. Each repeat pays again for
mining, verify and synthesis. Two levers:

1. **Fix the cause** in the target repo (its hook, or the gate's failing
   tests) through a normal task. If the gate refuses the census's OWN output,
   that is a census defect: file it, and do not loosen the gate.
2. **Pause.** `legibility.yaml` has no census-only switch, so stop the trickle
   timer, which pauses the trickle and the census it launches:
   `systemctl --user stop legibility-trickle@<project_id>.timer`, or
   `disable --now` to survive a reboot. Do not stop a running
   `legibility-trickle@<project_id>.service`: that kills a census mid-run.
   While paused, the 04:30 probe reports the recorder stale, as expected.
   Resume only after lever 1, with `systemctl --user start` (or
   `enable --now`) on the timer, or by re-running
   `scripts/legibility/install-trickle-timer.sh <project_id>`.
   `Persistent=true` then starts a catch-up run at once, and the missed
   nights enter the retry backlog ("Retried nights").

Do not edit `legibility.yaml` uncommitted in the main checkout to pause it:
that trips the same dirty-tree guard.

### Orphaned-worktree reclaim (04:00)

The job reclaims the worktrees the orchestrator parked under
`<root>/.worktrees-orphaned/`
(`orchestrator/src/orchestrator/git_ops.py::GitOps.quarantine_worktree`), in
every project root fused-memory knows. Each parking keeps its work on its own
`task/<branch>-<ts>` branch, so removing the tree loses nothing. It runs as the
`orphaned-worktree-reclaim` recurrence chain, one deterministic predicate link
a day, since task 4681 retired its timer.

| File | Role |
|---|---|
| `scripts/reclaim-orphaned-worktrees-predicate.sh` | The chain's predicate: execs the wrapper with `--predicate`. Its path is a contract with the seed link |
| `scripts/reclaim-orphaned-worktrees.sh` | The wrapper: reads the fleet's roots, then execs the script under plain `python3` |
| `scripts/reclaim_orphaned_worktrees.py` | The sweep: stdlib only, no `uv`, no `.env` |

- **Which roots.** The wrapper reads `DASHBOARD_KNOWN_PROJECT_ROOTS` from the
  installed `fused-memory.service` through `scripts/lib/known_project_roots.sh`.
  The script sweeps each of those roots in order
  (`shared/src/shared/project_layout.py::known_project_roots`). Adding a
  project to `fused-memory.service` needs nothing on this chain. Nothing else
  should set the variable for it: the unit's value replaces an inherited one,
  and a WARNING names the difference. When nothing is read, the run sweeps the
  main checkout only, and the script logs one WARNING naming the variable.
  `--repo R` narrows a hand run to one root, as in
  `scripts/reclaim-orphaned-worktrees.sh --repo R --check`, and
  `--parking-root` is accepted only with it.
- **What it does per root.** A parking older than the 48 h floor is
  park-committed if dirty, and removed only once its branch resolves. The age
  model and the zero-content-loss guard are in the module docstring of
  `scripts/reclaim_orphaned_worktrees.py`. A root that is not a verified git
  toplevel reports `refused_target: true`. Nothing in that root is touched,
  and the other roots still run. The final `git worktree prune` acts on the
  whole repository. So it is skipped, with a WARNING naming the paths, when
  any registration git marks `prunable` lies outside the root's parking dir.
  That is task 2099's wipe: a prune run while the warm-lane mount was down
  dropped every lane registration. `pruned` says whether the prune ran.
- **Reading the output.** Stdout is one JSON object per line per root, in
  root order, each printed as its root finishes. Each carries `repo` (the
  root), `root` (its parking dir), `failed`, `skipped`, `refused_target` and
  `pruned`. Without `--predicate`, a skip, a failure or a refusal still exits
  0. If a root's sweep raises, that root's line carries only `repo`, `root`
  and `error`, and a WARNING with its traceback names the root. The remaining
  roots are still swept, and then the script exits 1. That is a defect in the
  script.
- **The gate.** With `--predicate`, a summary line follows the per-root lines,
  as the LAST stdout line: `clean`, `roots`, `failed_roots`, `refused_roots`,
  `error_roots`, `reclaimed`, `skipped`
  (`scripts/reclaim_orphaned_worktrees.py::RunVerdict`). The run exits 1 when
  any root has `failed > 0`, `refused_target` or an `error` line, 0 otherwise,
  and 2 on a usage error. `skipped` is counted, not gated. It also counts
  every eligible parking of a refused root, because that root's sweep was
  declined (`scripts/reclaim_orphaned_worktrees.py::build_report`), so a
  rise in `skipped` beside a `refused_roots` entry is the refusal, not the
  guard. A skip is the data-loss guard doing its job (a detached branch, or a dirty parking that
  cannot be park-committed), and failing on it would hold the chain at L2
  every night until someone hand-cleans a parking the sweep deliberately
  refuses to touch. The summary comes last because the runner keeps only the
  output's last 2,000 characters and stamps a trailing JSON object as the
  link's verdict note.
- **The predicate acts.** It reclaims as it checks, rather than running a
  read-only `--check`, which would report `failed` 0 by construction and gate
  nothing. Resolving a failed link re-runs the whole sweep, and that is safe:
  the sweep is idempotent, reclaims only what is still eligible, never deletes
  a branch, and a parking already removed is simply absent.
- **Hand run.** `scripts/reclaim-orphaned-worktrees-predicate.sh --check` runs
  the gate as a dry run: nothing is removed, but a refusal or an error still
  fails it. A change to the scripts needs no deploy once merged, because each
  link runs the main checkout's copy.
- **Out of scope.** A project whose `worktree_base` is relocated parks at
  `<worktree_base>-orphaned` (`GitOps.quarantine_base`), outside its root.
  This sweep does not cover it.

**Reading a failed link.** A link that exits non-zero files a born-at-L2
`milestone_check_failed`. Its detail carries the output tail, whose last line
is the summary naming the roots:

- `refused_roots`: that root is not a verified git toplevel, because it moved,
  was deleted, or is a stale `fused-memory.service` entry. Fix the roster or
  the checkout.
- `failed_roots`: a `git worktree remove` failed. The
  `reclaim_orphaned_worktrees:` lines above the summary name the parking, and
  `scripts/reclaim-orphaned-worktrees.sh --repo <root> --check` lists it
  again. Fix the cause.
- `error_roots`: the sweep raised in that root, a defect in the script. The
  WARNING with its traceback names it.
- No JSON last line: the run stopped before any summary. Exit 1 with a
  traceback means no roots were listed and the main checkout could not be
  resolved (`CheckoutRootError`), so nothing was swept. Exit 127, or another
  code with an `ERROR:` line, means the launcher, the wrapper or
  `scripts/lib/known_project_roots.sh` could not start. Fix the checkout or
  the scripts.

Then resolve the escalation. That re-runs the predicate, and the chain moves
on only when it passes. Until then the link is held and no successor is
minted, so no root, healthy or not, is swept on the nights in between. Do not
leave a failed link waiting on one bad root.

**The seed link** is task 15409, filed on 2026-12-25 by task 6489, task
4681's seeding follow-up, with its first fire at `2026-12-26T04:00:00+00:00`.
It could only be filed once the predicate was on main, because
`deterministic_task_guard` rejects a `before_done.script` that does not exist
yet. It depends on the timer-retirement task, task 15408
([Retiring a user timer for a recurrence chain](#retiring-a-user-timer-for-a-recurrence-chain)),
so the chain never runs beside the timer it replaces. Every link carries the
recurrence key `orphaned-worktree-reclaim`, and the `chains` section of
`/api/v2/dashboard/invariants` names the current link and its state. The
hourly re-mint sweep repairs a broken chain, so file a new seed only for a
chain that has ended (its current link `cancelled`). The link's metadata:

```
task_kind:   deterministic
milestone:   {mode: dated, at: <the first 04:00 Europe/London, ISO-8601 with its offset>}
before_done: {kind: predicate, script: scripts/reclaim-orphaned-worktrees-predicate.sh, timeout_secs: 900}
recurrence:  {key: orphaned-worktree-reclaim, interval_secs: 86400}
```

The interval runs from each link's terminal time (`docs/task-authoring.md`
§6.1), so the slot drifts later each night, by the run's dispatch latency
plus its duration ([The nightly ladder](#the-nightly-ladder)). The timer's last runs
took seconds. 900 s leaves room for a night with many parkings, each removal a
`git worktree remove`.

### Nightly legibility transcript check (04:00)

**What it does.** Runs `check_transcript_persistence.py`, task 2893's
registry-to-transcript reconciliation detector, once a day per project. It
alarms on "a session ran but left no transcript". On a finding the detector
posts an `escalate_info`, its own alarm pipeline. A record the session reaper
marked orphaned (exit_code 200,
`shared/src/shared/session/reaper.py::ORPHAN_EXIT_CODE`) that no session
hook ever bound (no `claude_session_id` or `claude_launch_session_id`)
is not checked, because nothing shows its session started. The output line
counts such records ("N unbound orphan record(s) not checked") without
changing the exit code. A sudden rise in that count means hooks stopped
binding session ids, which would also hide lost transcripts from sibling-mode
spawns.

It runs as two recurrence chains in dark_factory's task store since task 4681
retired the timers: `legibility-transcript-check-dark-factory` and
`legibility-transcript-check-reify`. Reify's chain lives here because the
detector's code and the timer instance it replaces both ran from this
checkout (`--project-id reify`), so a dark_factory link running the same
command is exactly equivalent.

| File | Role |
|---|---|
| `scripts/legibility/transcript-check-predicate.sh` | The chains' predicate, `<project_id>`: runs the detector with `--predicate` under `uv run --no-sync --project shared`. Its path is a contract with the seed links |
| `scripts/legibility/check_transcript_persistence.py` | The detector |

**The gate.** `--predicate` exits 0 when the detector reached a verdict and
every lost-transcript finding reached its own `escalate_info`
(`scripts/legibility/check_transcript_persistence.py::predicate_exit_code`).
It exits 1 on a finding the alarm could not post, and a crash or usage error
exits non-zero anyway. A finding alone does not fail the link. It names a
session that already ran, and the detector re-finds it for the whole 48 h
lookback, so a failed link resolved by a re-run would re-post a duplicate info
and fail again until the session aged out. Findings keep their own pipeline,
so nothing is filed twice. The case the timer lost silently, a finding while
the escalation server was down, now lands as a durable born-at-L2 carrying
the output tail. The last stdout line is
`{missing, escalated, skipped_unbound_orphans}`: counts, never session ids,
because the verdict note is ingested into memory.

**Reading a failed link.** If the last line reads `escalated: false` with
`missing` of 1 or more, the escalation server was unreachable: check it is
up, then resolve the escalation. That re-runs the check, which re-posts the
finding and passes. If there is no JSON last line, the run never reached a
verdict. A traceback in the tail is a detector crash. Exit 127 with an
`ERROR:` line means the launcher could not load `scripts/lib/resolve_uv.sh`
or resolve `uv`.

**Liveness.** The chain gauge (`scheduled`, `overdue`, `paused` in the
`chains` section of `/api/v2/dashboard/invariants`) is the "does it run?"
signal. It replaces `check_transcript_check_liveness.sh`, deleted with the
timers. That probe's only bindings, the one-shot predicates of tasks 5857 and
5858, were `done`, and a done predicate never runs again.

**Why no `--check-preventer`.** With the flag, the detector also fails when
`skills/spawn/spawn-claude.sh` stops exporting
`CLAUDE_CODE_FORCE_SESSION_PERSISTENCE=1`. Task 5859 decided to leave it off,
and the chains inherit that decision. The reason task 2901 gave (DD2: the
guard regex missed the script's mid-line export, so the check would fail every
night) has been false since task 2923 fixed the regex on 2026-07-23, and
`scripts/tests/test_legibility_transcript_persistence.py::test_main_check_preventer_passes_on_committed_spawn_script`
now pins that the guard recognises the committed script. The current
reasons:

- **The export is already a merge gate.**
  `tests/scripts/test_spawn_claude.py::test_spawn_exports_session_and_parent_ids`
  and `::test_spawn_id_exports_fail_soft_when_registry_faults` run the real
  script against a fake `claude` and assert the child sees the variable set
  to `1`, so a change that drops the export cannot land. The nightly guard
  would only re-check a tracked file after the fact, by regex.
- **A preventer-only failure files nothing.** `run_check` POSTs only when
  there is a lost-transcript finding, so the link's born-at-L2 would be the
  only record of a fact the merge gate already pins.
- **It would give a failed link a second meaning**, where this section reads
  it as an unposted finding.
- **It is not per-project.** The guard reads the dark-factory checkout's
  spawn script whatever `--project-id` names, so both chains would report the
  same fact.

**The seed links** are task 15410 (`dark_factory`) and task 15411 (`reify`),
filed on 2026-12-25 by task 6489 with the same first fire,
`2026-12-26T04:00:00+00:00`, under the same rules as the reclaim's seed above: each
depends on the timer-retirement task, and a new seed is filed only for a
chain that has ended. The two differ only in `args` and the key:

```
task_kind:   deterministic
milestone:   {mode: dated, at: <the first 04:00 Europe/London, ISO-8601 with its offset>}
before_done: {kind: predicate, script: scripts/legibility/transcript-check-predicate.sh, args: [dark_factory], timeout_secs: 300}
recurrence:  {key: legibility-transcript-check-dark-factory, interval_secs: 86400}

task_kind:   deterministic
milestone:   {mode: dated, at: <the first 04:00 Europe/London, ISO-8601 with its offset>}
before_done: {kind: predicate, script: scripts/legibility/transcript-check-predicate.sh, args: [reify], timeout_secs: 300}
recurrence:  {key: legibility-transcript-check-reify, interval_secs: 86400}
```

The timer runs these replace took 1 to 5 s. Their history: task 2901 shipped
the units, and deploys 5855/5856 (task 4557) installed them on 2026-09-24.

### Retiring a user timer for a recurrence chain

When a recurrence chain takes over a timer's job, the timer must go, or the
job has two runners. For the reclaim, two sweeps at 04:00 would race on the
same parkings, and the loser of each `git worktree remove` counts a spurious
`failed` that blocks the chain. For the transcript check, every finding would
be filed twice. The repo half lands with the chain's predicate: the committed
units, installers and `scripts/expected_user_timers.py::EXPECTED_TIMERS`
entries are deleted, because setup-host arms every entry and a committed
timer is a re-arm vector. The host half cannot land that way, because
`~/.config/systemd/user` is outside every agent lane's write-set
(`orchestrator/src/orchestrator/agents/write_set.py`). It runs as a
deterministic deploy task, R, through `scripts/retire-user-timers.sh`:

- **What it does.** It runs `disable --now` on each `--timer`, tolerating a
  failure. It removes each `--unit-file`, a bare name in the user unit dir,
  then reloads the daemon. It exits 0 only when
  `systemctl --user list-timers --all` lists none of the timers and none of
  the files exist. Success is the end state, so re-running the script is safe
  and a second run is a no-op. A `--unit-file` containing `/` is a usage error
  (exit 2) before anything runs.
- **Order.** Every seed carrier depends on R, a dependency set at filing
  (`submit_task`'s `dependencies`, or `add_dependency` under planning mode).
  So a failed retirement holds the chains back with R's own born-at-L2, and
  the timer stays the only runner. Minted successors copy no dependencies, so
  only link-1 waits.
- **A failed R.** Resolving R's escalation does not re-run the script. Once
  `before_done_ran_at` is stamped, the deterministic runner drives a resolved
  deploy to done without a re-run
  (`orchestrator/src/orchestrator/deterministic_runner.py::_I1_NOT_RERUN_LINE`),
  with `done_provenance.kind='deterministic-deploy-unverified'`. So before
  resolving, check the end state by hand: `systemctl --user list-timers --all`
  lists none of the timers, and no `--unit-file` exists in the user unit dir.
  If either check fails, re-run the script by hand with R's args.
- **The gap is safe.** Deleting the committed units before R runs costs
  nothing: the installed copies are full copies, and their `ExecStart`
  targets survive, so the timers keep running unchanged until R retires
  them.
- **Before seeding**, check that no live link already carries the chain's
  key: the `chains` section of `/api/v2/dashboard/invariants` names it.

The R for these three chains, filed by task 6489 as task 15408 on 2026-12-25:

```
task_kind:   deterministic
before_done: {kind: deploy, script: scripts/retire-user-timers.sh, timeout_secs: 120,
              args: [--timer, reclaim-orphaned-worktrees.timer,
                     --timer, legibility-transcript-check@dark_factory.timer,
                     --timer, legibility-transcript-check@reify.timer,
                     --unit-file, reclaim-orphaned-worktrees.service,
                     --unit-file, reclaim-orphaned-worktrees.timer,
                     --unit-file, legibility-transcript-check@.service,
                     --unit-file, legibility-transcript-check@.timer]}
```

Task 15412 depends on the three seeds. Once each chain has turned once, it
records each chain's first link-to-successor turn in
`docs/prds/recurring-deterministic-tasks.md` (boundary B10).

### Nightly canonical/topic coverage census (05:00)

**What it does.** Measures how much of the memory corpus actually carries
the `topic` / `canonical` metadata the vocabulary contract specifies, trends
that against the previous runs, and then **rehearses** the sweep that would
close the gap — one job, in that order, so an operator reads the shortfall
and the proposed stamping in the same journal entry. None of it runs until
the timer is armed on the host — see **First run: arm the timer.** below.

The measurement is a deterministic paginated Qdrant `count` + `scroll`, not
a semantic search: a coverage number derived from ranked retrieval could not
distinguish "the record is absent" from "the record ranks below *k*", which
is the exact ambiguity this instrument exists to resolve.

**Why its own timer, and not task 3136's report.** The charter strongly
preferred emitting these columns from task 3136's duplicate-audit report over
standing up a second timer, and made that conditional on 3136's state. 3136 is
still `pending` — neither its report script
(`fused-memory/scripts/duplicate_cluster_report.py`) nor its timer
(`scripts/fused-memory-duplicate-audit.timer`) exists — so there is no report
to add columns to and no cadence to borrow, and a dedicated timer is what ships
a measurement now. Should 3136 land later, folding this census into its report
and retiring this timer is the cheaper shape and is the preferred follow-up.

| File | Role |
|---|---|
| `scripts/memory-metadata-coverage-census.sh` | Wrapper: census, rehearse, then land through the merge queue |
| `scripts/memory-metadata-coverage-census.service` | `Type=oneshot` around the wrapper |
| `scripts/memory-metadata-coverage-census.timer` | `OnCalendar=*-*-* 05:00:00` |
| `scripts/install-memory-metadata-coverage-census-timer.sh` | Installer |
| `fused-memory/scripts/census_memory_metadata.py` | The census (the gauge) |
| `fused-memory/scripts/retro_stamp_topics.py` | Task 3201's retro sweep (the mechanism) |

**The artifacts**, all committed, all regenerated by every run:

| Path | What it carries |
|---|---|
| `plans/memory-metadata-census-report.json` | Full report: every value, every named row |
| `plans/memory-metadata-census-report.md` | The human twin, rendered from that same dict |
| `plans/memory-metadata-coverage-history.json` | Append-only trend — headline **scalars only** |

The history file carries scalars and no per-topic tables on purpose: a
nightly timer appending a full topic breakdown would grow a committed file
without bound. Retention is capped at 90 runs and any drop is **disclosed in
the file** rather than silently truncated. Measured on the committed file
(16,022 bytes for 3 runs at the current two-project shape): **~5.2 KiB per
run, so ~470 KiB once the retention window is full** — the bound the cap
buys, worth knowing before reading the per-night figure below, because the
file is rewritten whole every night rather than appended to in place.

**Reading the `kind` vocabulary drift block.** The JSON's top-level
`kind_registry_drift` (schema 6) and the markdown's `## Kind vocabulary drift`
score the live `kind` population against the frozen
`memory_metadata.KIND_REGISTRY`. `unregistered` lists live values that are not
in the registry; `absent_from_corpus` lists registry values with no live
record. A growing unregistered count is the **expected** steady state: PRD §10
open question 1 was ruled option (b), so `kind` membership only warns (a
non-str `kind` is still a fatal type defect under `memory_metadata.enforce`).
Do not top up the registry, regenerate the frozen oracle fixture, or file a
"registry is stale" task. What is worth a look is a step change in `unregistered_records`
concentrated on a few values. That means a first-party writer started emitting
an unregistered kind, as `fused-memory/scripts/cleanup_pin_queue_edges.py` does
with `pin_queue_edge_cleanup_audit`. The trend is
`git log -p plans/memory-metadata-census-report.md`. The old
`memory_metadata.enforce_kind_registry` key is retired: a fused-memory config
still carrying it loads with a `retired key(s)` WARNING, so delete the line.

**What landing all three nightly costs, stated rather than assumed.** The
two report artifacts are full rewrites every run (measured: JSON 1.04 MiB /
markdown 223 KiB raw; 90 KiB / 47 KiB zlib-compressed, which is what git
stores loose), against 5.2 KiB for the history *today* — the history is
rewritten whole each night too, so its share of the nightly write grows with
the series toward the ~470 KiB full-window bound above, rather than staying
at one row's worth. Counts shift nightly on a live corpus, so a quiet night
is rare and the job writes roughly **140 KiB of new loose object content per
night, ~50 MiB per year** before `git gc` delta-compresses the
near-identical successive versions. That is deliberate,
not an oversight: the JSON is a **cited, read** artifact —
`fused-memory/scripts/memory_eval_retrieval_probe.py`
(`DEFAULT_CENSUS_PATH`) reads it from the repo, so a snapshot that is
only regenerated on demand would be silently stale for whoever reads it
next. Each drift night also costs **one full-gate merge**: the request is
submitted to the normal lane unverified, and the queue moves a request to the
docs lane by itself only when every path it lands is on
`narrow_merge_gate.docs_paths`; the census JSON is not, so the landing pays
the project's whole merge gate. If the growth
or the gate cost ever needs bounding, the `ARTIFACTS` array in the wrapper
is the single place that decides which paths are landed — change it there,
and update this paragraph.

**The regen command** — what the report's own `regen` line reproduces, and
the invocation the wrapper makes, on the generation worktree's own copy of
the script (below), so the report's recorded paths stay repo-relative:

```bash
uv run --no-sync --project fused-memory python \
    fused-memory/scripts/census_memory_metadata.py --top-n 400
```

`--top-n 400` matches the committed artifact's recorded params, so a
regeneration diffs as content drift and never as a rendering-width change.
For an **ad-hoc look that must not enter the trend**, add `--no-history`:
the committed series belongs to the nightly run.

**The job lands its artifacts through the merge queue.** The history file
is append-only and *is* the trend, so a night's row has to reach main. It
must get there without writing the machine-operated `project_root`
checkout: uncommitted state at a landed path there makes the lane refuse to
advance main, which halts the whole queue (`wip_overlap`).

- The census measures a **generation worktree**, a detached `git worktree
  add` of main's tip under a scratch directory, running that worktree's own
  copy of the script under `project_root`'s uv project. The census writes
  its artifacts beside its own file, so `project_root`'s working tree is
  never written. The worktree is removed on exit.
- The artifacts that changed there are landed by
  `scripts/_merge_queue_landing.py::land_files` as one commit,
  `chore(census): nightly canonical/topic coverage census <UTC date>`, on a
  unique `task/deploy-memory-metadata-census-<UTC stamp>` branch, through
  one unverified merge request submitted to the normal lane (the queue lanes
  a request itself, and the census JSON is not a docs path, so it stays
  there). There is no carrier task:
  the deploy branch is both the request's task id and its branch.
- The run **waits** for its landing to settle, confirmed by git, before it
  exits. The request is named on stderr as soon as the queue accepts it.
  `CENSUS_LANDING_TIMEOUT_SECS` (72000 in the unit) bounds the wait, and
  `TimeoutStartSec=82800` bounds the run, measuring included, so the next
  05:00 finds the oneshot inactive. A stop (a unit stop, or that timeout)
  cancels the request first and ends the run 143.
- **One census request at a time.** Before main's tip is taken, the wrapper
  calls `scripts/_merge_queue_landing.py::reclaim_retained_deploys`. A
  census deploy an earlier run *retained* (its cancel refused, or the
  orchestrator down at a stop) is torn down once main carries it or the
  queue reports it settled, so a row that lands just then is under
  tonight's rather than in conflict with it. One that may still land makes
  the night `skipped:landing-in-flight`: it measures and lands nothing, so
  two requests never conflict on the append. A worktree of such a branch
  that the landing did not make is never force-removed; stderr names it.

Like both other steps it is **best-effort**: a refused or failed landing is
narrated and never propagated. A night that cannot land, because the queue
cannot be asked or an earlier landing may still land, measures nothing
(`census=skipped`). A night with no retained deploy whose corpus did not
drift asks the queue nothing. `CENSUS_COMMIT=0` skips the reclaim, measures
and rehearses in the generation worktree but lands nothing, and its
artifacts are discarded with the worktree. For an **ad-hoc look**, run the
regen command above directly, with `--no-history`.

**Reading the output.** Every line is prefixed
`memory-metadata-coverage-census:` and the run ends with one summary line
carrying all three steps' exit codes:

```
memory-metadata-coverage-census: done (census=0 stamp=0 commit=0 commit-step=landed:mr-…)
```

| `commit-step=` | Meaning |
|---|---|
| `landed:<request id>` | Landed on main; the deploy branch when the queue named no request id |
| `skipped:no-drift` | Nothing changed; no queue call was made |
| `skipped:disabled` | `CENSUS_COMMIT=0` |
| `skipped:landing-in-flight` | An earlier night's census deploy may still land (stderr names it); `census=skipped` |
| `skipped:not-a-git-repo` | `$REPO` is inside no checkout; measured in place |
| `refused:repo-not-toplevel` | `$REPO` is not its checkout's root; `census=skipped` |
| `refused:no-escalation-port` | `$REPO/dark-factory-orchestrator.yaml` names no `escalation.port`; `census=skipped` |
| `failed:generation-worktree` | No main, or the worktree could not be added; `census=skipped` |
| `failed:<tag>` | `land_files` refused, or the reclaim before measuring failed (then `census=skipped`); `<tag>` is a `scripts/_merge_queue_landing.py::LandingFailure` value (`not_landed`, `timed_out`, `checkout_dirty`, …) |
| `failed:no-verdict` | A landing step printed no token |

A landing is confirmed by its request: `merge_status` on the id answers
`done` and its `merge_finalized` event carries `state: done`, while
`git log --first-parent main` shows a `Merge
task/deploy-memory-metadata-census-… into main` commit.

```bash
journalctl --user -u memory-metadata-coverage-census.service -n 100
systemctl --user list-timers memory-metadata-coverage-census.timer
```

**`census=1` is routine, not a fault.** The census exits 1 whenever
`coverage.complete` is false — the corpus is live and orchestrators write to
it *during* the scroll, so unsynchronised reads disagree on some nights. The
artifacts are written anyway and carry the evidence of exactly which cell
fell short. The wrapper always exits 0 for the reason the whole §12 family
shares: a recurring `oneshot` that can fail enters systemd `failed` state
and stays there, silently ending the trend. A red run is found by reading
the summary line, not the unit state — and a `commit=` other than 0, narrated
as `commit-step=refused:*` or `commit-step=failed:*`, is the one worth acting
on. Almost always that night's row did not reach main; two tags differ.
`failed:checkout_not_synced` means the row DID land, and only
`project_root`'s copy of the artifacts lags main's. `failed:timed_out` or
`failed:interrupted` whose stderr says the deploy was kept may still land;
the next night's reclaim reports it in flight, or tears it down.
`scripts/memory-metadata-coverage-census.sh` is the source of the full
`commit-step=` token vocabulary.

**A census deploy reported in flight for several nights** is one the queue
still answers live, or one it cannot be reached about. Ask the queue with
`merge_status(branch="deploy-memory-metadata-census-<stamp>")` (the branch
stderr names, without `task/`). If it is not going to land, cancel it with
`merge_cancel(request_id=…)`. The next night's reclaim then tears the
branch and worktree down and lands.

**Is it producing readings?** One command answers it, and it is the runbook
predicate of verify gate task **5864**:

```bash
scripts/check_memory_metadata_census_reporting.py 72
```

Exit 0 means the service's last run succeeded inside the window *and* the
newest history row is inside it too. Non-zero means escalate, with one named
verdict on stderr: `NOT INSTALLED` (LoadState `not-found`; run the
installer), `MASKED` (the timer cannot start a masked service; unmask it if
the mask is not deliberate, then run the installer), `NOT LOADED` (any other
LoadState; `systemctl --user status` names why systemd rejected the unit
file), `NEVER RAN` or `STALE LAST RUN` (both carry the `list-timers`
check for whether the timer is armed), `FAILED LAST RUN` or
`UNREADABLE LAST RUN` (read the journal; a run that failed is reported as
failed even when it is also stale), `STALE HISTORY ROW` or an unreadable
history artifact, and `UNREADABLE UNIT STATE` (`systemctl` itself failed).
The probe reads only the service's state, so a timer that is not armed
surfaces as `NEVER RAN` or `STALE LAST RUN` rather than as a verdict of its
own.

It reads `$REPO/plans/memory-metadata-coverage-history.json` with the
wrapper's own `REPO` default, so **run it with `REPO` unset**. The service
sets no `REPO`, so every nightly landing reaches the main checkout's file;
pointed at a task worktree, the probe reads that worktree's older committed
copy and reports a false `STALE HISTORY ROW`.

**Why it reads the history row, not just the unit state.** The wrapper
always exits 0, so systemd reports `Result=success` for every night that
ran, whatever the census did — and `census=1` is ambiguous: it is the
routine incomplete-coverage exit above, where the row *is* appended, and
also the exit of a census that aborted before appending anything
(`CensusScanIncomplete`, an unreadable history file, a backend fault). Only
the newest row's age tells those apart, so a stale row behind a healthy unit
means the census is aborting; look for `ABORT` in the journal. The probe
now sees landing health too: the row reaches `project_root`'s file only
through the landing (the census writes the generation worktree's copy), so
a landing that fails or is skipped night after night also surfaces as
`STALE HISTORY ROW` once the window passes. `commit-step=` on the summary
line names which. This paragraph is the single home of the argument; the
probe's docstring points here.

**The rehearsal is never `--apply`.** Committing bulk `canonical: true`
stamps stays an operator decision, run by hand after reading the rehearsal:

```bash
uv run --no-sync --project fused-memory python \
    fused-memory/scripts/retro_stamp_topics.py --apply
```

Under the shipped `memory_metadata.enforce: false`, the write-time
per-(project, topic) uniqueness check censuses a violation and lets the
write through, so an unattended bulk stamp could manufacture exactly the
violations this census counts.

**First run: arm the timer.** On this host the timer is armed by
deterministic deploy task **5863**, not from an agent session: an agent
cannot write `~/.config/systemd/user/`, which is outside the sandbox
write-set (`orchestrator/src/orchestrator/agents/write_set.py`). An operator
can still run the installer by hand; it is idempotent and exits non-zero if
the timer is missing from `list-timers --all` afterwards:

```bash
scripts/install-memory-metadata-coverage-census-timer.sh
```

The installer kicks no immediate run — that would put an unreviewed,
off-cadence row into the trend the nightly job owns — so the first reading
lands at the next 05:00, and until then the reporting probe above says
`NEVER RAN`.

**Reading the uniqueness-violation count.** A non-zero
`topics_with_multiple_canonical` is **partly backlog, not purely a live
defect**: task 3198 ships warn-mode-first. The report therefore prints the
live `memory_metadata.enforce` state beside the count, plus the standing
preconditions for flipping it, so "the guard is off" is never misread as
"the guard broke". The report is also the standing instrument for gate
**3626**'s re-measurement — it emits both slug-conformance partitions that
gate's recipe asks for. The obligation, the target and the honest baseline
are owned in `docs/prds/memory-metadata-vocabulary.md` §9.

### Cross-project return brief (05:30)

**What it does.** Writes `data/return-brief.md`, the page Leo pulls on return:
what needs him across every project, then what the fleet did while he was
away. It has six sections: decisions needed, rulings made under standing
policy, landed, stuck and why, spend and cap hits, and autonomous closes. It
supersedes `data/afk-digest.md`, which was last written 2026-08-19.

| File | Role |
|---|---|
| `scripts/return-brief.sh` | Wrapper: prepare, then render |
| `scripts/return-brief.service` | `Type=oneshot` around the wrapper |
| `scripts/return-brief.timer` | `OnCalendar=*-*-* 05:30:00` |
| `scripts/install-return-brief-timer.sh` | Installer |
| `scripts/sitting/nightly_prepare.py` | Step 1: the prepare-sitting mode, headless on Fable |
| `scripts/sitting/return_brief.py` | Step 2: the deterministic render |

**Two steps, in order.**

1. **Prepare.** A headless `claude --print` run on Fable follows the
   prepare-sitting mode's nightly form and records its judgement (options,
   ramifications, a recommendation or an explicit no-lean). It writes JSON
   batch files to a per-run inbox, `data/sitting/inbox/<run>/`, and runs
   `prepare_sitting.py record --from <file>`. Three layers confine it, all
   in `nightly_prepare.py`. The write boundary is Landlock: the CLI runs
   under it with the tree read-only except `data/sitting/`, `~/.cache/uv`,
   `/tmp` and `.task/` (Landlock always grants its cwd's `.task/`, and the
   run's cwd is the repo root because its prepare command is
   repo-relative). Without Landlock the run is refused (`prepare=2`), never
   launched unconfined; bwrap is not a fallback, since its mount order
   leaves the host `/tmp` read-only. The CLI rules are the first gate, not the boundary: it runs
   under `--permission-mode dontAsk` with an allowlist and an explicit
   denylist of every apply verb, reading no settings file
   (`--setting-sources ''`); the CLI matches those rules against raw
   command text, so a shell-quoted spelling can pass a deny. Its
   environment sets `SITTING_NIGHTLY_CONFINED` to the run's inbox, under
   which `prepare_sitting.py` confines in code what
   `record` reads (a `.json` file directly in that inbox, never stdin or
   another path, so never an earlier night's batch) and where it writes
   (the default store in `data/sitting/`), and refuses everything but `brief`
   and `record`, including `--apply-closes` and `--ledger`. Its only MCP
   servers are the `escalation` and `fused-memory` blocks of the checkout's
   `.mcp.json`, passed with `--strict-mcp-config`, so its reads never depend
   on the project config being approved for a headless run, and playwright
   never starts. Its account comes from the shared pool, through the same
   runner as every other session (`shared.cli_invoke.invoke_with_cap_retry`),
   in roster order. A seat at its usage limit, or one whose credentials are
   rejected (401/403), hands the run to the next seat, and a capped session
   that had made progress resumes there. It never parks: after one pass
   over the pool it gives up. Its `CLAUDE_CONFIG_DIR` is a per-run directory
   under `data/sitting/config/` holding the session transcript; the current
   seat's token reaches the CLI only as `CLAUDE_CODE_OAUTH_TOKEN` and is never
   written to disk. With no pool account resolved
   the night is skipped (`prepare=1`, `no pool account resolved; skipping`):
   the run never uses the host's own login. It stops itself after 2700s,
   failovers and the cooldowns between them included.
2. **Render.** This step is deterministic and runs whatever prepare
   returned. Every figure on the page comes from its own fresh measurement
   and carries a stamp, and a store it cannot read is a stated shortfall in
   its section. The model states no figure the page prints.

**The artifacts are NOT committed.** `.gitignore` anchors `/data/`, so there
is no commit seam, unlike the 05:00 census:

| Path | What it carries |
|---|---|
| `data/return-brief.md` | The page |
| `data/sitting/ledger-nightly.json` | The night's item numbering, carried over from the night before so an item keeps its number; a watcher seeds its sitting from it |
| `data/sitting/preparation.json` | The prepared judgement, per open item |
| `data/sitting/inbox/<run>/` | The night's batch files, kept for forensics |
| `data/sitting/config/claude-config-nightly-prepare-<run>/` | The night's CLI config dir and session transcript, kept for forensics |

**The regen commands**, which are the two invocations the wrapper makes, run
from the repo root:

```bash
uv run --no-sync --project shared python scripts/sitting/nightly_prepare.py
uv run --no-sync --project shared python scripts/sitting/return_brief.py --output data/return-brief.md
```

The first spends a Fable budget. For a **no-cost re-render**, skip it:
`RETURN_BRIEF_SKIP_PREPARE=1 scripts/return-brief.sh`.

**Reading a night.** Every wrapper line is prefixed `return-brief:`, and the
run ends with one summary line:

```
return-brief: done (prepare=0 brief=0)
```

```bash
journalctl --user -u return-brief.service -n 100
systemctl --user list-timers return-brief.timer
```

- `prepare=1` means the Fable run was skipped (no pool account resolved),
  failed, timed out, found no seat that could take it, or recorded nothing.
  A failed run's log line carries the tail of the CLI's `result` text and
  of its stderr. A run no seat could take logs `no pool account could take
  the run: capped [<seats>], auth-failed [<seats>]; earliest reset <ts>`.
  A run that recorded nothing logs the counts of what the inbox offered and
  could not decode. That is routine, not an incident:
  the page is still written, and items the run did not reach show as
  `awaiting preparation`. The page's header says how fresh the preparation
  is. Two exceptions. A line listing every seat as auth-failed means those
  tokens need operator action, and no reset clears them. A line whose
  earliest reset is `unknown` while seats are listed as capped may be a
  local fault rather than a quota: the shared runner reads a failure that
  cost nothing, took at most one turn and exited within 5s as a cap, so a
  broken sandbox wrapper or a CLI rejecting a flag caps every seat in turn.
  Read the runner's `suspicious zero-cost instant exit` lines above it,
  which quote the CLI's output. A run that finished
  well logs `nightly_prepare: done (... account=<seat>, ... recorded=<n> of
  <m>, undecodable=<u>)`; a high `undecodable` means the agent's entries
  failed validation even though some were recorded.
- `prepare=2` is a configuration error, such as no `claude` on the unit's
  PATH, or no Landlock (`refusing to run unconfined`).
- `brief=` other than 0 means the page was not written. That is the one
  worth acting on.

The wrapper always exits 0, for the reason the whole §12 family shares: a
failing recurring `oneshot` stays in `failed` state and silently ends the job.

**API key.** The unit carries `UnsetEnvironment=ANTHROPIC_API_KEY` under the
policy stated in "Legibility trickle accounts (03:00)" above.
`nightly_prepare.py` runs the CLI through the shared runner, which builds
the child's env as `shared.secret_env.agent_subprocess_env` of its own (no
API keys or other secrets, no endpoint selection, no Python-env selection),
with the current seat's `CLAUDE_CODE_OAUTH_TOKEN` on top.

**First run: arm the timer.** The installer kicks no immediate run, because
an off-cadence run would spend a Fable budget nobody scheduled.

```bash
scripts/install-return-brief-timer.sh
```

**Which projects sections 2–5 list.** Every measured project that is active.
A project is active when its orchestrator unit is running, or when anything
landed or was escalated in the window. The render finds a root's unit from
the unit files in `--units-dir` (default `~/.config/systemd/user`, read
through `scripts/orchestrator_projects.py`) and reads its state with
`systemctl --user show`. A signal the render cannot read keeps the project
listed, so an unreadable store never hides one. A paused project keeps its
rows, each flagged `scheduler paused: <reason>` from its runs.db
`scheduler_state`. One line closing the page, `Inactive projects (not in
sections 2–5): ...`, names every other project with its root and reason.
Section 3, "Landed", counts landings on main per
`shared/src/shared/quality_series/landings.py::landings` (merge commits and
fast-forwards, each train member counted), not orchestrator runs that
finished done. Beside that count it states the unit's state and the window's
new escalations. So the render runs one `git rev-list` per measured root and
one `systemctl --user show` per orchestrator unit naming one. It makes no
network call.

**The preparer trial line.** The header carries one trial line per measured
project, of the form `<project>: 14-day agreement a/b (r%) over n=N prepared
(...); lifetime agreement ...; resolution_turns ... in the window`.
Agreement counts Leo choosing the prepared recommendation, read from the
`x_prepared` and `x_agreed` markers (`skills/escalation-watcher/SKILL.md`,
"Sitting markers"). The 14-day figure covers records resolved in the
trailing 14 days, whatever `--window-days` is
(`scripts/sitting/fleet_state.py::TRIAL_WINDOW_DAYS`). Lifetime covers every
resolved record the project's queues still hold, in the root tier and the
archive. It therefore reaches back only as far as
`escalation/src/escalation/archive.py::prune_archive` keeps archive subdirs.
`resolution_turns` stays on the page window. The trial's exit criterion reads
its agreement from this line (`skills/escalation-watcher/SKILL.md`, "Trial
and kill criteria").

**Adding a project.** The brief measures every project root that holds a
queue the night scanned: each configured root's own queues, plus every queue
the decision registry has recorded. So a project appears once the registry
has seen it. The configured list is what
`_task_db_scan.discover_project_roots` returns. Set
`DASHBOARD_KNOWN_PROJECT_ROOTS` (comma-separated) in the unit's environment
only for a project the registry has never seen and whose root holds no
queue. The header names those roots on its `configured roots holding no
scanned queue` line. The variable replaces the default root rather than
adding to it, so list dark-factory too.

**The apply half is agent work, not timer work.** Leo's answers are applied
by a watcher session, following `skills/escalation-watcher/SKILL.md`,
"Sitting preparer (`prepare-sitting` mode)".

### Weekly duplicate-cluster report (Sun 06:30)

**What it does.** Measures, once a week, how fast duplicate Mem0 clusters
regrow. It files nothing. For each project in
`fused-memory/config/duplicate-audit.yaml`, the report script runs the
detector (`fused-memory/scripts/audit_duplicate_memories.py`) once per
category as a read-only subprocess, with `--no-metrics` and never `--apply`.
It saves each stdout plan, builds one report from them, and diffs that report
against the project's previous one. Because of `--no-metrics`, the e6 metric
series keeps the memory-eval runner's `e6-corpus-health` producer as its only
writer. Runs are long. In the 2026-08-11 T0 runs one project took about 75 to
90 minutes, so `detector_timeout_secs` bounds one category run, not the job.

| File | Role |
|---|---|
| `scripts/fused-memory-duplicate-audit.sh` | Wrapper: service env, then `uv run --no-sync` of the report script |
| `scripts/fused-memory-duplicate-audit.service` | `Type=oneshot` around the wrapper |
| `scripts/fused-memory-duplicate-audit.timer` | `OnCalendar=Sun *-*-* 06:30:00` |
| `scripts/install-duplicate-audit-timer.sh` | Installer |
| `fused-memory/scripts/duplicate_cluster_report.py` | The report: detector runs, cluster inventory, regrowth diff |
| `fused-memory/config/duplicate-audit.yaml` | Projects, categories, `scan_limit`, timeouts, cadence and the recall caveat. `cadence.on_calendar` must equal the timer's `OnCalendar`, and a test pins that |

**Artifacts** live under
`fused-memory/data/duplicate-cluster-reports/<project>/`. That directory is
gitignored, like the rest of `fused-memory/data/`, so it exists only in the
checkout that ran the job:

- `plan-<STAMP>-<category>.json`: the detector's stdout plan for one
  category, verbatim;
- `plan-<STAMP>-<category>.stderr.log`: that category's detector stderr,
  written as the detector runs and kept for a failed category too. `tail -f`
  it to follow a run in progress: the journal gets a category's stderr only
  once that category finishes;
- `report-<STAMP>.json`: the cluster inventory, child rankings, scan
  coverage, the regrowth diff and `failed_categories`;
- `summary-<STAMP>.txt`: the readable digest, which is also printed to the
  journal.

**What the report is for.** It measures regrowth. Re-emissions are
near-verbatim, and the detector catches those. The report is
`authoritative: false`. **Gate filing from it is descoped** by Leo's
2026-11-17 ruling (esc-10244-1), and nothing is waiting to wire it.
Duplicate detection stays with reconciliation Stage 1
(`plans/memory-auto-consolidation-prd.md` D1). The measured numbers and the
ruling (`gate_filing_ruling`) are `recall_caveat` in `duplicate-audit.yaml`,
and every report carries a copy. Read them there.

**Reading the diff.** Each cluster carries a `cluster_key` and a `lineage`
status: `baseline`, `new`, `unchanged`, `grew`, `shrank` or `split`. A key is
inherited by member overlap within one category. Members a cluster gained
are split by `created_at` against the previous run stamp. `re_emitted`
members were written since that run, and that is the regrowth. `preexisting`
members are older: newly detected, or moved in from another cluster. That is
not regrowth. `unknown` members have no `created_at`. A naive `created_at` is
read as UTC. `rate_per_day` is re-emitted members per elapsed day.
`regrowth.previous_overdue` is true when the previous report is more than
twice `cadence.resweep_interval_days` old.

`regrowth.by_category` gives each category its own totals. The headline
totals leave out `regrowth.excluded_categories`, the categories the previous
report did not sweep. Every cluster there would otherwise count as `new`, for
example in the week after that category's detector run failed.

Each entry in the report's `categories` carries `incomparable_reasons`. An
empty list means this run and the previous one compare like with like for
that category. A reason discloses a difference; the diff is still computed.

| Reason | Meaning |
|---|---|
| `previous_missing_category` | The previous report did not sweep this category. Every category of a project's first report has it |
| `coverage_unknown` | One of the two runs recorded no scan coverage. This holds for every category of the first diff against the T0 seed, whose plans predate scan coverage |
| `scan_truncated` | A run hit `scan_limit`, so its counts are floors |
| `scan_limit_changed` | The two runs scanned at different limits |
| `lexical_threshold_changed` / `ann_cutoff_changed` | The detector clustered at a different cutoff |

`observations_and_summaries` held more than 5000 records in both projects at
the 2026-08-11 T0 run, so at `scan_limit: 5000` its cluster counts are floors
and it reports `scan_truncated`. Compare its deltas only between runs at the same limit.

Each `child_rankings` row names its `category`. Its `previous_count` and
`delta` are null unless the previous report counted children in that
category, that is, unless its `categories` entry has `child_counts_known:
true`. A category that failed or was absent last run is excluded, and so is
one swept from a T0 legacy plan. A null means unknown, not zero. A row's
category ties it to that category's `incomparable_reasons`.

**Exit status.**

- 0: every report was written, and every detector run succeeded.
- 1: a partial report or a failed write. A detector run could not start,
  exited non-zero, timed out, printed non-JSON, or its stderr log or plan
  could not be written. The report is still written, and it lists that
  category under `failed_categories` with a stderr tail. Its `error_type` is
  one of `stderr_log_failed`, `spawn_failed`, `timed_out`, `detector_exit`,
  `bad_plan_output` or `plan_write_failed`, and `exception_type` names the OS
  error behind a log, spawn or plan-write failure. Exit 1 also covers a
  report that could not be written. It also covers a previous report that
  cannot be read as a report: that is checked before the project's sweep, so
  that project is skipped with an `ABORT:` line naming the file, and the
  other projects still run.
- 2: bad input or config, such as an invalid `duplicate-audit.yaml`, a
  malformed `--run-stamp`, an unconfigured `--project-id`, or a `--plan`
  file that is missing or not JSON.

Nothing is filed on any status, so the unit state and the journal are the
only signal.

```bash
journalctl --user -u fused-memory-duplicate-audit.service -n 100
systemctl --user list-timers fused-memory-duplicate-audit.timer
```

**One-time T0 seeding.** Seed each project's history with the 2026-08-11
baseline before the first scheduled run, so that first weekly report diffs
against it. `--plan` mode builds a report from saved plans with no store
access. The baseline plans exist only in the main checkout (gitignored):

```bash
B=/home/leo/src/dark-factory/fused-memory/data/memory-evals/duplicate-cluster-baseline-20260811
for p in dark_factory reify; do
  /home/leo/src/dark-factory/scripts/fused-memory-duplicate-audit.sh \
    --project-id "$p" --run-stamp 20260811T120000Z \
    --plan "$B/audit_${p}_procedural_knowledge_20260811.stdout.json" \
    --plan "$B/audit_${p}_preferences_and_norms_20260811.stdout.json" \
    --plan "$B/audit_${p}_observations_and_summaries_20260811.stdout.json"
done
```

Each project then has one `report-20260811T120000Z.json`. The dark_factory
one lists 145 clusters, the count measured on 2026-08-11.

**Install.** The installer starts nothing, so the first run happens on
schedule, after the seed:

```bash
scripts/install-duplicate-audit-timer.sh
```

The ladder row above is a host claim. An agent cannot run the installer (see
"The nightly ladder"), so the job is installed only once
`systemctl --user list-timers --all` lists
`fused-memory-duplicate-audit.timer`.

### Declared-files remap (every 10 minutes, outside the ladder)

This job has no ladder slot. It runs every ten minutes (`OnCalendar=*:0/10`,
`Persistent=true`, `RandomizedDelaySec=60`), so that a task whose declared
file just lost code to another file has its `metadata.files` follow before it
is dispatched (task 12717). The script is
`scripts/remap_declared_files_after_move.py`, which decides with
`scripts/declared_files_remap.py` on what `scripts/moved_symbols.py` reports a
landing moved. Its four files are
`scripts/declared-files-remap.{sh,service,timer}` and
`scripts/install-declared-files-remap-timer.sh`, which kicks no immediate run.
Which citations decide replace, add or unchanged is the authoring contract in
`docs/task-authoring.md` §9, "Declared files follow moved code".

- **What it writes.** It reads main's first-parent landings, oldest first, so
  every route to main is covered: merges, trains and direct commits. For each
  landing that moved top-level definitions out of a `.py` file, or deleted or
  renamed one, it reads the open tasks (every status but `done` and
  `cancelled`) declaring that file. A task whose files would change gets
  `update_task(metadata={'files': [...]}, metadata_mode='merge')` under agent
  id `declared-files-remap`, through the reconciling write path. No text field
  is supplied, so no `amendment_advisory` fires. A running task (`in-progress`,
  or a live claimant) and a lock holder named in
  `data/orchestrator/scheduler_state.json` are skipped, not written.
- **The ledger.** Every outcome is appended to
  `data/orchestrator/declared_files_remap.jsonl` in the main checkout: one
  `remapped` record per changed task (old and new files, and the moves that
  justified them), one `skipped` record per skipped task with its `reason`
  (`running`, `holds_locks`, `write_refused`, `write_failed` or
  `lock_state_unknown`, a refused or failed write also carrying the reply's
  `error` and `error_type`), and one `landing_processed` record per landing
  with its moves. A task whose files would not change gets no record.
- **The cursor.** A follow run starts after the newest follow-mode
  `landing_processed` or `cursor_initialized` record in the ledger. With no
  ledger it starts after the first-parent commit that added the script to
  main, so its first run covers every landing since. A `--range` run never
  moves the cursor.
- **Exit status.** The script exits 0 when every landing was processed. It
  exits 2 when an MCP tool call or a git call failed, or when a task needing a
  write was skipped as `lock_state_unknown` (`scheduler_state.json`
  unreadable) or `write_failed` (`update_task` answered an error that is not a
  deliberate refusal). That landing then stays unprocessed and the next tick
  retries it, so a write that keeps failing narrates `remap=2` every tick
  until its cause is fixed. The wrapper always exits 0, for the reason every
  §12 job shares, and narrates `declared-files-remap: done (remap=<rc>)` in
  the journal.
- **Skips that are not retried.** A task skipped as `running`, `holds_locks`
  or `write_refused` (a deliberate refusal: `LockCharterViolation`, for a task
  whose files already hold a directory entry) is not revisited: its landing
  counts as processed and the cursor moves on. If such a task is later
  requeued still declaring the old file, re-run its landing by hand with
  `--range <landing>~1..<landing>`, taking `<landing>` from its `skipped`
  record.
- **Lock keys can lag.** Once a running orchestrator has scored a task, it
  serves that task's lock keys from memory
  (`orchestrator/src/orchestrator/scheduler.py::Scheduler._get_modules`). A
  remapped task that was already scored keeps its old lock keys until the
  orchestrator restarts. A task not yet scored sees the new files at once. The
  metadata is correct either way.

To look now, writing nothing, run this from the main checkout. It prints each
record a run would write:

```bash
uv run --no-sync --project shared python scripts/remap_declared_files_after_move.py --follow --dry-run
```

`--range BASE..HEAD` in place of `--follow` covers an explicit range, such as
landings from before the timer was armed. For a real run now,
`systemctl --user start declared-files-remap.service`, and read it with
`journalctl --user -u declared-files-remap.service`.

**Installing** needs no human: `scripts/user_timers.py arm` runs the installer
of every unarmed timer in `scripts/expected_user_timers.py`, this one
included, and a deterministic deploy task filed by task 12717 runs it after
this lands. This section does not claim the timer is armed.

### Plan-decision cross-pairing scan (on demand, no timer)

To look for plans whose `design_decisions` entries pair a decision with the
wrong rationale, re-run the read-only scanner rather than quote the dated
figures: `python scripts/scan_plan_decision_pairing.py`. It sees only the
mis-pairings someone noticed and documented in a later correction entry, so
every count it reports, zero included, is a strict lower bound and never
evidence that plans are clean. Unattended, use
`python scripts/scan_plan_decision_pairing.py --fail-on-hit --require-scanned 1`;
plain `--fail-on-hit` exits 0 when the sweep read nothing (exit 3 is the
coverage floor). That gate is red from day one and stays red: on 2026-11-15,
against the default root, it exited 1 on 27 historical mis-pairings in 24
plans, and those cannot be repaired. For a gate that starts green, pass
`--require-scanned 1` without `--fail-on-hit`, or compare the `--json` hit
count against a recorded baseline. The findings, why repair is impossible, and
why no write-time containment exists are in
[docs/plan-decision-cross-pairing.md](docs/plan-decision-cross-pairing.md); see
the CHANGELOG entry for task 3967.

---

## 12a. INV-12 `exceptions-owned-or-ratified`: the exception register and owner sweep

Every allow-list entry and inline suppression that silences a detector carries
a disposition: a live owner (`Debt`) or an operator ruling (`Policy`). The rule
itself is in [docs/legibility/design-invariants.md](docs/legibility/design-invariants.md).
The accepted spellings are `shared.governed_exceptions.INLINE_MARKER_FORMS` and
`DECLARATION_FORMS`. The `x_inv12_*` task keys are described in the Tier-C
paragraph of [docs/task-authoring.md](docs/task-authoring.md). This section
covers only what an operator runs and reads.

### Reading exception_register.py --report

```bash
cd /home/leo/src/dark-factory
uv run --project shared python scripts/exception_register.py --report
# from a task worktree, read the host's stamp, not the worktree's absent one:
uv run --project shared python scripts/exception_register.py --report \
    --sweep-state /home/leo/src/dark-factory/data/exception-owner-sweep/state.json
```

Without `--sweep-state`, a worktree run reads its own absent
`data/exception-owner-sweep/state.json` and prints `last sweep: never run`.

| Block, in report order | Meaning |
|---|---|
| `grandfathered (unowned): N` | Inline suppressions the baseline holds with no disposition. The baseline only shrinks, so this number may only fall, except when a new bare marker re-uses a `baseline slack` key; `--tighten` closes that. |
| `ratification table: …, N rows` | Rows of `docs/legibility/exception-ratifications.yaml`, the only ids a `Policy` may cite. |
| `governed lists: N declarations` | One block per declaration: `list_id` and `path:line`, its `rule`, its `default` disposition with how many keys it `covers`, and each per-key override. |
| `unregistered candidates (report-only)` | Allow-list-shaped symbols that no declaration governs. This is a review docket, not a failure. |
| `inline suppressions: …` | Sites and files, `kinds`, `ownership` (class, debt, policy, unowned), the inline gate's violations, then counts by kind and code and by file. |
| `baseline excess` | Keys the tree holds beyond the baseline. Non-zero is the merge gate's red. |
| `baseline slack` | Keys the baseline holds that the tree no longer uses. `--tighten` removes them. |
| `violations: N` | A `Policy` naming no table row, or a malformed disposition. Each is also printed on stderr. |
| `last sweep: …` | The owner sweep stamp's age with `(ok)` or `(FAILED)`, and `STALE` past 48 h; or `unreadable stamp`; or `never run`. A `FAILED` stamp under 48 h old still exits 0, so read `journalctl` and the sweep's `infra_issue` escalation. |

Exit codes: 0 clean; 1 violations; 2 an instrument failure, or a sweep stamp
that is stale past 48 h or unreadable. A sweep that has never run is not a
failure. `--json` publishes the same register as a document, and is what the
sweep reads.

The report does not check owner liveness. To list dead owners now, run
`uv run --project shared python scripts/exception_owner_sweep.py --dry-run`. It
reads the main checkout's task store from any checkout, but measures the
citations in the checkout it runs from: pass `--root /home/leo/src/dark-factory`
to measure main's. It prints one verdict and planned action per (scope, owner),
and writes, files and escalates nothing.

### The seed cutover, and what a red branch sees

The merge gate is `scripts/tests/test_inline_suppression_ratchet.py`. It
enforces only if `scripts/inline_suppression_baseline.json` exists. Task 5607
seeded that baseline once, on main, with the merge queue halted, and committed
it alone (2026-10-10). `inline_suppressions.py --seed` now refuses, because a
baseline exists. `--tighten` only ever shrinks it.

A branch that adds an undisposed marker goes red at verify. The failure names
`file:line`, the kind and code, the reason and the accepted forms. A marker
that no tool reads gets `delete this marker` instead, and no disposition
answers for it. The fix is a disposition in the same comment, or fixing the
code so the suppression can go. For early feedback, run
`uv run --project shared python scripts/inline_suppressions.py --check PATH...`.
It scans only those paths, and labels its green `partial`. A governed-list
entry with no disposition fails test collection with `UndisposedException`.
Rows of the ratification table are the operator's edit.

### The owner sweep timer (06:00) and its age

The units are `scripts/exception-owner-sweep.{sh,service,timer}`, installed by
`scripts/install-exception-owner-sweep-timer.sh`. The service runs from the
main checkout. It sweeps that checkout's tree against its task store, and
writes the stamp `data/exception-owner-sweep/state.json` there.

Check its age with any of:

```bash
uv run --project shared python scripts/exception_register.py --report   # the `last sweep:` line
systemctl --user list-timers exception-owner-sweep.timer
journalctl --user -u exception-owner-sweep.service
cat /home/leo/src/dark-factory/data/exception-owner-sweep/state.json
```

The stamp holds `last_run`, `ok`, `failure` and the last run's counts. The
wrapper always exits 0, for the reason every §12 job shares. A failed sweep
sends one `infra_issue` escalation, rewrites the stamp with `ok` false, and
leaves `last_run` unadvanced, so the stamp's age keeps growing.

### The residual: a dead timer pages no one

PRD D11 accepts this. If the timer stops firing, only someone who runs
`--report` sees it: the `last sweep:` age grows, and past 48 h the report exits
2. No watchdog and no predicate task watches the stamp.

### What the sweep files

Each finding has a key. A run skips a finding whose key a live task or a
pending escalation carries, or that a live task converted from one of the
key's escalations answers. That is an exact `metadata.escalation_id` match
against every escalation ever filed in the key's `task_id` slot, read
archive-inclusive, so the info-L0 router dismissing a note no longer makes the
next night file it again. The ladder is `scripts/exception_owner_sweep.py::decide`.

- **Dead owner, inline scope:** a task carrying `x_inv12_finding`. Its remedy
  is `scripts/exception_owner_sweep.py::_DEAD_OWNER_REMEDY`: re-own each site
  or fix the suppression, and never cite your own task.
- **Dead owner, named list:** a `design_concern` info escalation whose
  `task_id` is `inv12-finding:dead_owner:<list_id>:<owner>`. The decision is
  the operator's: re-own the declaration, or rule a `Policy` row.
- **Non-zero baseline slack:** a tighten task (run `--tighten`, then commit the
  baseline). It recurs by design.
- **More than `scripts/exception_owner_sweep.py::MAX_OUTPUTS_PER_RUN` outputs
  in one run:** one roll-up escalation. The rest wait for the next run.
- **A dead-owner task no longer open (closed or deferred) whose owner is still
  dead:** an escalation, never a re-file, whose summary names that task and its
  status. A task converted from one of the finding's escalations counts the
  same.
- **A live cited owner:** an `x_inv12_owns` note merged into its metadata.

The dead-owner and roll-up bodies name
`uv run --project shared python scripts/exception_owner_sweep.py --dry-run`,
which lists each cited owner's verdict and planned step now. `--report` lists
no findings.

**Residual.** A conversion the curator combined onto a task whose
`metadata.escalation_id` names none of the key's escalations is invisible to
the sweep. That finding is escalated again each night until a task carrying
one of its escalation ids appears, or the entry is re-owned. A home task that
closes or is deferred while the owner is still dead is escalated once per such
change. That escalation's summary names the home and its status, so the router
converts it into a new task instead of folding it onto the old one under the
store's candidate-key index, and the new task then answers the finding. The
curator's semantic drop is a second fold, and it excludes only cancelled tasks:
a re-raise the curator drops onto the home it names recurs nightly until the
entry is re-owned.

---

## 12b. Write-triage rollout controller (PRD write-triage-shadow η)

The supervised trial of `plans/write-triage-shadow-prd.md` §§4–6: one
service-wide epoch that moves BASELINE → SHADOW → CANARY → FULL only on ζ's
gates (`maintenance/triage_gates.py`), and stops, latched, on any safety or
operational finding. η (task 14601) ships the controller, the operator
command and the watchdog pass. θ connects override authority to the write
path, and κ arms the first baseline.

### What ships inert, and what κ arms

`triage_rollout.enabled` is false and `triage_rollout.release_id` is null, so
`server/main.py::start_triage_controller` builds nothing: there is no worker,
no observer and no store open in the server, and reads show no related note.
Every `triage_rollout` leaf is restart-only except the two emergency switches,
`suspend_overrides` and `suspend_related_notes` (below). κ ships the commissioned
policy version in watched fused-memory source, together with
`triage_rollout.enabled: true`, a `release_id` and an
`operator_project_root` (the queue that receives the alerts). Either half
alone stays inert. After the next fused-memory deploy the controller opens
three owner-only stores in the data dir:

| File | Owner | Holds |
|---|---|---|
| `write_triage.db` | `services/triage_store.py` | epochs, transitions, frozen reports, trials, watermarks, consumed releases; one check per settled separation, latency samples (45 days), each baseline day's overdue-repair maximum |
| `write_triage_audit.db` | `maintenance/triage_audit_ledger.py` | audit runs, receipts, reader routes, call budget; when each blind reader was last proven live in each baseline |
| `write_triage_control.db` | `services/triage_control_store.py` | the independent stop flag, sticky faults, heartbeats, the alert outbox, each epoch's freeze, the evaluation carry, release first sightings, remediation ids |

A `write_triage.db` at schema version 3 or 4, or a `write_triage_audit.db` at
version 1, is upgraded in place, records kept, the first time anything opens
it. Any other version but the current one is refused as `schema_mismatch`.

All three are in the server's periodic WAL checkpoint loop
(`server/background_loops.py::collect_checkpoint_targets`, targets
`write_triage`, `write_triage_audit` and `write_triage_control`).

The watchdog's `watch` opens the same three files through the operator
command, so on a host whose watchdog runs they exist even while the config
is inert. They stay empty until an epoch is armed.

Before κ arms a release, run the integration gate from the checkout:

```bash
uv run --no-sync --project fused-memory python scripts/check-triage-rollout.py
```

It runs one epoch from baseline to full at the shipped thresholds, each safe
stop, and the PRD's six boundary rows in both polarities, then requires a
passing test for every row. Exit 0 means every row passed. Exit 1 means a row
has no passing test, or a test did not pass: its last line, a JSON verdict,
names which, and κ must not arm. Exit 2 means it could not check (a suite left
no readable report, or outlived `--timeout-secs`), so run it again. It works
over temporary stores only and arms nothing. Two of its tests run on the values
production measures: a baseline that promotes itself, and a canary's two arms
and its one treated change. The others inject the health values, so that a gate
test depends on neither the machine's timer nor a sample size. The
ledger/report rows and the add-latency stop go further: they run on synthetic
cohorts with every component marked live. Every other evaluation, a baseline's
included, takes reader liveness from the real audit path.

### A controller that fails to open

With `triage_rollout.enabled` set, any failure while the controller opens,
for example a damaged or mismatched `write_triage.db`, control store or audit
ledger, or an unreadable prompt file, degrades the server to baseline. The
server does not exit (`server/triage_controller.py::open_or_baseline`). It
logs the failure's class and reason at ERROR, files one level-1
`write_triage_rollout_stop` escalation under the
`write-triage-rollout-startup-fault` anchor and keeps serving, with no worker,
no observer and no override. Each restart over the same damage folds into
that one open record. Whatever opened before the failure is closed again.

Recovery does not touch any epoch. `triage_rollout.py status` exits 3 and
names the store it cannot read, with the reason (for example
`schema_mismatch`). Repair that file (its permissions and the disk, as for
`store_lost` below) or move it aside, then restart. Moving a file aside
discards what it holds. A moved control store leaves a live epoch with no
freeze, which the next start stops as `untrusted_epoch`. A moved evidence
store leaves no epoch until one is armed.

### Normal controls

Run them on the fused-memory host, with or without the server:

```bash
cd /home/leo/src/dark-factory
export CONFIG_PATH=fused-memory/config/config.yaml
uv run --no-sync --project fused-memory python fused-memory/scripts/triage_rollout.py status
```

Each command prints JSON. It exits 0 when it succeeded, 1 when it refused and
wrote nothing, and 3 when a store could not be read.

| Command | Does |
|---|---|
| `status` | `maintenance/triage_rollout_status.py::read_status`: the same durable reading the server and the watchdog use, whether or not the worker is up. |
| `report <report_id>` | A frozen report's metrics, plus how many remediation ids it holds. |
| `stop --epoch E [--reason operator]` | Latches the independent stop flag, stops the epoch by β's CAS (`operator_stop`, with a frozen `operator_stop-…` report), and enqueues one alert. A stale `E`, or a second stop, exits 1. Only `operator` is accepted as a reason: gates and faults stop through the controller. |
| `rearm --expected-epoch E --release R --policy-digest D` | Arms a fresh BASELINE only when `E` is the latest epoch and STOPPED, `R` has never been consumed and `D` is the deployed `CANDIDATE_POLICY_DIGEST`. It writes the new epoch's freeze, then clears the stop it supersedes. It never reopens `E` or touches its decisions. `E`'s faults and transitions stay as history, and the new epoch starts clean. The frozen project scope is `link_heal.projects` while `write_triage.enabled` (`server/triage_freeze.py::epoch_scope`). An empty scope is refused. |
| `remediation <report_id> [--limit N]` | The restricted op ids a stop kept behind its report (`N` ≤ 256). They never appear in an alert. |
| `watch [--renderer UNIT=VERSION\|absent\|unrefreshed\|malformed …]` | The watchdog's pass (below). It judges each unit's raw renderer witness against `triage_audit.renderer_version` and prints that version as `required_renderer_version`. A judged verdict (`current`, `outdated`) is refused at the boundary. An operator may run it. |

A rearm needs a fresh release id, and a live epoch whose release differs from
the configured `release_id` shows `release_mismatch`. So after a rearm, set
`triage_rollout.release_id` to the new release with the next restart.

Editing `link_heal.projects` later does not change a live epoch's scope. A
project added stays excluded until the next rearm. A project removed stays in
scope: once the epoch holds a trial from it, 48 h without a sweep of it stops
the epoch on `sweep_overdue`.

### Emergency controls

- **`triage_rollout.suspend_overrides: true`** through
  `mcp__fused-memory__reload_config` (green tier). It forces baseline on every
  write and holds every PROMOTE (`hold: suspended`), without a restart. It
  only withholds authority, so a reload can never skip a phase. Set it back
  to false to restore.
- **`triage_rollout.suspend_related_notes: true`**, by the same reload, hides
  the related notes that reads show beside an earlier record. It is for a
  privacy fault. Stopping the epoch does not hide them: notes already filed
  stay readable after a stop, and after a controller that failed to open. Set it
  back to false to restore. What it does to a live epoch while it is on:
  - In CANARY and FULL it ends the epoch at the first treated note that needs a
    preview. The live writer files that note under its parent instead, so the
    change was judged but not delivered, and the next evaluation stops on
    `undelivered_change`. With `suspend_overrides` on as well, no treated note
    is judged live, so this does not happen, but each one lowers `coverage`.
  - It does not hold a PROMOTE. Only `suspend_overrides` does.
  - No read is timed. The read-latency gate fails closed only where its window
    has under 20 samples: in FULL once the last 24 h drain, or in a phase that
    had not yet collected 20. In SHADOW and CANARY the window is the phase to
    date, so samples taken before the switch keep passing.
- **`triage_rollout.py stop`** works with the server down. The stop flag
  lives in `write_triage_control.db`, apart from the epoch row, so it latches
  even when `write_triage.db` cannot be read (exit 3, `epoch_stopped: false`).
  The server checks the epoch row and the flag before every override and
  again just before the write commits (`TriageController.confirm`).

### Commissioning deadline

The first `watch` that sees a configured `release_id` with no epoch carrying
it records that release's first sighting in the control store. Until
`first sighting + commissioning_deadline_hours` (default 12, the 8 h deploy
interval plus grace), status shows `awaiting_deployment` (a notice). After it,
`commissioning_overdue` alerts once, with the daily reminder.

### The watchdog pass and the scheduled audit

`scripts/_triage_watchdog.py::triage_watchdog_pass` runs LAST on
`scripts/orchestrator-watchdog.py`'s timer path, behind its own clock
(`data/orchestrator/last_triage_watch.json`,
`ORCH_TRIAGE_WATCH_MIN_INTERVAL_SECS`, default 300 s, stamped on attempt). It:

1. reads each `<unit>.json` heartbeat in the fleet dir (`ORCH_FLEET_DIR`)
   for its raw renderer witness, using a stdlib mirror of
   `orchestrator.fleet_heartbeat.renderer_verdict` without the version
   comparison. The witness is the `related_notes` version it names, or
   `absent`, `unrefreshed` (older than `ORCH_TRIAGE_HEARTBEAT_MAX_AGE_SECS`,
   900 s) or `malformed`;
2. runs `scripts/fused-memory-triage.sh watch --renderer unit=<version|witness> …`
   (bounded at 120 s). `watch` judges each version against
   `triage_audit.renderer_version`, at or above it `current` and below it
   `outdated`, then records the RENDERERS beat and any first sighting, raises
   the alerts and attempts delivery once;
3. logs every finding on one journal line and records the outcome in
   `data/orchestrator/last_triage_watch_outcome.json` for the `--report`
   row;
4. when status says `audit_due`, registers
   `systemd-run --user --collect --no-block --unit=fm-triage-audit.service
   --property=RuntimeMaxSec=<audit run deadline + 300>
   scripts/fused-memory-triage.sh audit`. The fixed unit name is the overlap
   guard (a refused registration while it runs is one no-op line), and ε's
   run lock (`write_triage_audit.lock`) is the second one.

The pass never restarts, resets or stamps a deploy clock, so it has no
effect on restart decisions, and it never raises. `--report` prints a
read-only `write-triage rollout:` row from the last recorded outcome.

The required renderer version has one copy, `triage_audit.renderer_version`,
which each epoch's freeze also records. A renderer bump is that one config
edit; the watchdog carries no version of its own, and the old
`ORCH_TRIAGE_RENDERER_VERSION` variable no longer exists.

Only a CURRENT verdict for every unit lets a PROMOTE proceed. Any other
verdict, an absent RENDERERS beat, or one older than
`renderer_witness_expiry_seconds` (900 s) holds it (`hold:
renderer_unwitnessed`) and never stops the epoch. A stale heartbeat file left
by a decommissioned unit holds promotion until the file is removed.

### The audit run, and proving a baseline's readers

A run is due in every live phase: as soon as an epoch is armed, then
`audit_interval_seconds` (6 h) after the last finished run. `audit_stale` alerts
when none has finished for twice that, or the last one failed. In SHADOW and
later a run audits the separations. A baseline's separations are not audited,
and a quiet one may have none, so its run proves the two blind readers live
instead. It asks each reader three questions about one fixed synthetic pair
(6 calls, charged to the daily cap), and records a proof for each reader that
answers all three. No synthetic answer enters a cohort or a count. A baseline's
run does not open Graphiti or Mem0, so an outage there does not cost it a proof.

The day-7 evaluation needs both proofs under 24 h old
(`maintenance/triage_reader_proof.py::READER_PROOF_RECENCY`), both readers
configured and neither route latched. Otherwise it stops the epoch on
`missing_instrumentation` (readers). One failed run does not matter: the earlier
proof stands until it is 24 h old. An `audit_interval_seconds` above 24 h would
let a proof expire between runs.

`readers_unproven` alerts before that, once per reader: from twice
`audit_interval_seconds` into a baseline, any reader without a proof under 24 h
old. It covers a run that finishes on time and proves nothing (refused, a
faulting reader, or `triage_audit.enabled` false), where `audit_stale` stays
quiet.

To see how the readers stand, with `CONFIG_PATH` set as under "Normal controls":

```bash
uv run --no-sync --project fused-memory python fused-memory/scripts/triage_audit.py status
```

`reader_proofs` is when each reader was last proven in this epoch, `null` for
never. `routes` is each route's state (`open`, `backing_off` or `latched`), and
`runs` holds the last runs' outcomes and counts. To repair an unproven reader:

1. fix its route;
2. run the same command with `preflight`. It names each check that fails, and
   clears a reader's latch once all of that reader's checks pass. It records no
   proof;
3. run it with `run`, which records the proof without waiting for the schedule.

`preflight` and `run` need the route keys in the environment. The scheduled run
takes its environment from `scripts/fused-memory-triage.sh`, which sources the
checkout's `.env`.

### Status fields and findings

`status` carries the epoch (phase, version, policy digest, release, phase
start), watermarks, pending count against capacity, gap counts, recent
transitions and report ids, the stop flag, faults, every beat (WORKER,
PRODUCER, RENDERERS, EVALUATION with its outcome, hold and timeout count),
audit runs, `audit_due`, `undelivered_alerts` and the stores it could not
read. `gaps.out_of_scope` counts the writes made in projects outside the
epoch's frozen scope, each once. They keep their baseline filing, are never
trials (`server/triage_observer.py::TriageObserver`) and do not lower
reconciliation; every other gap counted per write does. `findings` is
`watch_findings`, with each finding's severity from the one table
`triage_rollout_status.py::SEVERITY`:

| Alert | Notice |
|---|---|
| `store_unavailable`, `worker_stale`, `producer_absent`, `expired_holds`, `audit_stale`, `readers_unproven`, `commissioning_overdue`, `release_mismatch`, `policy_mismatch`, `faulted` | `inert`, `zero_writes`, `queue_pressure`, `awaiting_deployment`, `stopped`, `renderer_blocked` |

The PRODUCER beat is stamped when it is written, not when its tick began.
While a tick runs long (a scoring page can take minutes), the worker's
keep-alive refreshes it with the observer's live state. So `producer_absent`
means the observer is not running, or has written no beat for
`heartbeat_expiry_seconds`. A tick that simply ran long does not raise it.

A PROMOTE or gate STOP freezes ζ's `RolloutDecision.metrics` (D, the readers'
wrong links avoided and useful links lost, coverage and the operational
measures) under its report id, which `report` prints. An operator stop's
report holds `from_version`.

### Sticky faults and recovery

A fault latched for an epoch turns overrides off, latches the stop flag
(`reason: fault`), stops the epoch and enqueues one alert. It stays for that
epoch: recovery is always `rearm` to a fresh epoch, after fixing the cause.

| Fault | Raised when | Before rearming |
|---|---|---|
| `store_lost` | the evidence store stopped answering: at once when it is closed, unreadable, refused or of a foreign schema; after `failure_latch` (5) consecutive ticks when it was only busy or slow | check the file, its permissions and the disk |
| `auth_lost` | the candidate route's key was refused | restore the judge route's credentials |
| `probe_failures` | `failure_latch` (5) consecutive failed probes or candidate failures | check the candidate route |
| `saturation` | the pending queue stayed full for `saturation_latch_seconds` (300) | find what is starving the worker |
| `drift` | at startup, the live settings, embedder, policy digests, renderer or adjudicator differ from the epoch's freeze | the epoch's evidence no longer describes the service: rearm under the new settings |
| `untrusted_epoch` | at startup, a live epoch has no freeze (a crash between arm and freeze) | rearm |
| `inline_overrun`, `evidence_expired` | reserved: no producer on this base | — |

One 429 backs the candidate off for at least `throttle_floor_seconds` (60) or
the longer Retry-After, sheds background work and reopens with one probe.
That is a back-off, not a fault.

### Alerts: dedup, retry and reminder

Alerts go through `file_folded_escalation`, category
`write_triage_rollout_stop`, at level 1 and severity blocking, under one
anchor per incident: the anchor is derived from the outbox key below, so two
different incidents of one kind and epoch file two records, and a reminder
folds into its own incident's record. An escalation carries the report handle, the
observed against required values and the affected-op count. It never carries
an op id or note text: those stay behind `remediation`. The durable dedup key
is the control-store outbox key:

- `stop:<epoch>:<report>`, for a gate stop or an operator stop;
- `fault:<epoch>:<fault>`, shared by the controller and `watch`;
- `watch:<epoch or release>:<finding>:<subject>#<n>`: one per incident. An
  incident that clears is resolved, and a recurrence is incident `n+1`.

Each key has one home in `server/triage_alerts.py`: `stop_alert_key`,
`fault_alert_key`, and `watch_alert_prefix` with `watch_alert_key`.

A control store `watch` cannot read is the exception, because the outbox
lives in that store. `watch` then files one level-1 escalation directly,
under the fixed `write-triage-rollout-control-store-unavailable` anchor
(`server/triage_alerts.py::emit_triage_control_store_escalation`), and
prints its id as `alerts.control_store_escalation`. Every later watch over
the same damage folds into that one open record; a watch that finds another
reason resolves that record as superseded and files the current one, and a
watch that reads the store again resolves it, printing the ids as
`alerts.control_store_escalations_resolved`. No override is authorized
meanwhile (`store_unavailable`), so writes keep baseline. The record carries
`reason=`, and `status` and `watch` print each unreadable store's reason
under `unavailable_reasons`. For `busy` or `timeout`, re-run `watch`; if it
persists, find what holds the store's write lock or slows its disk, and never
move the store aside: it holds the stop flag, the sticky faults and each
epoch's freeze. For any other reason, recover as for a controller that fails
to open, above.

An undelivered alert is retried from 60 s, doubling, capped at
`alert_retry_max_seconds` (3600). `undelivered_alerts` on status counts what
is still owed. While its incident stands, a delivered alert is reminded once
per `alert_reminder_hours` (24). With the worker down, `watch` delivers.

### Where each health field comes from

Missing measurement fails closed (PRD §6): the gates treat a `None` as
unproven, so a gate that needs it cannot pass, and a baseline that cannot prove
its measurements stops at day 7. `maintenance/triage_health.py` defines every
value below, from records in `write_triage.db`. Read the last evaluation's
values under `beats.evaluation.detail.health` and
`beats.evaluation.detail.separations` in `triage_rollout.py status`. Both are
null when that evaluation was cut or the epoch was not live.

| Value | Source record | Window | `None` when |
|---|---|---|---|
| `fail_open` | the trials: a recorded fail-open stage, or a chosen parent the durable write does not link | the phase's own writes; CANARY its treated arm; FULL the treated writes of the last 24 h | a write in it has no measures |
| `baseline_fail_open` | the same | the baseline phase | the same |
| `control_fail_open` | the same | CANARY's control arm | the same, and always outside CANARY |
| `baseline_overdue_repair_max` | the sweep ledger's overdue count, sampled by each baseline evaluation, largest per UTC day | the baseline phase | a complete day has no sample |
| `add_p95_extra_ms` | one sample per fresh, triaged `add_memory` its caller did not steer | SHADOW's p95 minus the baseline's | either has under 20 samples, and always outside SHADOW |
| `decorated_read_extra_p95_ms` | one sample per read reply: the time decoration added to it | the phase; FULL the last 24 h | under 20 replies |
| an op's `duplicate` | the separation's check: was a standalone with the same text there before the write | once, after it settles | not checked yet |
| an op's `delivered` | the receipt, and the same check: can a read show the note | the same, treated changes only | not checked yet |

What the values do not say:

- Every count of trials, and the sweep's overdue repairs and lateness, cover only
  the epoch's frozen project scope. Add and read latency cover every project,
  because they time the one service process the shadow runs in.
- The "before" of add latency is the baseline phase. There is no earlier window.
- Add latency is end to end, so a slower judge moves it as well as the shadow.
- The read figure is what decoration added to a reply, not the reply's own time.
  Once 20 replies considered a related note, it is the slower of all replies and
  those.
- The worker writes the samples each tick, and a clean stop writes the rest. A
  crash loses at most those since the last tick.
- A preview counts as delivered when it is valid to show. Newer notes on the
  same earlier record may take the few places a reply has.
- The worker checks at most eight separations per tick, oldest first. The
  PRODUCER beat's `separations` counts what each tick checked, found and failed
  to look up. A lookup that fails, or outlasts `store_deadline_seconds`, is
  retried after the separations not tried yet.

---

## 13. One-off: transcript archive gunzip migration

`scripts/migrate_transcript_archive_gunzip.py` converts the agent-transcript
archive (`data/orchestrator/agent-transcripts/`) from `.jsonl.gz` to one
plain, greppable `.jsonl` corpus. Task 3618, leaf α of
`plans/transcript-preservation-seam-prd.md`.

**This is a HUMAN-OPERATED step.** The task's implementer deliberately did not
run `--apply`: an autonomous agent must not delete thousands of live files
(the norm from task 1500, with precedents 1939/1945). The repo change and the
live migration are separate acts, and the second one is yours.

### The contract

| | |
|---|---|
| Default | **Dry-run.** A bare invocation changes nothing. |
| `--apply` | Opts into mutation. Without it, nothing is written or deleted. |
| `--root` | Archive root (default `data/orchestrator/agent-transcripts`). |
| Exit 0 | Every file migrated (or was already migrated). |
| Exit 1 | **At least one file failed** — act on it. Unlike the `gc_agent_transcripts` sweep, which always exits 0 so a watchdog does not alarm, this is a one-off whose failures need a human. |
| Exit 2 | **At least one conflict needs adjudication** (and nothing failed) — see below. Nothing is damaged; a `.gz` was retained next to a longer plain twin. Exit 1 wins when both are present. |

stdout is a single JSON summary (`scanned` / `migrated` / `skipped` /
`conflicts` / `conflict_paths` / `failed` / `failed_paths`); the LOUD lines go
to stderr, so `... --apply | jq` works while failures stay visible.

Per file it decompresses to a staging sibling (`<name>.jsonl.migrate-tmp`),
**reads the result back**, mirrors the `.gz` mtime, atomically renames it over
`<name>.jsonl`, and only then unlinks the source. A file it cannot corroborate
is never destroyed — it is retained, counted and named. The mtime mirror
matters: `gc_agent_transcripts` derives each task dir's retention age from its
newest descendant mtime, so stamping `now` would silently reset the whole
90-day retention window.

Nothing is ever written over a plain `.jsonl` in place, which is what makes the
re-run in step 5 safe when both forms coexist: if the `.gz` turns out to be
damaged, the existing plain twin is left whole rather than being truncated by
the attempt. A hard kill (SIGKILL, power loss) can strand a `.migrate-tmp`
file; it is inert — no reader's `*.jsonl` glob matches it — and the next
`--apply` rewrites it, so `find data/orchestrator/agent-transcripts -name
'*.migrate-tmp' -delete` is cleanup, never recovery.

It is **idempotent and re-runnable**. A `.gz` whose `.jsonl` twin already
reads back cleanly is skipped and its source dropped, so a run you kill
half-way resumes correctly — and so you can re-sweep later residue (see
below).

### The operator sequence

```bash
cd /home/leo/src/dark-factory

# 1. Baseline.
find data/orchestrator/agent-transcripts -name '*.gz' | wc -l

# 2. Dry-run first — READ-ONLY, and real validation: it decompresses and
#    UTF-8-decodes every source without writing anything.
python3 scripts/migrate_transcript_archive_gunzip.py | jq

#    Gate: `scanned` should equal the baseline count and `failed` MUST be 0.
#    A non-zero `failed` names the offending files in `failed_paths` —
#    investigate those before going further.
#    `conflicts` need NOT be 0 to proceed — the sweep leaves those files
#    untouched — but read `conflict_paths` first and resolve them per below.

# 3. Migrate.
python3 scripts/migrate_transcript_archive_gunzip.py --apply | jq

# 4. Confirm.
find data/orchestrator/agent-transcripts -name '*.gz' | wc -l
#    expect 0 — or exactly `conflicts + failed` from step 3. BOTH counters
#    leave their `.gz` on disk: conflicts are the files deliberately retained
#    for you to resolve, and a failed file retains its source precisely
#    because it could not be corroborated. Account for the residue against
#    that sum, not against `conflicts` alone, or a run that develops new
#    failures during `--apply` reads as an unexplained leftover. Resolve
#    both, then re-run 3 and 4.
```

**Run this only AFTER the fleet has redeployed** past the task-3618 merge
(§8). Until every orchestrator restarts, live units keep writing `.gz`, so a
migration run before then leaves transition-window residue. Re-run step 3
after the redeploy to sweep it — that is exactly what idempotency buys.

### Resolving a conflict

That re-run is also what produces conflicts, so expect them on the second
pass. A session in flight ACROSS the redeploy has BOTH forms on disk: the
pre-redeploy process archived `<sid>.jsonl.gz`, then the post-redeploy
producer hook wrote a plain `<sid>.jsonl` for the same session — resumed, and
therefore **longer**.

A residual `.gz` with a longer plain twin beside it is exactly that shape.
**The plain file is the authoritative copy.** The sweep refuses to gunzip over
it (that would overwrite a live transcript with stale content and roll its
mtime backwards, aging the task dir out early), and refuses to delete the
`.gz` on its own judgement — being longer proves the twin is not a truncated
stub, but never proves it *contains* the archived bytes. That last step is
yours:

```bash
# For each path in conflict_paths — confirm the plain twin really is a superset
# before deleting anything.
(
  set -o pipefail
  gzip -t <sid>.jsonl.gz \
    && n=$(zcat <sid>.jsonl.gz | wc -c) \
    && zcat <sid>.jsonl.gz | diff - <(head -c "$n" <sid>.jsonl) \
    && rm <sid>.jsonl.gz
)
```

**`gzip -t` and `pipefail` are load-bearing, not decoration.** A bare
`zcat ... | diff ... && rm` takes its exit status from `diff`, never from
`zcat`. A *damaged* `.gz` still emits a short prefix before it dies, so `diff`
would compare that prefix against the same-length head of the twin, succeed,
and the `&& rm` would delete the only copy of the unrecoverable tail — exactly
the unverified destruction the sweep refuses to do on its own judgement.
`gzip -t` rejects such a file up front; `pipefail` makes the comparison itself
fail loudly if `zcat` dies mid-stream anyway. A `.gz` that fails `gzip -t` is
not a conflict to resolve — it is a damaged archive copy, and the plain twin
beside it is all you have.

If the two disagree, do NOT delete: that is a genuinely divergent pair, and
the archive copy is the only record of the pre-redeploy content.

Expect roughly a 4x expansion (≈485 MB → ≈1.9 GB at the sampled 3.93x ratio),
a one-off cost against ~2.1 TB free.

### The accepted gap between merge and your run

The reader-side changes in task 3618 land at merge, but this migration runs
later. In that window the legibility toolchain **under-reports** the archive:
`_iter_archive_transcripts` now walks `rglob('*.jsonl')`, so a residual `.gz`
is not enumerated at all — skipped rather than loudly failed.

The gap announces itself rather than relying on you to remember it:

- `inventory._iter_archive_transcripts` counts the residue on every walk and
  emits one greppable WARNING — `rg 'residual \*.jsonl.gz'` over the nightly
  logs — naming the count and this runbook.
- `memory_eval_transcript_corpus`'s coverage JSON carries a `residual_gz`
  field, and its report says in words how many transcripts the run could not
  see. That is separate from `transcripts_found` and from `parse_failures`:
  the residue was never found, and never failed to parse.

Both are counts, not reads — no reader reopens a gzip stream — and both go to
zero on their own once you have run the sweep.

This is a known, accepted cost of not letting an agent delete live data, not
a defect. It closes when you complete the sequence above. Validation for the
migration itself was done at full scale: a dry run over all 4,574 live files
decompressed and decoded every one of them with zero failures.

### Also one-off: the write-journal read-rollup migration and reclaim

Moving `write_journal.db`'s per-read history into `read_op_counts`, then
VACUUMing the space back (task 5405), has its own runbook:
`fused-memory/scripts/README_roll_up_journal_reads.md`.

---

## 14. Transcript preservation & the archival guard

Agent transcripts are the only durable record of what an agent actually did,
and the substrate `--resume` reads. Task 3619 (leaf 2 of
`plans/transcript-preservation-seam-prd.md` §8) changed *when* they are made
durable. This is the operator-facing surface of that change.

### Archival is a precondition of deletion, not a step before it

Every path that deletes a per-task config dir now goes through
`shared.transcript_archive.archive_before_delete`, which archives first and
deletes only what it has made durable. The three sites are
`TaskWorkflow._cleanup_config_dir`, `_recycle_config_dir`, and the
`GitOps.cleanup_worktree` backstop.

Reconciliation runs are covered too (task 3972):
`fused-memory/src/fused_memory/reconciliation/cli_stage_runner.py::gc_run_config_dir`
archives each recon stage transcript to
`data/orchestrator/agent-transcripts/recon-<run_id>/<enc>/<sid>.jsonl` before it
removes `data/reconciliation/recon-config/claude-config-<run_id>/`, unless
`transcript_archive_enabled` is off. To list a day's archived runs, use
`python scripts/legibility/inventory.py --cwd-prefix <root> --date <d> --agent-transcript-root data/orchestrator/agent-transcripts`;
each line's path names its `recon-<run_id>`.

The call is **synchronous** on purpose. It used to be
`await asyncio.to_thread(...)`, which meant a SIGTERM arriving mid-teardown
cancelled the archive and destroyed the transcript anyway — the failure this
task exists to remove. There is nothing left to cancel: same-filesystem
archival is an `os.rename` (O(1) metadata), and the cross-device fallback is a
copy of a file whose median size is 381 KB.

**Consequence for you:** you can no longer lose a transcript by restarting the
orchestrator at the wrong moment. A transcript is either archived or still on
disk.

### A failed archive holds the transcript — and only the transcript

When a transcript cannot be made durable (disk full, permissions, read-only
remount), `archive_before_delete` **holds** that `.jsonl` in place rather than
deleting it. Everything else in the config dir is deleted **unconditionally**:
`.credentials.json`, the `~/.claude` settings symlinks (unlinked, never
followed), `sessions/`, `telemetry/`, and every other non-transcript member.

That scoping is the point. A permanently-failing archive must never convert
into an unbounded hold on a credential-bearing directory. If the purge itself
somehow leaves `.credentials.json` behind, that is reported loudly through the
same archival-failure counter — it is not allowed to be silent.

At the `cleanup_worktree` backstop a held transcript is destroyed moments
later by `git worktree remove --force`. That is deliberate: the guard's
promise is that *it* never deletes an un-archived transcript, and blocking
worktree removal would trade a bounded, counted, escalated transcript loss for
an unbounded hold on a worktree and its lane slot.

### The boot-time sweeper covers the SIGKILL tail

Nothing above runs when the process is SIGKILLed.
`Harness._sweep_orphaned_transcripts` runs at startup, inside crash recovery
(after the pool-storage guard, before any worktree is cleaned up), and
archives whatever transcripts survive in
`<worktree>/.task/claude-config-*/`. It also drains the held
backlog from the previous point — which is what bounds a hold to "until the
next process start".

It **only ever copies**. The worktrees it walks are the ones recovery is about
to adopt; moving a transcript out from under a session that is about to
`--resume` would degrade that resume to a fresh dispatch. Deletion stays with
the teardown sites, which know the session is finished.

The sweep is deadline-bounded (30s). A truncated pass logs a WARNING naming
itself `INCOMPLETE` with the examined/archived counts — if you see it, the
untouched worktrees are simply swept at the next start.

### The archival-storm L1

One failed archive is routine and only increments a counter. A **burst** files
one L1, deduped so a runaway files once, not hundreds of times:

| | |
|---|---|
| Sentinel / role | `__transcript_archival_storm__` / `orchestrator-transcript-archival-storm` |
| Severity | `blocking`, `category=infra_issue`, level 1 |
| Knobs | `transcript_archive.storm_threshold` (default 5), `transcript_archive.storm_window_secs` (default 600.0) |
| Tier | **Green** — both hot-reload via `reload_config`, and are read live on every failure (no restart needed) |

The escalation names the archive root, the failing paths, and the errnos
symbolically (`ENOSPC(28)`, `EACCES(13)`, …) — that distinction *is* the next
action. Check, in order: free space and inode headroom on the archive root;
that the path exists and is writable by this process (a read-only remount
looks exactly like a permissions failure); and that the archive root is on the
expected device. Held transcripts are retried automatically by the next
start's sweeper, so a fixed root self-heals on restart with no manual copy.

### Verifying the fix on your own host

The claim is scoped to the **post-fix cohort** — sessions preserved by a
restart that ran this code. Archive coverage of sessions preserved by a
SIGTERM restart should read 100%, against the 12.5% (2 of 16) measured
2026-08-04 before the guard existed. The historical cohort is not
retroactively recoverable, so do not expect an all-time number to move.

After a graceful restart with sessions in flight, from `project_root`:

```bash
for sc in .worktrees/*/.task/agent_session.json; do
  [ -e "$sc" ] || continue
  sid=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("session_id",""))' "$sc")
  [ -n "$sid" ] || continue
  if compgen -G "data/orchestrator/agent-transcripts/*/*/$sid.jsonl" >/dev/null; then
    echo "OK   $sid"
  else
    echo "MISS $sid  ($sc)"
  fi
done
```

Every preserved session should print `OK`. A `MISS` means that session will
fall back to a fresh dispatch on re-dispatch — check the orchestrator log for
`transcript_archive:` WARNINGs and for an open archival-storm L1.

Note this task makes the archive *exist*; whether a given session actually
resumes from it is task 3578's separate eligibility guard — see the next
subsection.

### Resuming from the archive, and measuring the resumes that are lost

Making the archive *exist* (above) is not the same as a session actually
resuming from it. Task 3578 wires the two together at the dispatch path and
instruments what still gets lost.

**What now happens on a resumed dispatch.** Immediately before arming
`--resume`, `TaskWorkflow._invoke` corroborates the recovered session against
`self._config_dir` — the directory it is about to export as
`CLAUDE_CONFIG_DIR`, which under a pooled warm lane is *not* the boot-time
path the harness eligibility guard checked. If the transcript is not there, it
is rehydrated from the durable archive (`restore_archived_transcript`, which
decompresses a legacy `.jsonl.gz` and publishes atomically). If it still is not
there, the resume is **vetoed**: the task dispatches FRESH with a new session
id rather than arming a `--resume` the CLI would reject before it ever contacts
the API. Both outcomes are journalled — INFO `rehydrated session … from the
durable archive`, WARNING `has no transcript under … — dispatching FRESH`.

**The knob.** `session_resume.restore_from_archive` (default `true`) is the
reversible kill switch for the rehydration *specifically*. **Green tier** — the
whole `session_resume` submodel hot-reloads via `reload_config` ([§6](#6-config-reload-vs-restart)).
Distinct from `session_resume.enabled`
([below](#turning-session-resume-off-the-session_resumeenabled-circuit-breaker)),
which kills the whole feature at the harness guard: turning restoration off alone keeps the veto, its WARNING and
the events below, so you do not go blind on the population while you have it
disabled. Since task 3730 it also withholds the archive from the *eligibility*
predicate ([below](#reachability-outranks-freshness-and-the-age-bound-that-outranks-reachability)),
so pulling it reverts that change in full — an archive-only-reachable session
goes back to falling back rather than being armed for a resume this same switch
has just told the arm site not to rehydrate. The `archive_available` field on
the fallback event is deliberately **not** withheld with it: that field is the
population you would otherwise go blind on, and it is the only thing in
`runs.db` that tells "no archive at all" from "restoration switched off". It deliberately does **not** consult `transcript_archive.enabled` —
with archival off there is simply nothing on disk to find, and gating on the
flag would add a second source of truth that can disagree with the filesystem
(archival on last week still leaves restorable archives today).

**The event.** `session_resume_failed` in `runs.db` records an adopted resume
that still failed to happen — a population that was previously journal-only and
runs.db-invisible, because the CLI exits before contacting the API so no cost,
cap or outcome row ever recorded the loss. `data.stage` splits it:

| `stage` | Meaning | `data` |
|---|---|---|
| `pre_flight` | We corroborated, found nothing (and could not rehydrate), and dispatched fresh. | `{stage, session_id, role, restore}` — `restore` is the rehydration **outcome**: `disabled` \| `miss` \| `fault` \| `published` (see below) |
| `cli` | The resume WAS armed and the CLI rejected it before any model turn; `invoke_with_cap_retry` retried fresh (a retry that can itself fail), so nothing else records the loss. A resumed run that did work and *then* ended non-success (the `ended_awaiting_background` downgrade, a budget kill) is **not** reported here: it is a surviving resume, returned to the caller. | `{stage, session_id, session_ids, role, fallbacks}` — `fallbacks` is the count of fresh retries this one invocation had to make, `session_ids` the ids they dropped (oldest first; `session_id` is the first, i.e. the resume the orchestrator adopted) |

```sql
SELECT json_extract(data, '$.stage') AS stage, COUNT(*)
  FROM events WHERE event_type = 'session_resume_failed'
 GROUP BY stage;
```

The steward emits `cli` rows too, carrying `role = 'steward'`. Those are
live-continuation resumes the `_run_slot` guard never adopted, so filter them
out of any ratio reading with
`AND json_extract(data, '$.role') != 'steward'`. Rows written before task 5579
also include completed-but-downgraded runs: the old branch counted every
resumed non-success, and 0 of 25 such rows measured on dark_factory and reify
were rejections.

`data.restore` on the `pre_flight` rows is what tells you *which* thing is
broken, so split on it before concluding anything:

| `restore` | What it means | What to do |
|---|---|---|
| `miss` | The durable archive holds no entry for that session. | **Archive-coverage problem, not a resume problem** — work the archival subsection above (`transcript_archive:` WARNINGs, archival-storm L1). |
| `fault` | The restore itself raised. Two classes: **archive-root composition** (malformed `transcript_archive.root`, a `None` `project_root`) and **restore-internal I/O** (unreadable archive, ENOSPC part-way, corrupt gzip member, an unwritable destination parent) — the second is the common one. | Grep the log for `session_resume_restore_fault` (dispatch layer: task, role, session) and `transcript_restore_fault` (helper layer: `errno`, `path`). The two fire as a **pair for one fault**, so count one of them, not their sum. It is a config/IO fault, and the dispatch degraded to FRESH rather than failing. |
| `disabled` | `session_resume.restore_from_archive` is off. | Expected while the kill switch is pulled; the veto and these events keep running so you do not go blind. |
| `published` | The restore reported success and the CLI-facing locator still could not see it. | Unreachable by construction — a real occurrence is a bug in the restore/locator pair, not an operations issue. Escalate with the session id. |

```sql
SELECT json_extract(data, '$.restore') AS restore, COUNT(*)
  FROM events WHERE event_type = 'session_resume_failed'
   AND json_extract(data, '$.stage') = 'pre_flight'
 GROUP BY restore;
```

**Do not add it to the per-dispatch ratio denominator.** `session_resume`,
`session_resume_fallback` and `session_resume_capped` are emitted by the
`_run_slot` guard exactly once per **dispatch**; `session_resume_failed` is
emitted by `_invoke`, once per **invocation**, and one dispatch invokes several
roles. Summing them compares populations counted on different units and
silently inflates the attempt count. Read it against `session_resume` alone:
*of the resumes we decided to make, how many did not survive to the agent?*

That reading holds because BOTH stages are subsets of the adopted-resume
population by construction: `pre_flight` fires only where a recovered session
was about to be armed, and a non-steward `cli` row fires only when `_invoke`
actually armed one.
The underlying `AgentResult.resume_fallbacks` counter is *wider* than that — it
also counts a resume `invoke_with_cap_retry` re-armed internally after a cap
hit, which a plain fresh dispatch can reach — so the emit is gated on the
orchestrator's own armed session id. Without that gate the ratio would count
invocations that never resumed anything and could exceed 1.

**Caveat U2 — the fallback rate will not go to zero.** What *removes* the live
transcript from a lane's config dir is still unknown. This work restores from
the archive; it does not stop the removal. So a steady `pre_flight` count is
expected; what matters is *why*, and the `restore` split above answers it
without a filesystem sweep. `restore='miss'` dominating means **archives are
missing** — the transcript was gone and there was nothing to rehydrate from, so
work archive coverage (the `OK`/`MISS` loop above) rather than the resume path.
That advice is sound *because* faults no longer land in `miss`: the restore is
called in strict mode, so a broken restore raises into `fault` instead of
returning the same empty-handed `None` an absent archive does.
`restore='fault'` dominating means the restore path itself is broken and
coverage is a red herring. Note `restore='published'` should never appear at
all: a published restore satisfies the corroboration, so no veto — and no
event — follows it. Its absence is not evidence about archive coverage.

### Reachability outranks freshness, and the age bound that outranks reachability

Task 3730 changed *what makes a recovered session eligible to resume*. Before
it, the harness guard asked "is this sidecar fresh, and is its transcript still
in the live config dir?" — and the live config dir is deleted on every
crash-recovery path: `TaskWorkflow.run` registers the `cleanup_config_dir`
teardown entry from
`orchestrator/src/orchestrator/workflow.py::TaskWorkflow._on_terminal_cleanups`,
which runs on every terminal exit, while `session_preserved` keeps the sidecar.
So the guard was asking a question that the crash it exists to recover from had
already answered "no".

**What it asks now.** A durable archive entry counts as *reachability*: if the
transcript is in the archive, the session is neither `stale` on age nor
uncorroborated, because an archived transcript does not decay with wall-clock.
`session_resume.freshness_window_secs` (24h) therefore applies **only when no
archive exists**. The lookup is done once per dispatch by the guard
(`orchestrator/src/orchestrator/harness.py::Harness._archive_available`) and
feeds both the eligibility decision and the `archive_available` field on the
fallback event, so the two can never disagree about what is on disk. They are
not the same reading: eligibility additionally requires
`session_resume.restore_from_archive` (the knob described in the previous
subsection), because an archive nothing will rehydrate does not make a session
reachable — while the event reports the on-disk answer either way.

**The backstop.** `session_resume.absolute_resume_age_secs` (default
`432000` = 5 days) rejects a sidecar past that age **regardless** of
reachability, reporting the reason `aged_out`. Without it "an archive outranks
freshness" would slide into "an archive means no age limit", and a sidecar that
survived an arbitrarily long outage would resume into a world that had moved
on. The two knobs are not redundant and neither is dead config: freshness is
the tighter, archive-suppressible one; the backstop is looser and
unconditional.

**It is DERIVED, not chosen.** The number answers "past what sidecar age can no
legitimate in-flight task still be running?", and a sidecar's `started_at` is
stamped per *invocation*, so its age at re-dispatch is two terms, both measured
from `runs.db` by
`orchestrator/src/orchestrator/resume_age_bound.py::observed_resume_age_inputs`:

Both terms are sampled over the same trailing 90 days, so neither can ratchet
the bound up off history the fleet has already left behind:

| term | what it is | measured 2026-09-07 |
|---|---|---|
| T1 in-flight | max `task_completed.duration_ms`, legitimate outcomes only (cancellations excluded — their durations reflect operator action) | 8.90 h over n=4,730 |
| T2 downtime | max gap between consecutive `events` rows: the sidecar ages while nothing runs | 56.99 h over n=303,040 gaps |

(The `n` for T1 is the pre-windowing population; scoping it to the same 90 days
narrows the count — 2,993 rows on 2026-09-10 — without moving the maximum, so
the derivation below is unchanged.)

`required = ceil((T1 + T2) × 1.5)` = 355,803 s = 4.12 days; the shipped default
is that rounded up to the next whole day. **T2 is why the bound must exceed the
freshness window** — a physical reason, not a multiplier tuned until it cleared
the constraint: T1 alone (8.90 h) cannot reach 24 h at any honest factor.

`orchestrator/tests/test_resume_age_bound.py` re-derives this against the live
`runs.db` on **every verify run** and goes red if the fleet outgrows the shipped
default (trip point: T1 + T2 above 80 h, roughly a 3.3-day outage). When it
fires it is telling the truth — re-derive the bound, do not raise the constant
to silence it; an anti-inflation clamp in the same file fails a default raised
high enough that no realistic fleet could trip the guard. **Green tier**: the
knob hot-reloads with the rest of the `session_resume` submodel via
`reload_config` ([§6](#6-config-reload-vs-restart)), with no `RELOADABLE_FIELDS`
edit.

**The reason vocabulary** on `session_resume_fallback`. `data.reasons` is a
**sorted list of every** reason the session was rejected, not a first match — so
a `GROUP BY 1` over it is a co-occurrence census, and a session can report two
at once:

| reason | means | actionable? |
|---|---|---|
| `stale` | Old **with no archive to redeem it** (age ≥ `freshness_window_secs` and nothing in the archive), *or* the sidecar could not be dated at all — a missing/unparseable `started_at` is never redeemed by an archive, because an age that cannot be computed cannot be bounded either. | Yes — ask why the archive is missing (work the archival subsection above). |
| `aged_out` | Age ≥ `absolute_resume_age_secs`. The backstop, and the one age check an archive does not suppress. | No — this is the backstop working. Expect a batch of them after a long outage. |
| `no_transcript` | No archive, and the live config dir survives but holds no transcript for this session (or no config dir / session id was ever stashed). | Yes — a genuine corroboration failure. |
| `reseeded` | No archive, and the stashed config dir is *provably* gone (ENOENT/ENOTDIR): warm-lane acquire always re-seeds from base, wiping `<lane>/.task/`. | No — expected. |
| `capped` | `resume_count` ≥ `max_resumes_per_task`. Deliberately **mediation-agnostic**: an archive-mediated resume is throttled by the same counter, because the archive is transport, not a fresh start. | No — by-design throttling. |

None of these feeds the fallback-storm escalation; all five are by-design
(`_BY_DESIGN_SESSION_RESUME_REASONS`), so a week-old batch of sidecars after an
outage cannot page you.

```sql
-- How often is the backstop firing, and with what beside it?
SELECT json_extract(data, '$.reasons') AS reasons,
       json_extract(data, '$.archive_available') AS archived,
       COUNT(*)
  FROM events
 WHERE event_type = 'session_resume_fallback'
   AND json_extract(data, '$.reasons') LIKE '%aged_out%'
 GROUP BY 1, 2 ORDER BY 3 DESC;
```

**Two baselines that are stale in the older task records, corrected here.** The
task 3730 record cites "0 successes against 217 fallbacks" and task 3221;
re-measured against `runs.db` on 2026-09-07 the true lifetime figures are **6**
`session_resume`, **432** `session_resume_fallback` and **6**
`session_resume_failed` (3221 is cancelled). And the archive-ignored rate — the
share of post-3578 fallbacks that carried a recoverable archive the predicate
never consulted, which is the measurement this change acts on — now stands at
**159 of 172 (92%)**, measured 2026-09-07. It has been re-measured three times
at growing sample size and has not moved: 32/34 in the original disposition,
92/101 (91%) on 2026-09-04, 159/172 (92%) today. A finding that stable is not
sampling noise. Expect the
fallback count to fall and `session_resume` to rise as the fleet redeploys onto
it; a `session_resume` that does **not** rise means the archive-mediated path is
not firing. Check `session_resume.restore_from_archive` first — with it off the
path is *meant* not to fire — then the query above (with `archive_available`
true beside a non-`aged_out` reason).

### Turning session resume off: the `session_resume.enabled` circuit-breaker

**The knob.** `session_resume.enabled` (default `true`) is the off switch for
the whole feature. With `false`, the `_run_slot` guard
(`orchestrator/src/orchestrator/harness.py::Harness._run_slot`) never injects `--resume`,
so every recovered session dispatches FRESH. It emits no `session_resume*`
event, feeds no fallback-storm streak and does no archive lookup. Its single
definition is the field description in
`orchestrator/src/orchestrator/config.py::SessionResumeConfig`. **Green tier**: it
hot-reloads with the rest of the `session_resume` submodel via `reload_config`
([§6](#6-config-reload-vs-restart)). Confirm with
`orchestrator describe-config-key session_resume.enabled`.

**When to pull it.** Pull it for a suspected regression in the resume path
itself, such as resumed sessions misbehaving, or a resume-failure storm you need
to stop while you investigate. When only rehydration is suspect, prefer the
narrower `restore_from_archive` ([above](#resuming-from-the-archive-and-measuring-the-resumes-that-are-lost)):
pulling `enabled` blinds you to the whole population.

**What it is NOT for: a deploy that changes agent prompts.** A resumed session
receives the CURRENT role prompt, because
`shared/src/shared/cli_invoke.py::build_claude_argv` re-passes
`--system-prompt-file` on every resume (task 3983). The old rationale, that a
resumed session runs under the pre-restart prompt, was false. The fused-memory
`reconciliation.resume_after_restart` knob this switch was modelled on no longer
exists: task 5514 deleted it together with recon adopt-and-resume.

---

## See also

- [README.md](README.md) — what Dark Factory is, quick start
- [SETUP.md](SETUP.md) — installing the factory and onboarding a project
- [ARCHITECTURE.md](ARCHITECTURE.md) — system design and component boundaries
- [docs/task-authoring.md](docs/task-authoring.md) — task-metadata authoring
  reference (deterministic task kinds, milestones, delivered-checks,
  model pins, metadata vocabulary)
- `plans/config-hot-reload-prd.md` — full config hot-reload allowlist
- `plans/orchestrator-fleet-redeploy-throughput-prd.md` — fleet redeploy
  design rationale
- `docs/legibility/design-invariants.md` — the invariants gating PRD
  decomposition and review
