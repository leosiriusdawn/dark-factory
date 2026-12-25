# PRD: Live paired shadow eval — measuring candidate models on the current codebase

**Status:** active — authored 2026-09-10 (interactive design session with Leo; the four
shape/record/slate/supersession decisions and the architect-consequence shape were ruled in
conversation and are honored here, not re-litigated). **Project:** dark_factory (the
mechanism runs in every orchestrator process, so reify is covered by the same code).
**Approach:** **B+H** — G5 heuristic hit on three axes: cross-module blast radius ≥ 3
(`orchestrator/harness.py`, `orchestrator/evals/*`, `orchestrator/config.py`,
`orchestrator/cli.py`, `orchestrator/run_store.py`), a **load-bearing seam** (the harness
dispatch path and the merge-lane landing event), and **two cross-PRD consumers** (the fable
η gate and the adaptive-routing flip).

> **Code anchors** verified against main `32d0f6d1a7` (`2026-09-10`), re-measured against
> main at decompose on `2026-09-11`. Main moves fast — cite-by-symbol; re-locate at
> implementation time.

> **Corrections.** Eight premises written here on 2026-09-10 were measured false or unbuilt
> during the decompose gate walk and are **fixed in place** throughout this document, tagged
> **[S1]**–**[S8]** where they bite. What was originally claimed, what was measured, and which
> leaf absorbed each resolution is recorded once — in
> `plans/live-shadow-eval-prd.capability-manifest.md` §"Substrate corrections made at
> decompose". This document states only what is true (INV-9 `one-fact-one-home`).

## Goal

Replace the frozen fixture corpus as the **capability instrument** with a live, paired
shadow evaluation: when the scheduler dispatches a sampled production task, a candidate
model is run in the role under test against the **same task at the same base commit**, in a
throwaway worktree that never enters the merge lane, and its outcome is scored against what
production actually landed.

**User-observable surface (G2 top signal):** one CLI invocation —

```
orchestrator eval-shadow report [--shape implementer|architect|architect-consequence|end-to-end] [--candidate NAME]
```

— prints, per candidate and shape, the **paired** delta against the incumbent over the
cells settled so far: pair count, the shape's primary outcome with a bootstrap CI, cost per
usable outcome, the decline split (`terminal_kind`), and the cap-excluded / unreferenced /
expired counts, then a secondary all-settled line of usable over every settled cell. Every line traces to rows in one record store; nothing is derived from
transcripts or logs.

**Named consumers (G1):**

1. **esc-3637-1 / task 3637** (fable-trial-v2 η, the admission re-ruling gate, open since
   2026-08-30; the task itself is `blocked` on task 3636). Leo ruled 2026-09-10 that *this PRD is the redesigned eval set* the
   v2 decision record deferred to. The gate's ruling consumes this PRD's report over the
   `architect-consequence` shape for `architect-fable-max` vs `architect-opus-max`.
2. **`plans/adaptive-model-routing-prd.md`** — any production routing change stays a
   separate deterministic-deploy task filed on a favourable report (this PRD measures; it
   never flips config).
3. **`plans/eval-framework-revival-prd.md` decision 9's *confirm* stage** — the
   `end-to-end` shape is its live analogue; the offline `eval-confirm` driver is no longer
   the path to a production change.

## Background — why the frozen corpus cannot answer the question

Measured 2026-09-09 against main (fixture counts re-counted 2026-09-11):

| Corpus | Fixtures | With frozen plan | Base age | Commits behind HEAD |
|---|---|---|---|---|
| `evals/tasks/` | 22 | **6** (five are April fixtures) | Apr–Jul 2026 | 7k–65k |
| `evals/tasks_hard_v2/` | 42 | 3 | Apr–Jul 2026 | 6k–65k |

- The **implementer** screen needs a frozen plan; five of the six plan-bearing fixtures are
  the April tasks (`df_task_12/13/18`, `reify_task_12/27`) — a codebase 59k–65k commits
  ago. Main moves ~400 commits/day; any frozen fixture is weeks from irrelevance.
- **Historical replay is incoherent by construction.** The eval worktree shares the live
  object DB, refs, task DB and escalation queue, so an honest architect sees the task
  already landed and correctly declines — 47 of 53 cells in fable-trial-v2 tranche 1
  (`plans/fable-architect-trial-v2-decision-2026-08-30.md` §8). Task 4844 (which absorbed
  4758 and 4765) tries to patch the replay frame; a live eval makes the frame moot.
- The non-Claude candidate bundles (`evals/configs.py::claude_endpoint_candidates`,
  `codex_pi_candidates`) have **never produced a result**: `eval-ofat` hardcodes
  `ofat_candidates()` and excludes them, and the slate is stale — the retired
  `codex-gpt54*` / `gemini-*` entries in `EVAL_CONFIGS` date to **2026-03-19**
  (`d3b14de8107`), and the endpoint bundles still name `MiniMax-M2.5`, `glm-5.2`,
  `deepseek-v4`, `kimi-latest`.
- **The v1 fable verdict tied on plan quality** (0.919 vs 0.909, six near-ceiling
  fixtures); the judge scores a plan against the incumbent's landed diff, so a better plan
  that takes a different route is penalised. Leo's live hypothesis — *Opus can plan; Fable
  plans better* — needs an instrument that measures a plan by its **consequences**, not its
  resemblance.

## Premise (G6)

Re-measured against main at decompose, 2026-09-11. Corrected claims carry their **[S*]** tag;
see the Corrections note in the header for where the provenance lives.

- `run_eval`, `run_architect_eval`, `run_end_to_end` (`evals/runner.py`) accept a fixture path
  and are driven end-to-end by the July revival. **Verified.** Their fixture contract is the
  `load_task` dict, and it is **wider** than the keys first listed here: beyond `id`,
  `project_root`, `pre_task_commit`, `task_definition`, `verify_commands`, `plan`,
  `reference.post_task_commit` and `timeout_minutes`, consumers also read `setup_commands`,
  `modules`, `name`, `max_execute_iterations`, `max_review_cycles`,
  `judge_after_each_iteration`, `max_architect_turns` and `adversarial`. `run_eval` raises
  `ValueError` on a falsy `plan`.
- Production persists the accepted plan durably as `plan.json` under the task's meta root
  (`artifacts.py::TaskArtifacts.write_plan`, writer call site `mcp/plan_tools.py::_create_plan`).
  **[S8]** That root comes from `TaskArtifacts.meta_root_for(worktree_base, worktree_name)`, so
  the real path is `<worktree_base>/.task-meta/<worktree_name>/plan.json` — keyed by **worktree
  name**, not by task id.
- The task record carries `metadata.branch_base_sha` (the dispatch base), written by
  `workflow.py::TaskWorkflow._setup_worktree_and_artifacts` immediately after worktree creation
  — and written **soft-failing**, so a cell must treat its absence as a skip with a reason
  rather than guess HEAD. **Verified.**
- `EventType.phase_enter` / `phase_exit` carry `(task_id, phase)` and are emitted from exactly
  one site, `workflow.py::TaskWorkflow._enter_phase`. `EventType.merge_finalized` carries
  `branch`, `state`, `merge_sha`, `snapshot_tip`, `superseded_by` (plus `request_id`,
  `generation`, `reason`, `landed_via_chain`) at its emit site — the `_on_finalized` closure in
  `merge_queue.py::enqueue_merge_request`. `EventStore.latest_merge_finalized(branch=)` and
  `fetch_events_by_type` exist. **Verified.**
  **[S4]** But `merge_finalized` has **no consumer inside the orchestrator process outside the
  merge worker**: `TaskWorkflow` takes its merge outcome from the awaited `MergeRequest.result`
  future, not from the event. The settle hook is therefore a further `add_done_callback` on that
  future, where two independent callbacks already coexist. Relatedly,
  `_await_cancellable`'s `on_soft_cancel` is the **only** pre-existing callback seam on the
  harness — `EventStore` has no subscribe API — so the phase hook is the first observer.
- `evals/snapshots.py::create_eval_worktree` places a worktree at
  `<project_root.parent>/<project_root.name>-eval-worktrees/<id>/run-<8hex>/` — a **sibling** of
  `project_root`, outside `.worktrees/`. **Verified.**
  **[S5]** It uses `git worktree add --detach`, so it creates **no ref at all**. A cell has no
  branch and nothing it could enqueue. The four worktree reapers
  (`git_ops.py::prune_stale_merge_worktrees`, `::reap_interactive_worktrees`,
  `harness.py::_reap_orphan_worktrees`, `::_run_interactive_worktree_reaper_pass`) all filter on
  the worktree's parent being `worktree_base` (`GitConfig.worktree_dir`, default `.worktrees`),
  so the eval root is already structurally invisible to them and **no exclusion needs adding**.
- `EvalMetrics` already carries `terminal_kind` (task 4760), `cap_tainted`, `role_under_test`,
  `cost_source`; `EvalResult` is persisted by `save_result` as
  `<task>__<config>__<run_id>.json`. Both are plain dataclasses with every field defaulted, and
  every read-back site whitelists via `__dataclass_fields__`, so additive fields
  (`shadow_cell_id`, `reference_kind`) are safe. **Verified.**
- **[S1]** Production's paired metrics are **not readable today**, and the two sources have
  different owners. `task_results` belongs to `orchestrator/run_store.py::RunStore`, whose only
  accessor is `get_task_cost` (an aggregate cost float — there is no outcome accessor). The
  *invocation ledger* is **`shared/src/shared/cost_store.py::CostStore`**'s `invocations` table
  — a separate class in a separate package that merely shares the `runs.db` **file** with
  `RunStore`/`EventStore` — and it exposes only window aggregates; per-task filtering is done
  today by callers hand-writing SQL (`harness.py::Harness._auto_eval_budget_used_24h`). Leaf α
  builds both accessors, and retires that hand-written site.
- The dispatch load gate is `scheduler.py::_phase_psi_gate` over `shared.psi`. **Verified** —
  noting `saturated(cfg)` is a **method on the frozen `PsiSample` dataclass**, not a module-level
  function, and returns `False` whenever `read_ok` is `False` (a deliberate fail-open).
- A usage-cap hit is the **boolean return** of
  `shared/src/shared/usage_gate.py::UsageGate.detect_cap_hit` — not an exception, and not a field
  on a result. `SessionBudgetExhausted` is a different mechanism (local session budget) and must
  not be conflated with it. `evals/runner.py::_build_eval_usage_gate` returns `None` fail-open.
  **Verified.** (`orchestrator/usage_gate.py` is a re-export shim; cite the `shared` path.)
- The EXECUTE phase already re-invokes the implementer while `artifacts.get_pending_steps()` is
  non-empty, bounded by `config.max_execute_iterations` (`workflow.py::_execute_iterations`,
  whose cap check subtracts `metrics.progress_resume_total` — a scaled bound must too); the brief
  is assembled by `briefing.py::build_implementer_prompt` from the plan's `pending`/`done` steps
  and today ends "Execute the next pending steps in TDD order … Stop at a logical boundary";
  `judge_after_each_iteration` exists; `EvalConfig` is a plain dataclass that
  `build_eval_orch_config` maps onto per-role config; `get_config_by_name` is a linear scan
  returning `None` on a miss. A one-step variant is therefore a brief branch plus bound scaling,
  not a workflow change. **Verified.** No prior design or task for step-wise execution exists in
  plans, docs, briefs, tasks or memory (searched 2026-09-10).
  **[S3]** But the iteration log's `steps_completed` is a **list**, computed as a set difference
  of before/after `done` step ids — zero, one or many per iteration. "Exactly one step per
  invocation" is what leaf ν *delivers*, never a property to assert of today's mechanism.
- **[S6]** **Sandboxing does not reach eval invocations.** `evals/runner.py`, `evals/compare.py`
  and `evals/judge.py` all call `agents/invoke.py::invoke_agent` **without** `sandbox_modules`,
  and the entire wrap path inside `_invoke_claude_with_sandbox` is gated on that argument being
  non-`None`; `EVAL_PROFILE` carries no sandbox key. Landlock wrapping for shadow implementer
  legs is plumbing leaf δ must build, not a capability to inherit.
- **[S2]** **A new config block is not green-tier by imitation.**
  `OrchestratorConfig.auto_eval_redo_budget_usd` — the budget pattern this PRD copies — is **not**
  in `config.py::RELOADABLE_FIELDS`; it is restart-tier. Hot reload requires an explicit
  `_submodel_leaf_paths('shadow_eval', ShadowEvalConfig)` registration, which leaf α does. (A new
  field on an *already-registered* submodel needs no further edit.)
- **[S7]** **The candidate-slate tests pin wiring, not values.**
  `test_eval_candidate_bundles.py` and `test_eval_codex_pi_bundles.py` assert against the
  constants themselves (`MINIMAX_MODEL`, `GLM_MODEL`, `CODEX_RUST_MODEL`, `PI_CONTROL_MODEL`) and
  check prices only for being positive, so changing a model id's *value* leaves both suites
  green. A placeholder constant would **not** be rejected. Leaf γ adds the literal pin that makes
  the slate's values enforceable.
- `EventType` has no registry and no full-set-pinning test, so adding a member is free — and
  unbacked by any collision check. A new closed vocabulary must carry its own uniqueness
  assertion. **Verified.**
- `orchestrator/cli.py::main` is a **click** group whose every existing `eval*` command is a flat
  sibling; there is no nested sub-group anywhere, and nothing pins the command set. An
  `eval-shadow` group is a new pattern that breaks nothing. **Verified.**
- The harness's `_maybe_auto_eval` sibling-task redo hook has fired **0 times ever**
  (`plans/author-declared-complexity-prd.md` §Out of scope) and files real tasks; it is
  **not** reused (decision 3).
- Isolation is **not** in place today: eval cells write into live fused-memory,
  escalations and the task DB because `run_architect_eval` leaves
  `strict_mcp_config=False` (task **4757**, pending, high) and eval-lane escalations reach
  the L2 queue (task **3096**, pending). This PRD's dispatching leaves **depend on both**.

## Sketch of approach

A `ShadowCoordinator` lives in each orchestrator process. It watches the event stream the
harness already emits, decides — deterministically, per sampled task and candidate — which
**cells** to open, runs each cell through the existing eval runners against a **live
fixture** built from the production task, and **settles** each cell when production's own
outcome for that task becomes known. Cells are rows in a `shadow_cells` table; results are
`EvalResult` JSONs; the cell's throwaway worktree is **detached and carries no ref at all**,
so a cell has no branch; nothing about a cell is a task, an escalation, a merge request or a
memory write.

### The shapes

| Shape | Trigger | Candidate runs… | Shared with production | Primary outcome (paired vs production) |
|---|---|---|---|---|
| `implementer` | the PLAN → working-phase edge on the production task (`shadow_open_policy.py::phase_edges`) | the implementer, on production's plan.json, at `branch_base_sha` | plan, base | `tests_pass`, `review_blocking_issues`, `iterations`, `cost_usd` to terminal |
| `architect` | `phase_enter(PLAN)` | the architect, live, plan-only | base, briefing | `terminal_kind` split, `plan_quality` (judge, secondary) |
| `architect-consequence` | as `architect`, then on the candidate plan | leg 1: candidate architect; leg 2: the **incumbent** implementer on the candidate's plan | base, implementer | leg-2 `tests_pass`, `review_blocking_issues`, `iterations`, `cost_usd`; judge secondary |
| `end-to-end` | `phase_enter(PLAN)` | candidate architect **and** candidate implementer | base | as `implementer`, plus $/done |
| `steward` | production's steward handing one L0 to its agent, after every guard | the steward under the **other** `steward_session_mode` arm, on the same L0, at production's worktree HEAD | L0, task, base, briefing builders | paired cost per L0, action agreement; see §Steward shape (task 5820) |

`architect-consequence` is the instrument for Leo's hypothesis: same task, same base, same
implementer; only the plan differs.

**Amended 2026-12-19 (task 14534).** Leg 2 is opened for every architect that plans, whatever
its cost basis, and its row carries the incumbent implementer's basis (decision 16).

**Amended 2026-11-25 (Leo, task 5388). The implementer trigger is an edge, not the first
`phase_exit(PLAN)`.** The workflow reports every raw state-machine move to the coordinator as
`notify_transition(task_id, prev, new)` and applies no shadow policy. The coordinator's pure
`shadow_open_policy.py::phase_edges(prev, new)` turns a move into phase edges, and `SHAPE_TRIGGERS`
stays the one map from an edge to a shape. Two moves are therefore not exits of PLAN:
- the task-start PLAN → PLAN self-move, which re-enters PLAN, so the raw first
  `phase_exit(PLAN)` opens nothing;
- a move from PLAN to a state that is not work (blocked, cancelled, escalated, done).

The implementer cell opens when PLAN hands off to EXECUTE. That is the point where production's
plan.json exists, on the architect path, the initial-plan path, the simple-task fall-through and
resume alike. A second PLAN → EXECUTE for the same task, as a resume makes, opens no second cell:
the `already_open` gate refuses it.
The coordinator reads production's plan.json inside the workflow's own `notify_transition` call
at that PLAN → EXECUTE edge, before the workflow yields, and hands that snapshot to the cell. So
nothing production writes to plan.json afterwards (a re-stamp, an amended step) reaches the
candidate (task 13285).

**Harness variant axis (decision 14).** A candidate name may carry a harness variant,
`<config>@<variant>` with `variant ∈ {whole-plan, one-step}` (`whole-plan` is today's
brief and the default). Under `one-step` the implementer brief instructs the agent to
complete **exactly the next pending step**, commit, call `mark_step_done`, and stop; the
EXECUTE loop's iteration cap and the per-invocation turn/budget ceilings scale to the plan.
Listing `glm-5.4-endpoint`, `glm-5.4-endpoint@one-step` and `claude-sonnet-max@one-step` in
`shadow_eval.candidates` yields, per sampled task, a within-task set of production plus
three cells, so the report reads model × variant as paired deltas. `architect` alone stays cheap and answers the decline
question. `end-to-end` is the live confirm stage, opened only for a survivor candidate.

### Life of a cell

`sampled → opened → running → awaiting_reference → settled | cap_excluded | expired | failed`

1. **Sample.** On the trigger event, the block decision `should_open(task, shape)` hashes
   `(task_id, seed)` against `sample_rate`: one draw per task (decision 8). It then checks,
   once for the block, the pause, the base sha, isolation, the daily USD cap and the host
   `saturated()` gate. Each candidate of the shape is an arm of the block; only the
   candidate's own facts (a resolvable name, its key presence, a credits-exhausted hold)
   drop one arm. The task's stratum (`task_sampler.py::classify_kind / classify_path /
   repo_of_project`) is recorded on each cell for the report. Every negative decision is a
   `shadow_cell_skipped` event with a reason, one per candidate (INV-11).
2. **Open.** Write the `shadow_cells` row, build the live fixture, create the detached eval
   worktree at `branch_base_sha` via `snapshots.py::create_eval_worktree`, passing
   `task_id=f"shadow_{task}_{cell_id}"` — already the fixture `id` of contract C3, so the
   helper is reused byte-unchanged and the cell's path is recorded in `worktree_path`.
3. **Run.** Dispatch through the existing runner for the shape, under the shadow
   invocation profile: `EVAL_PROFILE` + `strict_mcp_config=True` + null-routed memory +
   the landlock sandbox for implementer legs. A cap is waited out as production waits it
   out, through the harness's own gate (decision 6, amended 2026-11-25). The cell ends
   `cap_excluded` only when that wait's sanity bound is spent (reason `usage_cap`), a
   provider refuses it on a limit no detector classifies yet (reason `provider_limit`), or a
   workflow cell spends its active-time budget (reason `stuck`, decision 6).
4. **Await reference.** On `merge_finalized(state=done)` for `task/<task_id>`, the
   reference is `merge_sha` against `branch_base_sha`. The cell settles with
   `reference_kind=none` only when the task's live record reaches `cancelled`. A
   production run that ends blocked or cancelled settles nothing: a drain or hard cancel at
   shutdown, or a block later unblocked. Such a task is routinely re-dispatched and lands;
   of 666 cancelled runs counted for task 5388's plan amendment, 631 were shutdown cancels.
   A train landing is a landing too (task 7995): a coalesced or declared train member named in
   `train_merged.member_task_ids` under `merge_commit_sha`, or an attributed solo passer
   (`verdict` `attributed`, `merge_sha`), read by
   `event_store.py::EventStore.latest_train_landing`. It has no live notice, so the
   `settle_observed` sweep or the completion catch-up settles it; the newest landing wins.
   A cell whose task neither lands nor is cancelled expires at `settle_deadline`.
5. **Settle.** Score per shape (contract C4), write `settled_at`, save the `EvalResult`,
   emit `shadow_cell_settled`. A cell whose production task has no terminal event by
   `settle_deadline` settles as `expired` — never left open (INV-7).

### Steward shape (task 5820)

The four shapes above compare models on a task's code. The steward shape compares the two
`steward_session_mode` arms, `fresh_per_l0` and `resume` (task 5819), on the same L0, to inform
Leo's ruling on that knob. This section is the rationale home that `shadow_steward.py`,
`evals/steward_shadow.py` and `evals/steward_shadow_runner.py` point at.

- **One cell per L0.** `shadow_cells` gains a nullable `escalation_id`. The old unique index on
  `(project_id, task_id, shape, candidate)` allowed one cell per task per candidate. A RunStore
  migration replaces it with `idx_shadow_cells_one_per_key` on
  `(project_id, task_id, shape, candidate, coalesce(escalation_id, ''))`. It is created in a
  migration because the fresh DDL runs before migrations. A phase cell carries no escalation
  key. A steward cell always carries one.
- **The subject axis.** `ShadowShape.subject` is `PHASE` for the four code shapes and `L0` for
  `steward`. That one axis decides:
  - which reference kinds a cell may settle on. An L0 cell settles on `l0_resolved`,
    `l0_dismissed`, `l0_escalated` or `l0_abandoned`, each naming a `StewardAction`;
  - whether a cell carries an escalation key;
  - how it settles: on a landing, or on the L0's conclusion;
  - where its incumbent comes from: the static model map, or production's mode at open;
  - whether the cost-ratio storm guard sees it.
- **Role.** The arm's `EvalConfig` carries `RoleUnderTest.STEWARD`, and
  `shadow_eval._ADMITTED_ROLES` admits exactly that role for the shape. The candidate is named
  by its arm. Its model, effort and turn cap are what `resolve_route` gives production's steward
  for the task, so a `model_overrides` pin and a policy rule's `max_turns` are honoured. They are
  resolved once, when the cell opens, from `roles.py::STEWARD_ROUTE_DEFAULTS` through
  `routing_dispatch.py::route_inputs_for`, and the turn cap rides on the candidate as
  `EvalConfig.max_turns`.
- **Trigger.** `TaskSteward._handle_escalation` calls `notify_steward_l0` after every guard,
  just before production hands the L0 to its agent. The hook carries production's pending
  escalations for the task. Production reads them once per handling and briefs its first
  dispatch from that same list; a production cap-retry rebuild re-reads the live queue. The
  shadow arm is briefed on the captured list at every dispatch (task 13647). The cell's base
  is production's worktree HEAD, read as the trigger's first await. The candidate arm is the
  opposite of production's mode at that moment.
- **Lineage.** A lineage is one production `TaskSteward` instance, identified by an id minted
  per instance. `StewardShadowRunner` gives each lineage one eval worktree, reseeded to each
  cell's base, because the resume arm needs a stable cwd. The runner also holds the arm's
  carried memory: the session id and reported total for `resume`, and the handled-L0 digest a
  `fresh_per_l0` arm is briefed with. A per-lineage lock serialises its cells, in order. The
  steward's `stop` ends the lineage, but never drops a cell already queued on it: the lineage,
  its carried memory and its worktree live until its last queued cell releases, so a give-up
  production handles just before it stops is still measured. A lineage ended before its first
  cell reaches the runner is remembered as ended (a bounded set of ids), so that cell runs once
  and its worktree goes at release. Lineage directories left by an earlier process are
  reclaimed at start.
- **Recording escalation MCP.** The shadow arm's only MCP server is a per-invocation stdio
  server named `escalation` (`mcp/escalation_recorder.py`). It mirrors the live tool schemas.
  It appends every write call to `<meta root>/steward-shadow/<cell_id>/calls.jsonl` under the
  lineage worktree's meta root, which the sandbox write set grants and cell release removes.
  It answers reads from a snapshot of the L0 and that pending list: `get_escalation` answers
  any of those records, and the list reads honour `task_id` and `level`. Nothing the arm files
  reaches the live queue. A client reaching the recorder's tool table leaves a `served` marker
  beside `calls.jsonl`. The marker is cleared before each CLI attempt, because a cap retry or a
  fresh fallback starts a new recorder. `run_steward_l0` fails a cell whose final attempt's
  recorder never served (`runner_raised:RecorderNeverServed`, naming how the agent ended) rather than recording its silence as action `none`,
  which the report counts as a give-up (task 13650). The isolation probe has a steward leg.
  That leg is forced sandboxed whenever the shadow config enables a sandbox, although
  production's steward is unsandboxed.
- **Settle.** A steward cell settles on production's conclusion for the L0, never on a
  landing. `shadow_steward.py::production_reference` classifies the published
  `StewardOutcome` where it says more than the escalation record does:
  - a re-escalation, a spent budget or a wip-less interruption is `l0_escalated`;
  - a wip-gated interruption is `l0_abandoned`;
  - otherwise the record decides, by its level first. A record raised off L0 in place is
    `l0_escalated` whatever its status: `queue.park` is the only writer that does that, and the
    level survives a human's later resolve;
  - only then does the record's status decide.

  A conclusion can arrive before its cell is awaiting, so it waits in an in-process
  `StewardConclusions` stash holding the published `StewardOutcome`. `notify_steward_concluded`
  records it synchronously. Every settle path reads production's record first and the stash
  second, because production dismisses the L0 and publishes in one synchronous step
  (`steward.py::TaskSteward._auto_escalate_to_human`, `::_give_up_with_wip`). An entry is
  dropped when its cell settles, fails or is cap-excluded. A lineage end drops only entries
  whose escalation has no live (held or awaiting) steward cell. Residual: an L0 whose cell is
  not yet inserted when its lineage ends settles from the record alone. The hook fires before
  production's agent runs, so the open has normally landed by then.
- **Storm guards.** Steward cells are excluded from the cost-ratio guard. That guard divides by
  production's whole-task invocation cost, which is the wrong denominator for one L0. Steward
  cells still count toward the daily budget and failure-streak guards.
- **Report.** `orchestrator eval-shadow report --shape steward`
  (`evals/steward_shadow_report.py`) prints one line per (candidate arm, incumbent mode). A pair
  is a settled cell whose result loads and whose L0 has at least one production steward
  `invocation_end` row, summed across production's handlings. The line reports:
  - the paired cost delta with a bootstrap CI;
  - per-arm turns, duration, budget kills and fresh fallbacks;
  - shadow verify passes;
  - action agreement, with a disagreement listing;
  - per-task spend and give-ups. An arm gave up on an L0 when it neither resolved nor dismissed
    it itself (action `escalate` or `none`); one definition serves both arms.

  Its preamble names the pair's known confounds beyond session mode: the shadow arm runs under
  null memory, against the recording escalation stub, and in a whole-worktree sandbox. Its
  escalation reads answer from production's pending list as captured when production began
  the L0, so it sees only this task's records, no archived records and no later filings.
  Production's live history read includes the archive, and its unfiltered
  `get_pending_escalations` answers every pending escalation in the project. Production caps
  each invocation at `budgets.steward` clamped by what remains of its steward lifetime budget,
  while the shadow arm is capped at `budgets.steward` alone, with no lifetime budget.
- **Activation.** The shape ships disabled, like every shape. Enabling it stays behind Leo's
  campaign gate, task 5393.

### Production's conditions (task 11768)

A workflow cell (implementer, consequence leg 2, end-to-end) runs under the conditions
production resolves, so a difference between the arms is the model's, not the harness's.
`evals/shadow_invocation.py::build_shadow_orch_config` builds the corpus eval config and then
puts back, from the base config, what the corpus profile pins differently:

- **The reviewer seat** is production's resolved one: its model, backend, effort and budget.
- **The loop limits** are production's: `max_review_cycles` and `max_execute_iterations` are
  read from the base, and `max_verify_attempts` and `max_amendment_rounds` were already
  inherited from it.
- **The debugger** gets production's budget and effort, and keeps the candidate's model and
  backend.
- **No policy rule sets the implementer's model or effort**, nor the architect's in an
  end-to-end cell. The corpus routing already clears every rule's model. Before any rule that
  could match a role under test and sets an effort, a copy of it narrowed to that role, with
  its effort and model cleared, takes the first match. The role keeps the rule's id, budget
  and turn headroom.
- **The review cap ends BLOCKED without an escalation queue.** A cell has no queue, so
  `workflow.py::_amend_or_block_at_review_cap` amends the blockers and then blocks once the
  amendment allowance is spent. A blocker amendment that overwrote the plan used to return
  `escalated`, which a queueless run re-entered at once; it now blocks too, so every
  queueless review-cap end is deterministic. An in-scope suggestion amendment that
  overwrote the plan blocks the same way when there is no queue.
- **The final check is production's scoped task verify** over the modules the cell's diff
  touches, at the cell's final tip (`shadow_invocation.py::ScopedFinalGate`), not the
  corpus fixture's commands (C4). An infrastructure failure there is retried within
  production's `verify_infra_retry_*` window, as the workflow's own verify is. A cell a
  limit ended (`evals/outcome.py::EXCLUDED_OUTCOMES`) is never scored, so its final check
  is not run and its gates stay unmeasured.

Kept different from production on purpose, and the same for every arm, the control
included: the judge runs after each iteration, and memory and escalation tools are off
(decision 9).

### Production's landed tests (task 11772) — pre-registered 2026-12-13

This procedure was fixed on 2026-12-13, before any result existed. The code points here for
every parameter below; a change to one is a change to this section first.

Leo's ruling, 2026-11-25: "Yes" to running production's landed tests against each
candidate's code. His reasoning, stated ahead of any results:

> "If the tests are to a specified interface, then they should be reasonably portable across
> implementations. If they're intrusive, then they almost certainly won't be. I'm inclined to
> say now, ahead of any results, that it's permissible for a blinded LLM to fix up the tests so
> that their spirit is preserved but their details are aligned with the details of the
> implementation being tested, if necessary."

The procedure, as the task states it:

1. **Population.** Sampled tasks whose production run landed (merge_finalized done, or a train
   landing). For each arm with a finished cell, the control included, take the test files
   production's landed change added or modified.

   *Amended 2026-12-13 (task 7995), before any result for the class existed: until that task
   no cell settled on a train landing.* Named rule `train_union_reference`: a landed cell is
   skipped, and counted under that reason, when its `reference_sha` is the merge of a train
   landing that names other tasks: a coalesced or declared train member, the tip included,
   whether the tip settled through `merge_finalized` or `train_merged`. That merge's
   first-parent diff, which `evals/landed_test_trees.py::landed_test_files` reads, is the whole
   train's change, so it would carry co-members' tests no arm implemented. An attributed solo
   passer's `merge_sha` is its own landing and stays in. The read is
   `orchestrator/src/orchestrator/event_store.py::EventStore.latest_train_landing`
   (`TrainLanding.spans_other_tasks`).
2. **Step one, unmodified.** Put those test files into a copy of the arm's final tree,
   replacing the arm's own versions of the same files, and run them once. Per test: pass, fail,
   or cannot run (collection, import or signature error).
3. **Step two, adapted**, only for tests that cannot run or that fail. A blinded adapter (an LLM
   that sees the production tests and the arm's code, with no model name, candidate name or
   review artifact) may change HOW a test reaches the code: imports, names, call signatures,
   fixtures and setup. It may NOT change WHAT a test asserts: expected values, the behaviour
   checked, or the cases covered. It must output, per test, one of: adapted (with the exact
   edit and why), not portable (the test reaches an internal that this implementation does not
   have; say which), or left as is (the failure is a real behavioural difference).
4. **No iterating to green.** The adapter may re-run to clear collection, import and signature
   errors only. Once a test runs, its result stands; the adapter never edits a test in response
   to an assertion failure.
5. **The same treatment for every arm.** The control goes through exactly the same two steps,
   by the same adapter, blind. Production's tests were written beside an opus implementation,
   so they are likely to fit the opus control and the Fable arms more closely than other
   families; unmodified and adapted results are reported separately so that effect is visible.
6. **Audit.** A second blinded reader from another model family (gpt-6.2-sol through codex on
   the ChatGPT login, never the API key) checks a sample of adapted tests against the originals
   and marks any whose assertion was weakened. The weakened share is reported; above a stated
   share the adapted column is reported as unreliable.
7. **Sanity.** Adapted tests must still fail on the base commit wherever the originals did; a
   test that passes on the base commit after adaptation has been hollowed out and is discarded
   and counted.
8. **Report**, per arm against the control on the same tasks: share of production's tests
   passing unmodified; share passing after adaptation; share not portable; share failing as a
   real behavioural difference. Not portable is never counted as a failure.

**Pilot first.** Before running it on the whole campaign, steps 1 to 8 run on the first 10
landed sampled tasks, reporting how many production tests ran unmodified per arm, how many
needed adaptation, how many were not portable, and the audit's weakened share. Leo decides
from the pilot whether the check is worth running on everything.

The parameters the task left open, fixed here:

- **Population.** Implementer-shape cells (the shape the control runs in) settled with
  `reference_kind=landed` and a kept `tip_sha`. A task's landed change is the first-parent diff
  `reference_sha^1..reference_sha`: every task, train members included, lands as its own
  `Merge task/<id> into main` commit. "First N landed tasks" means tasks ordered by their
  earliest landed cell's `settled_at`. The pilot is literally the first 10 such tasks; a task
  whose landed change carries no test file still counts as one of them and is reported as
  such. A task whose base commit fails to provision also counts: it is reported by id and
  makes the report incomplete. It writes no record, so the next run checks it again. Cells
  with no kept tip or no result path are counted, never dropped.
- **Test files.** Files the landed change added or modified that sit under a `tests` or `test`
  directory, or are named `conftest.py`, `test_*.py` or `*_test.py`, are overlaid, replacing
  the arm's versions. Tests are the pytest functions in the `test_*.py` and `*_test.py` files:
  module-level `test_*` functions and `test_*` methods of `Test*` classes; a function's
  parametrizations count as one test. Non-Python test files are counted as unsupported: this
  check runs pytest only.
- **Outcomes.** Pass. Cannot run: a junit error (collection or setup), a skip, an unreported
  id, an `ImportError`/`ModuleNotFoundError` raised in the test, or a `TypeError` from Python
  call binding (a missing or unexpected argument, a wrong positional count, multiple values for
  one argument). Fail: everything else, split into assertion failures (`AssertionError`, a
  rewritten `assert`, pytest's `Failed:`) and other errors. A **harness gap** is a test skipped
  both on the base commit and in the arm's unmodified run: it never started, for a reason
  outside the code, so no edit to how it reaches the code can start it. It is never offered to
  the adapter and is counted apart, outside every share. An unreported id is never a harness
  gap: the node-id runner reports each test of a file that fails to collect (a module-scope
  import of a renamed name, the case the adapter exists for) as an unreported id with no detail
  (measured 2026-12-13). A test the project's pytest `addopts` deselect (`large`, `host`)
  therefore stays "cannot run" and is offered, though no edit can start it; clearing the marker
  filter instead would run `host` tests, which touch the deployed machine. *(Amended
  2026-12-13, before any result existed, on review.)*
- **Adapter.** A Claude opus agent at effort high, in a blinded copy of the arm's tree: the
  tree is exported into an opaque directory and re-initialised as a fresh one-commit repo with
  a neutral author and message. It has read-only tools and no MCP, and is never told the
  model, candidate, cell or any review artifact. Round 1 offers tests that cannot run or failed
  with a non-assertion error, never a harness gap. An assertion failure is never offered ("the
  adapter never edits a test in response to an assertion failure"). Later rounds, at most 3
  rounds in all, offer only tests still unable to run. A test's first run that is not "cannot
  run" freezes its result. Each round shows the offered tests' files and every other Python file
  the landed change overlaid (`conftest.py`, helpers), and the adapter may edit any of them:
  "fixtures and setup" often live there. *(Amended 2026-12-13, before any result existed, on
  review: the first version offered the test files alone.)*
- **Blinding.** What each reader is handed is blinded: no request carries the model, candidate
  or cell, and the adapter's working directory is a blinded tree. The filesystem is not
  confined. The adapter's read-only tools accept absolute paths, and the OS sandbox confines
  writes only. Its tree sits under `<project_root>-eval-worktrees/landed-tests/`, beside that
  root's `agent-transcripts/` and eval fixture worktrees, which can name candidates. codex loads
  the MCP servers in `~/.codex/config.toml`.
  Neither reader is told to look outside its directory. *(Stated 2026-12-13 on review, before
  any result: the first version called the blinding structural, which overstated it.)*
- **Sanity.** Every task's original production tests also run once on the base commit. Each
  adapted test runs on the base again with every file as it stood when the test was re-run in
  the arm. An adapted test that passes on the base where the original did not pass is hollowed:
  discarded and counted.
- **Audit.** gpt-6.2-sol on codex under the ChatGPT login: the codex child's `OPENAI_API_KEY`,
  `CODEX_API_KEY` and `CODEX_ACCESS_TOKEN` are stripped. It is blinded the same way. It audits
  a stable 50% hash sample of adapted tests (sha256 of task id, cell id and test id), so a
  later, wider run re-uses every pilot audit. Each audited test is shown with its own file and
  every support file the adapter changed by its round, original beside adapted. Weakened tests
  are rejected. When more than 10% of measured audits are weakened the adapted column is
  reported UNRELIABLE; an adapted column with no measured audit is UNAUDITED. An unmeasured
  audit is never read as clean.
- **Report.** Per arm against the control (`shadow_eval.consequence_implementer`, the
  incumbent implementer control, unless `--control` names another), on the tasks both have
  records for: shares of production's tests, harness gaps excluded, passing unmodified, passing after adaptation
  (unmodified plus accepted adaptations, with the adaptation-only share beside it), not
  portable, and behavioural failure. Still-cannot-run, hollowed, weakened and
  adapter-unmeasured tests are counted apart, as are harness gaps, beside the count of tests that already pass on
  the base. Not portable is never a failure. Pilot figures per arm: tests that ran unmodified,
  tests the adapter adapted, tests not portable, and the audit's weakened share.
- **Records.** Each arm's record is stored beside its cell's result as
  `<result stem>.landed-tests.json`. A run is resumable: an arm whose record is complete is
  skipped unless forced. A record that is unmeasured (its tree failed to provision), holds a
  test the adapter left unmeasured, or cannot be read is checked again on the next run, as a
  missing one is, so a transient failure is never sticky. The audit fills only missing or
  unmeasured marks.

### Blind side-by-side judging (task 11771) — pre-registered 2026-12-15

This procedure was fixed on 2026-12-15, before any code or result existed. The code points here
for every parameter below; a change to one is a change to this section first.

Leo's ruling, 2026-11-25: blind side-by-side judging of each candidate's change against the
control's, by opus and by "GPT Sol 6.2 as the other judge". Two judges from two model families
are asked the same question, so a family's bias toward its own kind shows as a gap between them.

- **Population.** Implementer-shape cells (the shape the control runs in) whose run finished:
  state `awaiting_reference`, `settled` or `expired`. A `cap_excluded` or `failed` run did not
  finish, and is not judged. Each judged cell must have a kept `tip_sha`, a `result_path`, the
  kept diff (`<result stem>.diff`, task 11768) and the kept fixture (`<result stem>.fixture.json`,
  kept from this task on). Each candidate cell pairs with the control's cell on the same task.
  The control is `shadow_eval.control` unless `--control` names another. A cell lacking any of
  these, or whose task has no such control cell, is counted under a named skip reason
  (`no_control`, `no_tip`, `no_result_path`, `inputs_missing`), never dropped. "First N tasks"
  are ordered by the control cell's `run_ended_at`, then task id.
- **Inputs.** The task text (the fixture's `task_definition` title, description and details)
  and production's plan come from the control cell's kept fixture, with the plan's `task_id`
  dropped. The two diffs are the kept ones. A cell is never re-run.
- **Blinding.** The judge sees only an `evals/judge.py::PairwiseCase`: task text, plan, diff A
  and diff B. No request type has a field for a model, candidate, cell, cost, timing or review
  artifact. Every text goes through `judge.py::strip_metadata` with the generic model-family
  pattern, plus every registered EvalConfig name and model (`configs.py::registered_configs`)
  and both cells' candidate, `configured_model` and `served_model`. The candidate is A when
  `int(sha256(task_id NUL candidate NUL judge))` is even, otherwise B. What each judge is handed
  is blinded; the filesystem is not confined. codex loads the MCP servers in
  `~/.codex/config.toml`, and Claude runs with its tools disallowed. Neither judge is told to
  look outside its prompt.
- **Judges.** (1) opus at effort xhigh on the claude backend (the Anthropic pool), with no
  tools, no MCP and no setting sources, answering through `JUDGE_SCHEMA`. (2) gpt-6.2-sol at
  effort xhigh through codex on the ChatGPT login: `OPENAI_API_KEY`, `CODEX_API_KEY` and
  `CODEX_ACCESS_TOKEN` are stripped from the codex child, and it runs in a fresh empty git
  repo. Never the API key. Each has a $5 budget per call. The brief asks which change better
  does the task, judged against `docs/code-quality.md`, which is rendered into the system
  prompt by `agents/code_quality.py::guidance`, citing heuristics by name. The answer is a
  winner (A, B or tie), a confidence in 0..1, and the reasons. Each judge's verdict is
  recorded separately. An unmeasured verdict is never a tie.
- **Swap check.** A stable 25% sha256 sample of (task_id, candidate) pairs is re-judged by EACH
  judge in the opposite order. The sample is shared, so both judges' flip rates are measured on
  the same pairs. A **flip** is the two verdicts naming opposite winners. A tie against a winner
  is a **shift**, counted apart. A judge whose flips exceed 10% of its measured swap checks is
  reported UNRELIABLE. A judge with verdicts but no measured swap check is UNCHECKED. Its
  figures stay visible but tagged, never silently used. The control-against-itself variant is
  not built: shadow_cells' unique key allows one control cell per task and shape, so two
  control diffs never exist.
- **Report.** Per candidate against the control, side by side per judge: wins, losses, ties and
  unmeasured, and a win rate (the mean per-task score: win 1, tie ½, loss 0) with a 95%
  percentile-bootstrap interval over tasks (`evals/paired_stats.py::bootstrap_mean_ci`). Also
  the opus-minus-sol win-rate gap (where a family bias shows), the agreement rate over
  comparisons both judges measured, and the same table restricted to pairs where both cells'
  C4 verdict was usable. No decision rule (Leo's ruling): the report informs his decision and
  makes none.
- **Records.** Each pair's record is stored beside the candidate's result as
  `<candidate result stem>.judgements.json`. A measured verdict is kept. An unmeasured verdict
  or a missing swap check is judged again by the next run. A record naming another control
  cell is replaced. `--force` re-judges everything.

## Resolved design decisions

1. **(Leo) Live paired shadow replaces the frozen corpus as the capability instrument.**
   `evals/tasks/` is retained only as the instrument regression corpus for the runner's own
   tests; `evals/tasks_hard_v2/` is retired as capability evidence. Eval-revival decision 1
   ("fixed target") is amended by the companion task in Phase 4.
2. **(Leo) Four shapes in scope:** `implementer`, `architect`, `architect-consequence`,
   `end-to-end`. `end-to-end` opens only when `shadow_eval.end_to_end_candidates` names
   the candidate — it is the confirm stage, not a screen.
3. **(Leo) Cells are not tasks.** They live in `shadow_cells` (runs.db, owned by
   `run_store.py`) plus `EvalResult` JSONs; they carry no task id of their own, never
   enter the curator, the merge queue, the orphan reapers or the dashboards' task views.
   The `auto_eval` sibling-task path is not reused.
4. **Reference and settle rule.** The reference is production's landed diff. If
   production does not land, the cell is scored on what does not need a reference
   (verify gates, review outcome, plan structure, `terminal_kind`) and tagged
   `reference_kind=none`; it is never scored as a pass or a fail by default.

   *Amended 2026-12-13 (task 7995).*
   (a) A run's `CANCELLED`/`BLOCKED` is not the task's end (Life of a cell, step 4: 631 of
   666 cancelled runs were shutdown cancels), so only a cancelled task record settles `none`.
   (b) Reference validity for the paired lines: no landing class is excluded, including a
   landing on another base or after a re-plan. The pairing reads only that production landed
   (`evals/shadow_report.py::_PRODUCTION_USABLE_ON_A_PAIR`), never the landed diff. Such a
   landing is production's actual outcome as decision 5 defines it, and holding the plan and
   base fixed is the incumbent control's job (Leo's 2026-11-25 ruling in decision 12).
   (c) The one consumer that reads the reference diff, the landed-test check, excludes a
   union-train reference by the named rule `train_union_reference` (§"Production's landed
   tests (task 11772)", item 1).
   (d) Measured sizes (Open question 4): of the 1,030 implementer entries of
   2026-10-18..2026-11-17, 23.2% landed after a blocked or cancelled run, 22.8% after a
   re-plan and 12.8% through a union train; in 2026-11-06..2026-12-05 the shares are 27.8%,
   28.8% and 0%. Gate 5393 may rule a further named exclusion if a class is large.
5. **Pairing is within task.** Every report statistic is a paired difference
   (candidate cell minus production's own metrics for the same task, read through the two
   accessors leaf α builds — `RunStore.get_task_outcome` over `task_results` for the outcome
   and `CostStore.task_invocation_cost` over the `invocations` ledger for cost **[S1]**, never
   from logs and never from SQL hand-written elsewhere), with a bootstrap CI over pairs. Unpaired
   cells (production unreferenced *and* the shape needs a reference) are counted, not
   averaged in.
6. **Cap policy. Amended 2026-11-25 (Leo, task 5388).** A shadow cell waits on a cap and
   resumes, as production does. Nothing about it is scored as a model failure. The rules:
   - **Waiting, the default.** The cell's invocations go through the harness's own
     `UsageGate`, borrowed rather than copied, and through `invoke_with_cap_retry`.
     - A Claude-pool cap fails over to another account and resumes the capped session there.
     - A codex window cap sleeps until the window's reset, then re-runs fresh in the same
       worktree.
     - Evals still share the fleet pool and have no reserve (the 2026-08-30 ruling on task
       4741).
   - **`cap_excluded`, reason `usage_cap`,** only when the gate's cap-wait sanity bound
     (`shared/cli_invoke.py::DEFAULT_CAP_WAIT_SANITY_SECS`) is spent. The workflow states that
     fact on its terminal report (`cap_patience_spent`), and the eval outcome
     `cap_patience_spent` carries it to the cell.
   - **`cap_excluded`, reason `provider_limit`,** for an endpoint candidate's HTTP 429 or 402
     that no detector classifies yet (eval outcome `provider_limit`). This holds until tasks
     7530 and 7994 classify those limits.
   - **`cap_excluded`, reason `chatgpt_login_absent`,** for a codex cell whose run did not
     reach done while the ChatGPT login is absent (task 14423). The login was there when the
     arm opened and has gone since, or the cell was re-opened without it; a codex child runs
     on no other credential, so the run says nothing of the candidate. Every runner shape
     decides it by one rule,
     `orchestrator/src/orchestrator/evals/shadow_chatgpt_login.py::ended_without_chatgpt_login`:
     the implementer-family runners and the architect runner alike. Known limit: the rule reads
     the login again at run end rather than carrying the refusal the dispatch returned, so a
     login that changes during the run misjudges the cell. A cell that failed on its own
     merits is excluded when the login has gone by its end (a logout, or an `auth.json` read
     mid-rewrite), and a cell refused at dispatch is scored, and counts toward the failure
     streak, when the login was restored before its end.
   - **A non-pool backend never waits on the Claude pool.** codex, zcode, mimo and
     endpoint-routed claude take no Claude pool slot (`invoke_with_cap_retry`'s unleased
     slot). They neither park on, lease from nor sleep their own window behind a frozen
     Claude pool. A cell's Claude-backed roles, such as its judge, still wait for the pool,
     as production's do.
   - **Waiting is not a timeout (task 11768).** A workflow cell's only whole-run limit is an
     active-time stuck-catcher: `shadow_eval.stuck_active_hours` (24 by default) of active
     time, never shorter than `config.py::production_work_limit_secs`, the longest limit
     production applies to the same work, a module's own verify timeouts included. The
     config refuses a shorter limit when it loads, and the stuck-catcher refuses it again
     at use, once the modules are registered. Active time is wall time less the time the cell
     spends queued for a verify slot or parked on a usage limit (`shared/wait_ledger.py`);
     time spent running verify counts as active. A cell the stuck-catcher ends is
     `cap_excluded` with reason `stuck`, and is never scored. The plan-only architect cell
     (consequence leg 1) keeps its cap-wait-sized wall ceiling
     (`evals/shadow_architect_runner.py::_PLAN_ONLY_CELL_CEILING_MINUTES`) until task
     13613 gives it the stuck-catcher.
     **Amended 2026-12-19 (task 14534).** A wall-clock-only backend
     (`agents/invoke.py::WALL_CLOCK_ONLY_BACKENDS`: codex, gemini, pi, zcode, mimo) enforces
     no turn or budget cap, so it receives that ceiling as its watchdog's `timeout_seconds`
     (`evals/architect_eval.py::architect_invocation`). The cell's own clock waits that ceiling
     plus the backend's wind-down (`agents/invoke.py::WALL_CLOCK_WIND_DOWN_SECS`), so the
     backend's watchdog fires first and what the run spent is banked; the cell's clock is only a
     backstop for a watchdog that never returns. Either way the cell ends as the architect's
     `timeout`, candidate-attributable, never as a zero-output wedge. A claude architect's
     dispatch and clock are unchanged.

   A `cap_excluded` cell neither extends nor breaks a failure streak. Capped cells are not
   re-sampled.
7. **Load policy. Amended 2026-11-25 (Leo, task 11756).** When a task is sampled, every
   candidate runs on it. There are no cell slots: the whole slate opens at once. Leo's
   reason: an extra agent is a small load; the large part is the verify, and verify
   admission already manages that.
   - **The host gate, once per block.** A block opens only when `saturated()` is false,
     decided once for the block from one snapshot.
   - **No pre-emption, equal competition.** A cell never pre-empts a production
     dispatch, and its verify takes its turn in the same queue as production task
     verifies. Leo: "I'd like them to compete equally. The new host will at least verify
     the production tasks."
   - **A cell's config is production's,** derived by `model_copy` under three override
     layers: `evals/profile.py::EVAL_PROFILE`, `evals/runner.py::build_eval_orch_config`,
     and `evals/shadow_invocation.py::build_shadow_orch_config`'s `sandbox.enabled`.
     None of the three names an admission key, so
     `verify_admission_gate.py::gate_for`, keyed by the resolved slots dir, hands a cell
     production's gate.
   - **A cell verifies as a task.** `evals/shadow_invocation.py::SHADOW_PROFILE` gives a
     cell `verify.py::run_scoped_verification` with role `'task'`, not the `'background'`
     class.
   - **Cell verifies stay local-only.** `task_verify_dispatch.py::TaskVerifyDispatcher` is
     constructed only in `harness.py`, so no cell reaches the remote verify host.
8. **Sampling is one deterministic draw per task. Amended 2026-11-25 (Leo, task 11756).**
   - **The draw.** `shadow_open_policy.py::sample_point` is sha256 over `(task_id, seed)`,
     compared with `sample_rate`. It is the same in every process and on every
     re-dispatch, so a cut is reproducible and both projects' coordinators agree without
     coordination.
   - **What is not in the key.** Candidate, shape and stratum are not. The stratum is a
     recorded column for the report only, because it never stratified anything.
   - **A block per shape.** A sampled task opens a block of every candidate of each
     triggered shape.
   - **Block gates.** Shape disabled, paused, already open, sampled out, no base sha,
     isolation unavailable, daily budget and host saturated are decided once per
     (task, shape) and apply to every arm.
   - **Arm gates.** Only the per-candidate gates (unknown candidate, no credentials,
     credits exhausted) drop one arm, each with its own `shadow_cell_skipped` (INV-11).
   - **Consequence leg 2** inherits its leg 1's draw.
   - **The control arm.** `shadow_eval.control` names the incumbent control arm the report
     compares with (task 5392). It runs as an ordinary arm of every block.
   - **Incomplete blocks.** A `cap_excluded` arm still leaves a block incomplete
     (decision 6 stands).
9. **Isolation is a hard prerequisite, owned upstream.** Dispatching leaves depend on
   4757 (strict MCP + no live-store writes) and 3096 (eval-lane escalation containment).
   Until both land, the coordinator refuses to open cells and says so
   (`shadow_cell_skipped reason=isolation_unavailable`).
10. **Storm escape (INV-4).** The coordinator pauses itself and files exactly one
    escalation when: the daily USD cap trips, or `failed`+`expired` cells reach a streak of
    `shadow_eval.failure_streak_pause` (default 5), or the cell/production cost ratio for
    a candidate exceeds `shadow_eval.cost_ratio_ceiling` over the trailing window.

    **Amended 2026-12-17 (Leo's ruling at gate 5393, task 14422). What the daily USD cap
    counts.** It counts each storm-window cell's model spend on the plan basis: each role's
    recorded list dollars times the rate its purchase pays, plus credits times the plan's
    price per credit, with pay-as-you-go at 1.0
    (`orchestrator/src/orchestrator/evals/shadow_budget_pricing.py::price_window` over
    `orchestrator/src/orchestrator/evals/shadow_cell_pricing.py::price_spend`). The eval-only
    judge's spend is in: for a spend guard it is spend, while the C5 report leaves it out as
    an instrument cost. Merge-verify machine hours are out, because the field is a
    model-spend cap. A cell the plan basis cannot price counts at its recorded list dollars,
    never zero (INV-4): no price sheet, an unreadable sheet, an Unmeasured or Unpriced cell
    (a ChatGPT login with no measured capacity, a credit plan with no price), and a
    credit-plan cell then counts at its imputed `cost_usd`. Each fallback is named in a
    WARNING and in the `shadow_eval_storm` escalation's detail. The open gate and the storm
    guard read that one figure (`orchestrator/src/orchestrator/shadow_budget.py::BudgetSpend`).
    Abandoned attempts' spend (`abandoned_cost_usd`) stays outside it, as before.
11. **One home (INV-9).** The `shadow_cells` row is the authoritative record of a cell;
    the `EvalResult` JSON carries the row id and the report renders from rows. No cell
    fact is copied into task metadata, escalations or memory.
12. **Candidate slate refresh is folded in (Leo).** One leaf updates the endpoint and
    Codex model ids and prices in `evals/configs.py`. **Settled at decompose** (Leo, after a
    live market check on 2026-09-10) — these are authoritative constants, not placeholders:
    Codex arms `gpt-6-astra` ($10/$50 per 1M in/out; needs Codex CLI ≥ 0.153.0),
    `gpt-5.6-sol` ($4/$20) and `gpt-5.6-terra` ($2/$12); endpoint arms `glm-5.3`
    ($1.40/$4.40), `glm-5.3-flash` ($0.15/$0.50 **list** — the 50% promo expired
    2026-09-09 24:00 UTC+8 and aggregators still quote it) and `MiniMax-M3`
    ($0.30/$1.20 native, base `https://api.minimax.io/v1`). The March-dated
    `codex-gpt54*` / `gemini-*` entries are retired. **Access is a GLM Coding Plan** (Leo, 2026-09-11,
    `https://docs.z.ai/devpack/overview`), which settles the endpoint: a Coding Plan key works
    **only** via `https://api.z.ai/api/coding/paas/v4` (OpenAI protocol) or
    `https://api.z.ai/api/anthropic` (Anthropic protocol) — the general `/api/paas/v4` returns an
    **error** with a subscription key. γ keeps a startup probe, now asserting that endpoint
    answers rather than discovering which family does. A Coding Plan covers GLM-5.3 and
    GLM-5.3-Flash, so both slate entries run on one subscription. It is **credit-metered, not
    token-metered**, so the GLM entries in `CANDIDATE_ENDPOINT_PRICES` are an **imputed** list
    price and must be tagged as such — see decision 16. **[S7]** γ also adds the literal slate
    pin, because the existing bundle tests assert against the constants they protect and would
    stay green on any value. The `eval-ofat` candidate-selector gap is **not** fixed: the
    coordinator is the screen.

    **Amended 2026-10-31 (Leo, task 7991).** MiMo V2.6 Pro (`mimo-v2.6-pro`, imputed
    $0.435/$0.87 per 1M in/out) and MiMo V2.6 Flash (`mimo-v2.6-flash`, $0.14/$0.28) join the
    slate on MiMo Code, at Leo's direction (source `https://mimo.mi.com/docs/en-US/pricing`,
    retrieved 2026-10-31). `mimo-v2.5*` retired on 2026-10-21 and is not used;
    `mimo-v2.6-pro-ultraspeed` is out of scope. The Claude-harness controls are
    `mimo-v2.6-pro-endpoint` and `mimo-v2.6-flash-endpoint`
    (`orchestrator/src/orchestrator/evals/configs.py::claude_endpoint_candidates`). Access is a
    Xiaomi MiMo Token Plan: a `tp-` key answers only on its region's cluster,
    `https://token-plan-{cn|sgp|ams}.xiaomimimo.com/anthropic`, so the base URL is read from
    `MIMO_ANTHROPIC_BASE_URL` and the key from `MIMO_API_KEY`; a blank value in either skips the
    cell as `no_credentials` rather than letting it 401. Pay-as-you-go `sk-` keys use
    `https://api.xiaomimimo.com/anthropic` and are not interchangeable with `tp-` keys. The
    literal slate pin covers both ids and prices.

    **Amended 2026-11-01 (Leo, task 8086). Frontier refresh.** The Sol line moves from
    `gpt-5.6-sol` to `gpt-6.1-sol` (released 2026-09-29; $2 / $0.10 cached / $10 per 1M
    in / cached-in / out; `https://developers.openai.com/api/docs/models/gpt-6.1-sol`), candidate
    `codex-gpt6.1-sol`. The Terra line moves from `gpt-5.6-terra` to `gpt-6.1-terra` (released
    2026-10-26; $1 / $0.05 / $5; `https://developers.openai.com/api/docs/models/gpt-6.1-terra`),
    candidate `codex-gpt6.1-terra`. The MiniMax line moves from `MiniMax-M3` to
    `MiniMax-M3.1-Flash` (released 2026-10-19; $0.15 / $0.015 / $0.60, metered, no long-context
    surcharge; `https://platform.minimax.io/docs/pricing/overview`), candidate
    `minimax-m3.1-flash-endpoint`. MiniMax calls it M3's next-generation update, and it is the
    only M3.1 model. Its $0.015 cached rate is recorded here but not modelled:
    `CandidateEndpointPrice` carries input and output rates only. Astra stays `gpt-6-astra`
    ($10 / $1 / $50). GLM stays `glm-5.3` / `glm-5.3-flash`; GLM-5.3-FlashX is priced outside the
    Coding Plan and is not added. MiMo stays `mimo-v2.6-pro` / `mimo-v2.6-flash`. The OpenAI
    prices apply at up to 272K input. The sources were retrieved 2026-11-01 and re-checked
    2026-11-09 by task 8086: ids and prices are unchanged, and each OpenAI page lists only the
    bare id as its single default snapshot. Codex CLI: measured 2026-11-09 on this host,
    codex-cli 0.164.0 runs `codex exec -m gpt-6.1-terra` and `codex exec -m gpt-6.1-sol` (rc 0,
    answered), so 0.164.0 suffices and no upgrade is needed (recorded on esc-7992-1). The literal
    slate pin covers the new ids and prices, and the retired names resolve to `None`.

    **Amended 2026-11-25 (Leo, task 11726). Frontier refresh.** The Sol line moves from
    `gpt-6.1-sol` to `gpt-6.2-sol` (released 2026-11-17; $2 / $0.10 cached / $10 per 1M
    in / cached-in / out, with a 30-minute cache write of $2.50; the OpenAI prices apply at up to
    272K input; `https://developers.openai.com/api/docs/models/gpt-6.2-sol`), candidate
    `codex-gpt6.2-sol`. Astra is **removed** from the implementer slate by Leo's ruling: "remove
    Astra from the slate. It's expensive and recent feedback from other coders has been mostly
    negative." `codex-gpt6-astra` is retired and `gpt-6.2-astra` ($8 / $0.40 / $40) is not added.
    The `gpt-6-astra` price row is kept because
    `orchestrator/src/orchestrator/evals/reviewer_trial/variants.py::VARIANT_CROSS_FAMILY` reads
    it. Terra stays `gpt-6.1-terra` ($1 / $0.05 / $5); OpenAI has published no newer Terra. The
    DeepSeek line moves from the stale `deepseek-v4`, no longer an accepted API name, to
    `deepseek-flash`, candidate `deepseek-v4.1-flash-endpoint`, via the Anthropic-format base
    `https://api.deepseek.com/anthropic`; `deepseek-v4-endpoint` is retired. `deepseek-flash` is a
    floating alias, currently serving DeepSeek-V4.1-Flash-1017, so `served_model` is what detects
    a change. Its row is priced at **peak**: $0.30 cache-miss input, $0.006 cache-hit and $1.20
    output, with cache writes at the cache-miss rate. Peak is 01:00-04:00 and 06:00-10:00 UTC
    Mon-Fri, excluding Chinese public holidays. Off-peak is exactly half, and no time-of-day
    billing is modelled, so an off-peak cell over-states its cost (source
    `https://api-docs.deepseek.com/quick_start/pricing/`). DeepSeek's own harness is not added;
    that is a separate decision for Leo at gate 5393. Fable 5.2 joins as the implementer arms
    `implementer-fable52-high` and `implementer-fable52-medium` (`claude-fable-5-2`, reusing task
    10488's cost row). The eval cell admits the model into its allowlist, and production routing
    is unchanged. Leo ruled "Yes" to an incumbent control on 2026-11-25:
    `implementer-opus-xhigh-control` (opus at xhigh, production's implementer) runs as an
    ordinary shadow cell, so every candidate is compared with the incumbent on the same task under
    the same eval conditions. Task 11756 adds the config key that names it. The three arms live
    in `orchestrator/src/orchestrator/evals/configs.py::NATIVE_IMPLEMENTER_CANDIDATE_CONFIGS`,
    outside the default matrix. Re-checked 2026-11-28 and unchanged: GLM stays `glm-5.3` / `glm-5.3-flash`
    (`https://docs.z.ai/guides/overview/pricing`; GLM-5.3-FlashX is outside the Coding Plan),
    MiniMax stays `MiniMax-M3.1-Flash` (`https://platform.minimax.io/docs/pricing/overview`), and
    MiMo stays `mimo-v2.6-pro` / `mimo-v2.6-flash`. MiMo's pricing source has moved to
    `https://mimo.mi.com/docs/en-US/price/pay-as-you-go`, and the earlier `/docs/en-US/pricing`
    URL now returns 404. Codex CLI: measured 2026-11-28 on this host, codex-cli 0.170.0 runs
    `codex exec -m gpt-6.2-sol` (rc 0, answered), so no upgrade is needed. No shadow cell had run
    (`shadow_cells` had 0 rows in dark_factory and reify), so no trial was frozen and the change
    cost no evidence. The literal slate pins cover the new ids and prices, and the retired names
    (`codex-gpt6.1-sol`, `codex-gpt6-astra`, `deepseek-v4-endpoint`) resolve to `None`.

    **Amended 2026-12-18 (Leo, gate 5393, task 14532). Frontier refresh and the value bar.**
    The value bar, in Leo's words: "Models need to be plausibly better value under the
    circumstances we're using them." A model bought on a subsidised plan competes at what the plan
    costs. An unsubsidised model whose per-task cost at API prices is broadly similar to Opus's list
    cost is "wildly uneconomical in practice, regardless of how good it is".

    Astra: "Readmit 6.3 as architect and implementer candidates." Leo's reason, verbatim: "Astra is
    about the same price per task as Opus for many tasks, because it's more token efficient. It may
    win out, especially for the hardest implementation tasks. Astra is available on subscription
    with similar subsidization as Opus." This supersedes the 2026-11-25 removal. The new candidate
    is `codex-gpt6.3-astra`, model `gpt-6.3-astra` (released 2026-12-11), an implementer arm at
    effort xhigh like the Sol arm. It costs $8 / $0.40 cached / $40 per 1M in / cached-in / out,
    with a 30-minute cache write of $10, at up to 272K input
    (`https://developers.openai.com/api/docs/models/gpt-6.3-astra`). Above 272,000 input tokens the
    whole request bills at the long-context rates: $16 input, $0.80 cached input and $60 output
    (2x input and cached input, 1.5x output), with cache writes at $20 (30 min) or $40 (12 h). That
    tier is recorded here and not modelled. The architect-role Astra arm is a separate task. The old
    `codex-gpt6-astra` name stays retired, and the `gpt-6-astra` price row is still kept for
    `VARIANT_CROSS_FAMILY`.

    Terra is dropped. `codex-gpt6.1-terra` is retired and resolves to `None`, and its
    `gpt-6.1-terra` price row is removed, because nothing else read it. `codex-gpt6.2-sol` stays:
    `gpt-6.2-sol` is still the newest Sol.

    Kimi goes entirely. `kimi-endpoint`, its model `kimi-latest` (deprecated by Moonshot), its base
    URL, its key variable and its price row are removed. DeepSeek V4 Pro is not added, and Muse
    Ember is not added.

    GLM: the flagship line moves from `glm-5.3` to `glm-5.4` (Z.ai model code `glm-5.4`; $1.40 /
    $0.26 cached / $4.40 per 1M, cached storage limited-time free; no cache-write price is listed,
    so writes bill at the input rate; `https://docs.z.ai/guides/overview/pricing`). The GLM Coding
    Plan covers it at 4.6 cache-miss / 1.1 cache-hit / 16 output credits per 10,000 tokens, against
    GLM-5.3's 6.9 / 1.7 / 24 (`https://docs.z.ai/devpack/overview`). Peak hours are unchanged:
    Mon-Fri 14:00-18:00 UTC+8, which is 06:00-10:00 UTC. The new candidates are `glm-5.4-endpoint`
    (Claude harness) and `glm-5.4-zcode` (ZCode, its paired vendor-harness arm, decision 15). Its
    price row is `subscription`, and its tariff lives in
    `orchestrator/src/orchestrator/evals/credits.py::CREDIT_TARIFFS`. No glm-5.3 trial had started,
    so `glm-5.3-endpoint` and `glm-5.3-zcode` are retired and resolve to `None`.
    `glm-5.3-flash-endpoint` stays exactly as it is, because there is no GLM-5.4 Flash. Its tariff
    stays at list 2.3 / 0.56 / 8: the devpack page shows 1.15 / 0.28 / 4 under the 2026-11-24 to
    2026-12-24 promotion, which decision 16 does not apply.

    Google: Gemini 4 Neon only ("multiple reports of it outperforming Carbon and Argon in practice,
    and it's substantially cheaper"), on the Antigravity plan. Its arm needs a backend and is a
    separate task.

    The MiniMax and DeepSeek rows are unchanged here; Leo's call on each is still open at gate 5393.

    Sources were read from each vendor's own page on 2026-12-17, and re-read unchanged on
    2026-12-18 by task 14532.

    Codex CLI: codex-cli 0.177.4 is installed on this host (`codex --version`, 2026-12-18), which
    meets OpenAI's 0.177.1 minimum for `gpt-6.3-astra` on a ChatGPT sign-in.
    A dispatched agent session cannot measure serving: there codex exits 1 at init ("failed to
    initialize in-process app-server client: Permission denied (os error 13)"), because the agent
    sandbox denies writes to `~/.codex`. Measured instead in an unsandboxed interactive session on
    this host, 2026-12-18 18:46Z (task 14579): `codex exec --skip-git-repo-check -m gpt-6.3-astra
    'Reply with the single word: ok'` exited 0 and answered `ok` (10,218 tokens). So codex-cli
    0.177.4 serves `gpt-6.3-astra` on the ChatGPT sign-in. The Codex arms still wait for task 14423.

    The first campaign started 2026-12-18 with shadow_eval enabled in dark-factory and reify, on
    five arms: `implementer-opus-xhigh-control`, `implementer-fable52-high`,
    `mimo-v2.6-flash-endpoint`, `mimo-v2.6-pro-endpoint` and `glm-5.3-flash-endpoint`. This
    amendment leaves their names, models, effort, base URLs and price rows unchanged. They are
    pinned by `orchestrator/tests/test_eval_configs.py::TestRunningCampaignArmsAreFrozen` and by
    `orchestrator/tests/test_eval_credits.py::test_the_running_campaigns_tariffs_are_unchanged`.
    Any new arm is enabled at the gate, not here.

    The literal slate pins cover the new ids and prices. The retired names (`glm-5.3-endpoint`,
    `glm-5.3-zcode`, `codex-gpt6.1-terra`, `kimi-endpoint`) resolve to `None`.

    **Standing rule (Leo, 2026-11-01): keep the slate on the frontier.** In Leo's words: "keep
    the slate on the frontier: always use the newest model in each line, frozen at the start of
    that model's trial." The mechanics:
    - A candidate's name embeds its model id. An existing name is never re-pointed at another
      model.
    - A newer model in a line is a new candidate. Its trial starts with its first cell.
    - A running trial finishes on its frozen model, and the newer model enters at the next
      campaign gate. Both arms run at once only if Leo rules it at that gate. This mechanic is
      the reading recorded with the rule, not Leo's words.
    - No slate vendor publishes a dated snapshot id. The OpenAI pages list only the bare id as
      default snapshot, and the Z.ai, MiniMax and MiMo ids are bare aliases, so a vendor can
      change the model behind an id mid-trial.
    - The frontier check is repeated at every campaign gate (task 5393 and later), so the slate
      entering a trial is the frontier on the day it starts.

    Where it is recorded: every cell's `shadow_cells` row (C1) carries `configured_model`, the
    candidate's `EvalConfig.model` stamped at open, and `served_model`, the model string
    reported for the role under test when its run ends. For the Claude harness that is the last
    assistant transcript record's `model`, which an Anthropic-format endpoint fills from its
    response (`shared/src/shared/cli_invoke.py::AgentResult.model_id`). `NULL` means not
    observable, and it is never copied from `configured_model`. For the Codex arms it is not
    observable: `codex exec --json` carries no model field, and the rollout's
    `turn_context.model` echoes the `-m` argument (measured 2026-11-09, codex-cli 0.164.0). So a
    change behind a Codex id is detectable only by OpenAI's announcement. A vendor-announced
    change to an id during a trial ends that trial; the report splits that candidate's cells at
    the change date on `running_at` and by `served_model`.

    **Amended 2026-12-18 (task 14533): Gemini 4 Neon on the Antigravity plan.** Leo's gate-5393
    ruling (esc-5393-1) admits Google's Gemini 4 Neon only, and only on the Antigravity plan
    sign-in, never the metered Gemini API key. The candidate is `gemini-4-neon-high-antigravity`:
    backend `gemini` (the Antigravity CLI, `agy`, decision 15), model `gemini-4-neon`, effort
    `high`, implementer role, vendor cloud
    (`orchestrator/src/orchestrator/evals/configs.py::antigravity_candidates`). agy resolves the
    model and effort to its listed variant `gemini-4-neon-high`. The list price is $3.00 input /
    $0.15 cached input / $15.00 output per 1M tokens, from
    `https://ai.google.dev/gemini-api/docs/pricing`, retrieved 2026-12-17. Google caches
    implicitly only, cache writes bill at 1.25x input from 2027-01-12, and agy reports no
    cache-write class, so the row sets no cache-write rate. The row is `subscription`
    (decision 16). The arm is not enabled by this task; it is added at the gate, once operator
    task 14568 has provisioned the sign-in (Pre-conditions). Its `served_model` is agy's
    `init.model`, the id agy was asked for after alias resolution, so a change behind
    `gemini-4-neon` is detectable only by Google's announcement, as for the Codex arms
    (`plans/antigravity-harness-probe-2026-12.md` (c)).

    **Amended 2026-12-19 (task 14534): the non-Claude architect arms.** Leo's gate-5393 rulings
    readmit Astra "as architect and implementer candidates", admit Gemini 4 Neon on the
    Antigravity plan, and move GLM to `glm-5.4`. Four architect arms follow. Each is its
    implementer sibling's model, backend and effort at role `architect`
    (`orchestrator/src/orchestrator/evals/configs.py::vendor_architect_candidates`):
    `architect-codex-gpt6.3-astra`, `architect-glm-5.4-endpoint`, `architect-glm-5.4-zcode` and
    `architect-gemini-4-neon-high-antigravity`. No MiMo architect is registered, because none was
    ruled. The arms resolve by name only, never through `ofat_candidates()`, and none is enabled.

    Route proof. A dispatched agent session cannot run either required route: `ZAI_API_KEY` is
    unset there, and `~/.codex` is unwritable, as task 14579 recorded. So the routes are proved
    here only by wiring tests that call no model
    (`orchestrator/tests/test_eval_architect_steps.py::TestInvokeArchitectBounds`): a vendor
    architect's dispatch carries the plan-tools MCP server alone under strict scope, its backend
    and the cell's wall clock. **Whether a vendor architect produces plan.json through the plan
    tools is UNMEASURED.** The operator runs it under ticket `tkt_0RY9WDQHA33ZA90J7R3CQ3SE1T`:
    `orchestrator eval --config dark-factory-orchestrator.yaml --task <fixture>.json
    --config-name architect-glm-5.4-endpoint`, and the same with `--config-name
    architect-codex-gpt6.3-astra` once task 14423 lands. No arm is enabled before its route's
    run is recorded here, and a route that leaves no plan.json loses its arm.

    **Measured 2026-12-20 (gate task 14609).** An operator ran each route from an unsandboxed
    interactive shell on the orchestrator host, at main `e0f9cfed16`, on fixture
    `orchestrator/src/orchestrator/evals/tasks/df_task_12.json`, as `uv run --project
    orchestrator orchestrator eval --config dark-factory-orchestrator.yaml --task <fixture>
    --config-name <arm>`. `ZAI_API_KEY` reaches that command from the checkout's `.env` through
    the CLI's `load_dotenv()`. Each cell ran on a subscription: GLM on the Coding Plan key, codex
    on the ChatGPT login (`EVAL_PROFILE` `codex_auth`, task 14423).
    - `architect-glm-5.4-endpoint`: rc 0, `plan_steps` 2, `terminal_kind` `planned`, 40 turns,
      591 s. **Route proved.** `invocation_errors` is not empty, but its one entry is the
      Claude plan judge's: `judge` / `cap_hit` ("You've hit your weekly limit"). The plan went
      unjudged, so its `plan_quality` 1.0 is the structural score
      (`architect_eval.py::_plan_quality`), and the architect leg is clean.
    - `architect-codex-gpt6.3-astra`: rc 0, `plan_steps` 0, `terminal_kind` `none`,
      `invocation_errors` null. **Unmeasured, not unable**: the model was never reached. The
      codex child exited 1 within 4 s with no stdout: `failed to initialize in-process
      app-server client: Permission denied`, after EACCES at `~/.codex/tmp/arg0-linux`. The
      refusal comes from the eval cell's OWN landlock sandbox, which has no write row for
      codex's home (`orchestrator/src/orchestrator/agents/write_set.py::build_write_set`), not
      from the dispatched session's sandbox as task 14579 supposed. So it fails from any shell,
      and plan-tools' write of plan.json was never reached. Task 7003 owns the grant. The
      arm's removal is not filed: the PRD's rule is for a route whose model leaves no plan,
      and this one was never asked. The cell also floored the dead launch at 0.0 as a
      candidate no-plan instead of excluding it as unmeasurable, which task 14739 fixes.
      The live proof is re-run once task 7003 lands, under gate task 14742.
    - `architect-glm-5.4-zcode` (optional): rc 0, `plan_steps` 0, `terminal_kind` `none`,
      `invocation_errors` null, 35 turns, 1423 s. **Unable.** GLM-5.4 worked the plan out but
      answered "plan-tools were not callable this session". ZCode 0.17.1 spawns the
      plan-tools server from `$HOME/.zcode/cli/config.json` but does not expose its tools to
      the model. Outside the sandbox, with the same config, it listed 15 tools and none was a
      plan tool. Task 14743 removes the arm. The implementer arm `glm-5.4-zcode` needs
      plan-tools too (`mark_step_committed`).
    - `architect-gemini-4-neon-high-antigravity`: not run; its sign-in (task 14568) is not
      provisioned.

    No arm was enabled in any project's `shadow_eval.candidates`.

    Residuals. codex reads the servers in `~/.codex/config.toml` and ignores
    `strict_mcp_config`; agy enforces no tool lists; the isolation probe does not certify a
    codex, zcode or agy leg.

    **Amended 2026-12-20 (task 14743): the ZCode architect route is unable, and its arm is
    removed.** Measurement (gate 14609, orchestrator host, 2026-12-20): `uv run --project
    orchestrator orchestrator eval --config dark-factory-orchestrator.yaml --task
    orchestrator/src/orchestrator/evals/tasks/df_task_12.json --config-name
    architect-glm-5.4-zcode` exited 0. Its result
    `orchestrator/src/orchestrator/evals/results/df_task_12__architect-glm-5.4-zcode__4f8de3fc.json`
    (gitignored, main checkout) records plan_steps 0, terminal_kind none, invocation_errors
    null, wall_clock_ms 1423349 (about 1423 s) and turns_used 35, on the Z.ai Coding Plan.
    GLM-5.4 answered that the plan tools were not callable and that it could not call
    `create_plan` or `confirm_plan`. zcode-cli did spawn the plan_tools server process. A probe
    then ran outside landlock with the backend's own builders
    (`orchestrator/src/orchestrator/agents/zcode_backend.py::zcode_run_home` and
    `::zcode_argv`). It wrote the cell's mcp_config, from
    `orchestrator/src/orchestrator/evals/architect_eval.py::architect_eval_mcp_scope`, to
    `$HOME/.zcode/cli/config.json` as `{features:{mcp:true}, mcp:{servers:{plan-tools:{type:stdio,
    ...}}}}`. GLM-5.4 on ZCode 0.17.1 listed 15 tools: Agent, Bash, Edit, Read, SendMessage,
    Skill, TaskOutput, TaskStop, TodoRead, TodoWrite, WebFetch, WebSearch, Write,
    ReadSessionContext and `mcp__web_reader__webReader`. None came from plan-tools. ZCode's
    stderr shows `ZCode Built-in updated revision=52 source=CDN`. So the fault is the harness,
    not the sandbox and not the model.
    Hypothesis: the CLI updates its built-in layer from a CDN at runtime, so ZCode may no longer
    read the user-scope MCP config shape that task 5399 recorded. The wiring test
    `orchestrator/tests/test_eval_architect_steps.py::TestInvokeArchitectBounds` checks only the
    dispatch kwargs and cannot see this. The rule above applies: a route that leaves no
    plan.json loses its arm. `architect-glm-5.4-zcode` is removed from
    `orchestrator/src/orchestrator/evals/configs.py::vendor_architect_candidates` and resolves to
    `None`, so three architect arms remain. Re-admitting a ZCode architect needs a fresh live
    proof that ZCode lists the plan-tools tools to the model. This task does not remove the
    implementer arm `glm-5.4-zcode` (`configs.py::zcode_candidates`), but that arm shares the
    defect: an implementer records each step with `mark_step_done`, which is a plan-tools call
    too. That arm is not enabled in any project.

    **Amended 2026-12-20 (task 14748, Leo's ruling): the ZCode architect route was not
    unable, and its arm is restored.** ZCode's own run-home log from the same cell showed
    plan-tools missing ZCode 0.17.1's fixed 15 s MCP startup window: it connected at 15.86 s,
    against the tool snapshot taken at 15.015 s, which registered `registeredToolCount` 0. That
    refutes the CDN built-in hypothesis above. Task 14748 makes plan-tools connect in time
    (each per-invocation stdio server is prestarted and handed to ZCode over a socket relay)
    and makes a miss read as the unmeasured cause `mcp_unregistered`, never as a candidate
    no-plan; the mechanism is in `plans/zcode-harness-probe-2026-11.md` §"MCP startup window".
    `architect-glm-5.4-zcode` is restored to
    `orchestrator/src/orchestrator/evals/configs.py::vendor_architect_candidates`, so four
    architect arms are registered, enabled in no project, pending the live re-proof of operator
    gate task 14764. The implementer arm `glm-5.4-zcode` gets the same fix. The task-14743
    paragraph above stays as history.

    **Amended 2026-12-21 (task 14835).** Gate 14764's live re-proof (2026-12-21, a scratch
    worktree at b07980dec0, the task-14748 merge) ran `orchestrator eval --task
    orchestrator/src/orchestrator/evals/tasks/df_task_12.json --config-name
    architect-glm-5.4-zcode` twice. Run 1, on the landed code (load 226 to 235): rc 0,
    plan_steps 0, terminal_kind none, 13 turns, 433 s, invocation_errors [architect /
    mcp_unregistered: "MCP server(s) ['plan-tools'] never registered"]. The cell was excluded
    as unmeasurable, so task 14748's fail-loudly half works. The startup race was gone; the new
    cause was ZCode's `server/discover` probe spawning the relay entry a second time, which
    burned the relay's one connection (mechanism in `plans/zcode-harness-probe-2026-11.md`
    §"MCP startup window"). Run 2, with every stdio entry pinned to `protocolVersion:
    "legacy"` by a process-level monkeypatch (load 188 to 285): plan-tools connected in 495 ms
    with 22 tools registered; rc 0, plan_steps 2, terminal_kind planned, plan_quality 0.96,
    invocation_errors null, 25 turns, 1144 s. Task 14835 lands that pin in
    `orchestrator/src/orchestrator/agents/zcode_backend.py::_zcode_mcp_server`.
    `architect-glm-5.4-zcode` stays registered in `configs.py::vendor_architect_candidates` and
    enabled in no project, pending gate 14764's re-run on the landed fix; the implementer arm
    `glm-5.4-zcode` gets the same fix. No config changes: no project enables either arm.

    **Amended 2026-12-22 (gate 14764, re-run on the landed fix): the ZCode architect route
    leaves a confirmed plan.** A scratch worktree at 09883cfd09, which carries the task-14835
    merge 6bfd9a386f, ran the same command twice with no monkeypatch. Evidence:
    `~/.cache/df-gate-14764-2026-12-22/`.
    - Run 1, high load (147 at the start, 5-minute mean 170). ZCode's run-home log shows
      plan-tools at `mcp.server.connected` with `mcpVersionNegotiationMode` legacy (no
      `server/discover` probe) in 2957 ms, then `mcp.tools.registered` with
      `registeredToolCount` 22. GLM-5.4 called `create_plan`, `add_plan_step` twice, 4
      `add_design_decision`, 4 `add_reuse_item` and `confirm_plan`, and every call completed.
      The architect leg exited 0 after 490 s.
    - Run 2, low load (78). plan-tools connected in 78 ms and registered 22 tools. The call
      sequence was the same, with 5 design decisions this time, and confirm_plan completed. The
      architect leg exited 0 after 631 s.
    - Neither run wrote a result JSON yet. Each then reached the Claude plan judge with every
      Claude account at its weekly cap and waited for one to open, as Leo's 2026-12-20 ruling
      requires. Run 1's eval process was killed in that wait by the operator session's own
      shell time limit. Run 2 runs on as a `systemd-run --user` unit and writes
      `df_task_12__architect-glm-5.4-zcode__*.json` (plan_quality, terminal_kind) once an
      account opens.
    - So rc, plan_quality and terminal_kind from the eval's own record are still to come.
      plan_steps 2 and a confirmed plan are read from the plan-tools calls. No
      `mcp_unregistered` error can arise, since registration succeeded in both runs.
    The route is proved at both loads. `architect-glm-5.4-zcode` stays registered and enabled
    in no project: enabling it is Leo's separate decision.

    **Amended 2026-12-23 (gate 14742): the codex gpt-6.3-astra architect route leaves a
    confirmed plan.** A scratch worktree at main 7c33ac8af6, which carries task 7003's merge
    d440bb48d4 (codex's home rows in the cell's landlock write set), ran `orchestrator eval
    --task orchestrator/src/orchestrator/evals/tasks/df_task_12.json --config-name
    architect-codex-gpt6.3-astra` once, at load 169 at the start and 245 at the end. It ran on
    the ChatGPT login: `~/.codex/auth.json` read `auth_mode` chatgpt, and no API key was set.
    Evidence: `~/.cache/df-gate-14742-2026-12-23/`.
    - codex 0.177.4 started under the cell's landlock. plan-tools ran as its MCP child, and
      its writes of plan.json went through. GPT-6.3-astra called the tools from codex's code
      mode: `create_plan`, 2 `add_design_decision`, 3 `add_reuse_item`, `add_plan_step`
      twice and `confirm_plan`, which answered finalized with 2 steps and 2 files.
    - The result `df_task_12__architect-codex-gpt6.3-astra__668a73ee.json` records rc 0,
      plan_steps 2, terminal_kind planned, invocation_errors null and plan_quality 0.98 (the
      Claude judge ran on the first uncapped account), with 1 turn and 556 s.
    - The model had no working shell. For a role that cannot write,
      `orchestrator/src/orchestrator/agents/invoke.py::_codex_sandbox_mode` asks for codex's
      `-s read-only` sandbox, which needs bwrap. Under landlock, bwrap cannot write
      `/proc/self/uid_map` ("setting up uid map: Permission denied", reproduced with
      `shared/src/shared/sandbox/landlock_exec.py` alone). codex exec has no approver, so every
      escalation was refused except `curl`, which a prefix rule in the user's `~/.codex/rules`
      allows. The model read the source through `curl file://`. Task 15129 fixes the nested
      sandbox, so the arm is not measured with that handicap.
    The route is proved. `architect-codex-gpt6.3-astra` stays registered and enabled in no
    project: enabling it is Leo's separate decision.

    **Amended 2026-12-23 (task 15129): the nested-sandbox handicap is removed.** Under an OS
    sandbox a read-only codex child now runs codex's bypass in a cell with no tree grant, so
    the cell's landlock enforces read-only and the model has a working shell
    (`plans/os-sandbox-codex-home-writer-audit.md` §Read-only roles in a cell). The operator's
    `~/.codex/rules` still reach the cell: allow rules are moot under the bypass, and forbid or
    prompt rules remain a residual beside the `config.toml` one above. The live re-measure is
    operator gate 15150. No config changes.

    **Amended 2026-12-23 (gate 15150): the codex architect cell has a working shell and stays
    read-only.** A scratch worktree at main ddd14c0a65, which carries task 15129's merge
    313b099665, ran the gate 14742 command once, at load 121 at the start and 146 at the end,
    on the ChatGPT login (`auth_mode` chatgpt, no API key, no `CODEX_HOME`). Evidence:
    `~/.cache/df-gate-15129-2026-12-23/`.
    - codex ran its bypass inside the cell, with no `-s read-only`, and the cell's write set
      carried no worktree-root grant. 28 of the model's 29 shell commands exited 0, among them
      `git status`, `git grep` and two runs of the worktree's Python; the one failure was a
      read of a missing file. No bwrap error appears in the rollout. The model reproduced the
      defect live (dash rc 127, bash rc 0) instead of reading source through `curl`.
    - No file under the cell's worktree outside `.task/` changed: inotify watches on every
      directory of the worktree saw no write event from before codex started until the
      harness's cleanup. The model attempted no worktree write, so 15129's real-landlock tests
      in `orchestrator/tests/test_invoke_codex_sandbox.py` remain the proof that one is denied
      (rerun at the gate, 4 passed).
    - The result `df_task_12__architect-codex-gpt6.3-astra__9e42f3f0.json` records rc 0,
      plan_steps 2, terminal_kind planned, invocation_errors null and plan_quality 0.97, with
      1 turn and 544 s (gate 14742, without a shell: 0.98).
    A first attempt never started codex: a systemd user unit's PATH lacks the npm prefix codex
    is installed under, so landlock_exec found no `codex` (exit 127). The eval excluded the cell
    as `launch_failed` rather than scoring it. `architect-codex-gpt6.3-astra` stays registered
    and enabled in no project: enabling it is Leo's separate decision.
13. **No production config change** is applied by anything in this PRD (as every eval
    PRD in this lineage).
14. **(Leo) The one-step implementer harness variant is an eval axis, with a control.**
    Hypothesis: cheap models fail as drop-in whole-plan implementers but may succeed when
    each invocation does exactly one plan step. The variant is a per-role config knob
    (`implementer_brief_variant`) consumed by `build_implementer_prompt`, carried on
    `EvalConfig.harness_variant` and named `<config>@one-step`; under it
    `max_execute_iterations` becomes `steps + prerequisites + slack` and the implementer's
    per-invocation `max_turns`/`budget_usd` scale down (values: open question 7).
    `sonnet@one-step` is always eligible as the control so a cheap-model result is read
    against what the variant does for a capable model. The production consumer beyond this
    PRD is a routing flip on a favourable report, filed by ruling as in decision 13; the
    knob ships default `whole-plan` and changes nothing until then.
15. **(Leo) The agent harness is an eval axis, and GLM must be measured on its own.** GLM-5.3
    shares a base model with GLM-5.2; Z.ai attributes the whole gain to roughly a further month
    of post-training RL on executable agentic environments with stronger verifiers, and **ZCode
    — Z.ai's own agentic development environment — is marketed as the Official Harness for
    GLM-5.3**. Measuring GLM only under the Claude Code harness therefore measures its ability to
    imitate a Claude-Code-shaped agent, not its capability: the same confound class this PRD
    exists to remove, arriving from the other direction. `EvalConfig.backend` already dispatches
    `claude | codex | gemini | pi` in `agents/invoke.py`, so a `zcode` backend is a fifth arm of
    an existing seam. **The arm is probe-gated** (leaf ω): ZCode is documented as a *desktop*
    ADE, so whether it can be driven headlessly with MCP at all is genuinely in doubt, and an
    unbuildable arm is a real answer to land rather than a backend to half-build. **The
    Claude-harness control for the same model is mandatory** — the existing `pi-sonnet-control`
    candidate is exactly this pattern, and an arm without its control measures nothing.

    **Amended 2026-10-31 (Leo, task 7991).** MiMo Code is MiMo V2.6's vendor harness, and the
    same rule applies. The MiMo Code arm is probe-gated (task 7993, following the ZCode arm's
    precedent in leaf ω, task 5399), and its mandatory same-model Claude-harness controls are
    the two `-endpoint` bundles named in decision 12.

    **Amended 2026-12-18 (task 14533).** The Antigravity CLI (`agy`) is Gemini 4 Neon's vendor
    harness, and backend `gemini` now drives it: the retired `gemini` CLI arm is gone, and the
    agy knowledge lives in `orchestrator/src/orchestrator/agents/agy_backend.py`. The arm was
    probe-gated like ZCode and MiMo Code, and the probe passes
    (`plans/antigravity-harness-probe-2026-12.md`): a provisioned sign-in file signs a child in
    with no browser, MCP loads from the run home, writes stay inside the harness's own landlock,
    and `agy usage` reads the plan quota without a model call. **EXCEPTION to the mandatory
    control:** no Claude-harness control is possible, because Google serves no Anthropic-format
    endpoint, so Gemini 4 Neon cannot run under the Claude harness. The arm is therefore compared
    with production only, and its result cannot separate the model from its harness. Residuals:
    agy enforces no tool allow or deny list (the arm logs and ignores them); the sign-in token
    copy sits in the run home, readable by the agent's own shell, as the MiMo arm's key file is;
    and the isolation probe (`orchestrator/src/orchestrator/evals/shadow_isolation.py`) builds its
    legs from the base Claude config, so a clean probe does not certify an agy leg.
16. **A subscription-metered arm gets two cost columns, and the modelled one is tagged (Leo).**
    A GLM Coding Plan bills **credits** against a weekly and rolling-5h allowance, not tokens, so
    a GLM cell meters no dollars. Writing `0` would make the cheapest-looking arm appear free and
    corrupt C5's headline statistic; writing a list price into the same field would present a
    price Leo does not pay as a measured cost — the mistake this lineage already corrected once
    when `eval-framework-revival-prd.md` decision 1 retired the `hardware_time_seconds`
    GPU-imputation machinery. So the row carries `cost_credits` **and** `cost_usd`, plus a
    `cost_basis` discriminator (`metered` | `subscription`) that is a typed field, never inferred
    from a candidate name (heuristic 12). The report prints both, tagging every imputed figure at
    the point of display. **The Coding Plan is eval-exclusive at present** (Leo, 2026-09-11), so
    no quota-contention model is built — but the ceiling is real, so exhaustion settles a cell
    `cap_excluded` with reason `credits_exhausted`, and the `cost_ratio_ceiling` storm escape
    compares only within a matching `cost_basis`: across bases it would be permanently
    un-trippable for the subscription arm, a guard present and green and disarmed (INV-4).

    **Amended 2026-12-17 (task 14422).** The `cost_basis` split now governs only the
    `cost_ratio_ceiling` guard; the daily USD budget counts both bases (decision 10).

    **Amended 2026-10-31 (Leo, task 7991).** The MiMo Token Plan is credit-metered too, so both
    MiMo price rows are `subscription` and their dollar figures imputed. Credits per token
    (source `https://mimo.mi.com/docs/en-US/price/token-plan`, retrieved 2026-10-31): Pro 300
    cache-miss input / 2.5 cache-hit input / 600 output; Flash 100 / 2 / 200. The quota is
    monthly with no top-ups, and an exhausted plan stops until upgraded, so exhaustion settles a
    cell `cap_excluded` with reason `credits_exhausted`. Computing `cost_credits` and detecting
    exhaustion belong to task 7994. The eval-exclusivity ruling above covers the GLM Coding Plan
    only; nothing is ruled for the Token Plan.

    **Amended 2026-12-08 (task 7994).** Credits come from the candidate's own implementer and
    debugger invocations (`EvalMetrics.candidate_usage`), never the workflow totals, which include
    the reviewers and the judge. Tokens map as miss = input + cache_create, hit = cache_read,
    out = output; the MiMo Code arm emits the same mapping
    (`plans/mimo-code-harness-probe-2026-11.md` §(f)), so one rule covers both harnesses. The
    tariff lives in `orchestrator/src/orchestrator/evals/credits.py::CREDIT_TARIFFS`, paired with
    the `subscription` price rows by a pin test. GLM: off-peak is charged at 50% outside
    Mon–Fri 06:00–10:00 UTC, applied only when the whole run is off-peak; list rates are used,
    and the 2026-11-24 to 2026-12-24 GLM-5.3-Flash promotion is not applied. MiMo's 0.8 off-peak
    promotion is not applied, because the probe note could not confirm it live. MiMo exhaustion
    fails safe: no exhaustion response has been captured, so any HTTP refusal of the last
    candidate invocation, on a run that did not reach DONE, settles `credits_exhausted` until a
    real response is captured and the classifier narrowed. A refusal the run recovered from, meaning
    one followed by any later implementer or debugger invocation, never brakes: each persisted
    refusal carries `later_candidate_invocations`, and only the one at 0 is classified
    (`orchestrator/src/orchestrator/evals/metrics.py::terminal_refusal`). The capture is the cell result's
    `candidate_refusals` plus the shadow runner's WARNING. The classifier seam is
    `orchestrator/src/orchestrator/evals/credit_exhaustion.py`, keyed by credit plan, where task
    7530 adds GLM.

    **Amended 2026-12-18 (task 14533): the Antigravity plan.** An Antigravity cell is
    `subscription` with imputed list dollars (decision 12's row) and **0 credits**: the plan
    bills an opaque quota, not credits, so
    `orchestrator/src/orchestrator/evals/shadow_cell.py::charged_credits` records 0.0 for an
    Antigravity-plan model rather than raising for a missing tariff. Its plan-basis price is its
    list dollars times the private price sheet's `antigravity_plan` rate: the weekly price over
    the measured weekly capacity in list dollars, the same shape as the ChatGPT login
    (`orchestrator/src/orchestrator/evals/price_sheet.py::WeeklyCapacityPlan`). The capacity is
    measured as the summed imputed list dollars of Antigravity cells over the drop they caused in
    the `gemini-weekly` bucket's `remaining_fraction` (`agy usage`). Until it is measured the
    section's capacity is null and the cell is unpriced on the plan basis, never zero. A quota
    refusal ends `cap_excluded`, never `failed`: the arm stamps it as a `RESOURCE_EXHAUSTED` 429
    when `agy usage` shows a `Gemini Models` bucket at 0, or, only when that read is unusable,
    when agy prints a quota text in its error or stderr. A usable read with headroom is
    trusted, so the failure stays a failure. The
    cap-retry layer then waits out the window (`shared/src/shared/cli_invoke.py`, a backend cap
    on a call that spends no pool account), and spent patience ends the cell `cap_excluded` with
    reason `usage_cap`; a run that otherwise ends blocked on the 429 ends `cap_excluded` with
    reason `provider_limit` (`orchestrator/src/orchestrator/evals/cell_run_limit.py`). The
    failure streak counts neither.

    **Amended 2026-12-19 (task 14534): each consequence leg carries its own model's basis.**
    Leg 1's row records the candidate architect's cost basis. Leg 2's records the incumbent
    implementer's (`shadow_eval.consequence_implementer`), the model leg 2 runs
    (`orchestrator/src/orchestrator/shadow_eval.py::ShadowCoordinator._sampled_cell`). So a
    plan-bought architect (GLM Coding Plan, Antigravity plan) gets leg 2, which it was refused
    while leg 2 inherited leg 1's basis. The daily budget (decision 10, task 14422) counts both
    legs, each at its own model's plan basis. The consequence view's chain stays tagged on the
    leg-1 basis, because a sum holding an imputed leg is imputed.

## Pre-conditions for activating

- Tasks **4757** and **3096** landed (isolation). Phase 1 leaves may proceed; Phase 2's
  dispatching leaf and everything after it depend on both.
- Provider credentials present in the orchestrator's environment for any endpoint bundle to be
  sampled — a **GLM Coding Plan** key for the GLM arms (paired with the coding endpoint, not the
  general one), `MINIMAX_API_KEY`, and a Codex CLI that serves the Codex arms (codex-cli 0.170.0
  is measured to serve `gpt-6.2-sol`; `gpt-6.3-astra` needs 0.177.1 or later on a ChatGPT
  sign-in, and 0.177.4 is measured to serve it, 2026-12-18 — decision 12), … DeepSeek is
  pay-as-you-go only and the orchestrator's `.env` has no `DEEPSEEK_API_KEY`, so before the
  DeepSeek arm can open a cell, gate 5393 must have Leo create a DeepSeek API account, top it
  up, and put `DEEPSEEK_API_KEY` in the orchestrator's environment; until then the arm skips as
  `no_credentials`. A missing credential is a per-candidate
  `shadow_cell_skipped reason=no_credentials`, never a run that 401s; a Coding Plan whose
  allowance is spent settles the cell `cap_excluded` with reason `credits_exhausted`.
- The orchestrator's own Antigravity sign-in file must exist before
  `gemini-4-neon-high-antigravity` can open a cell: `$ORCH_ANTIGRAVITY_HOME`, else
  `~/.config/orchestrator/antigravity`, at the token file agy's marker rule names
  (`.gemini/antigravity-cli/antigravity-oauth-token-unified` while
  `.gemini/antigravity-unified-session` exists, else
  `.gemini/antigravity-cli/antigravity-oauth-token`;
  `orchestrator/src/orchestrator/agents/agy_backend.py::agy_signin`). Only Leo can
  create it (browser OAuth); operator task 14568 provisions it, by the recipe in `OPERATIONS.md`.
  Until it exists the arm skips as `no_credentials`.
- The Codex arms run on the ChatGPT login only (task 14423). Every eval and shadow codex child
  has `OPENAI_API_KEY`, `CODEX_API_KEY` and `CODEX_ACCESS_TOKEN` removed, and refuses to spawn
  without the login (`orchestrator/src/orchestrator/evals/profile.py::EVAL_PROFILE`
  `codex_auth`, `orchestrator/src/orchestrator/agents/codex_login.py`). So a `codex login`
  with ChatGPT must be present in `$CODEX_HOME` (default `~/.codex`: `auth.json` in chatgpt
  mode, in codex's file store) for a Codex arm to open. Without it the arm skips as
  `shadow_cell_skipped reason=no_credentials`, never a run that bills the API key or fails. A
  login kept in the OS keyring reads as absent, so its arm skips too.
- Nothing else is novel: every substrate item in §Premise exists on main.

## Cross-PRD relationship

| Other PRD / owner | Direction | Mechanism crossing the seam | Owner of the integration |
|---|---|---|---|
| `eval-framework-revival-prd.md` | **consumes** | `run_eval` / `run_architect_eval` / `run_end_to_end`, `EvalResult`/`EvalMetrics`, `save_result`, the judge, `build_eval_orch_config`, `task_sampler` classifiers | revival owns the runners; **this PRD** owns the live fixture builder and any additive fields on `EvalMetrics` (`shadow_cell_id`, `reference_kind`) |
| task **4757**, task **3096** | **consumes** | strict MCP config on eval invocations; eval-lane escalation containment | those tasks; this PRD's ε2 depends on them and adds the deterministic check that a shadow invocation carries them |
| `fable-architect-trial-v2-prd.md` / esc-3637-1 | **produces** | the `architect-consequence` report for `architect-fable-max` vs `architect-opus-max` | this PRD (κ gate); 3637's ruling consumes it |
| `adaptive-model-routing-prd.md` | **produces** | a favourable report as the evidence a flip task cites | that PRD's flip task, filed by Leo's ruling — never by this PRD |
| `load-throttle-harmonisation-prd.md` | **consumes** | `shared.psi::saturated()` / `tripping_metric()` for the open decision | that PRD; this PRD adds no arm |
| `usage-gate-model-scoped-caps-prd.md` | **consumes** | `UsageGate` via `_build_eval_usage_gate`; `cap_hit` | that PRD; the `cap_excluded` disposition is this PRD's |
| `os-sandbox-worktree-containment-prd.md` | **consumes** | landlock wrapping for implementer legs in the cell's eval worktree | that PRD owns the wrapper (`agents/sandbox_dispatch.py::wrap_command` → `agents/landlock.py::build_landlock_command`). **[S6]** No eval call site passes `sandbox_modules` today, so the wrap never engages for evals — **δ owns that plumbing**; it is not inherited |
| the harness `_maybe_auto_eval` hook | **none** | not reused (decision 3) | — |

## Contract (H)

### C1 — `ShadowCell` record (`run_store.py`, table `shadow_cells`)

```
shadow_cells(
  cell_id TEXT PRIMARY KEY,            -- ulid
  parent_cell_id TEXT,                 -- consequence leg 1 -> leg 2. A real edge, never a
                                       -- cell_id string prefix (heuristic 12; INV-1)
  project_id TEXT NOT NULL,
  task_id TEXT NOT NULL,               -- the production task
  shape TEXT NOT NULL,                 -- implementer|architect|architect-consequence|end-to-end
  candidate TEXT NOT NULL,             -- EvalConfig.name
  incumbent TEXT NOT NULL,             -- the pinned incumbent config name for the role
  stratum TEXT NOT NULL,               -- "<repo>×<kind>×<path>"
  base_sha TEXT NOT NULL,              -- task.metadata.branch_base_sha at open
  worktree_path TEXT,                  -- the DETACHED eval worktree. A cell has no branch [S5]
  plan_source TEXT,                    -- 'production' (implementer) | 'candidate' (consequence leg 2) | NULL
  state TEXT NOT NULL,                 -- sampled|opened|running|awaiting_reference|settled|cap_excluded|expired|failed
  reason TEXT,                         -- populated on cap_excluded|expired|failed
  reference_kind TEXT,                 -- landed|none  (NULL until settled)
  reference_sha TEXT,                  -- merge_sha when landed
  result_path TEXT,                    -- EvalResult JSON once saved
  cost_usd REAL NOT NULL DEFAULT 0,    -- imputed for a subscription-metered arm
  cost_credits REAL NOT NULL DEFAULT 0, -- the REAL figure for a Coding Plan arm
  cost_basis TEXT NOT NULL,            -- 'metered' | 'subscription'. A typed discriminator,
                                       -- never inferred from the candidate name (heuristic 12)
  configured_model TEXT NOT NULL,      -- EvalConfig.model at open (decision 12, task 8086)
  served_model TEXT,                   -- the model reported when the run ended; NULL = not observable
  tip_sha TEXT,                        -- a workflow cell's final tip, kept when its run ended
                                       -- (task 11768); NULL = none kept
  run_id TEXT,                         -- the orchestrator run that opened it; startup
                                       -- reconciliation reads this to find orphans
  opened_at TEXT NOT NULL, running_at TEXT, settled_at TEXT,
  settle_deadline TEXT NOT NULL,       -- opened_at + shadow_eval.settle_deadline
  owner TEXT NOT NULL DEFAULT 'shadow_coordinator'
)
```

Invariants: a `(task_id, shape, candidate)` triple opens at most once per trial index;
`state` transitions are monotone along the lifecycle above; every non-`settled` terminal
state carries a non-empty `reason`; `settle_deadline` is never NULL and `owner` is never NULL
(INV-7); and **no row stays non-terminal across a restart** — the coordinator reconciles any
`opened`/`running` row whose `run_id` is no longer live to `failed`
(`reason=orphaned_by_restart`) at startup, because the fleet redeploys on an ~8h clock and
soft-cancels every in-flight task, so an abandoned claim is the common case, not an edge
(INV-6 `status-matches-liveness`).

> **As built (task 11773).** An interrupted cell is re-run, not lost. Where this differs from
> the invariant above, this note is authoritative.
>
> - **A shutdown releases worktrees and leaves held cells held.** `aclose` cancels every drive
>   and releases its worktree, but writes no end: the next start's `reconcile_on_start` owns
>   every held row of a gone run, whether that run stopped gracefully or was killed.
> - **On start each held cell of a gone run is re-opened in place**
>   (`run_store.py::RunStore.reopen_shadow_cell`, the lifecycle's one backward edge, a CAS
>   back to `sampled`). The fresh attempt runs from scratch, from the same `base_sha` and the
>   task record and plan frozen at open, in table `shadow_cell_inputs`
>   (`run_store.py::RunStore.shadow_cell_inputs`), written in the insert's transaction, in a
>   new worktree, with the old worktree released first. A re-run reads no live task record:
>   production's planning architect may have corrected or retitled it since the cell opened,
>   and a re-run handed that text would no longer be paired with production's run. The row keeps `opened_at` and
>   `settle_deadline`, so a landing made while the cell was interrupted settles it at once.
>   The re-open skips the per-task gates (sampling, already-open, base) and respects
>   `shadow_eval` `enabled`/shapes, the pause, isolation, the daily budget and the host
>   (`shadow_open_policy.py::decide_reopen`), then the candidate's arm gates, credentials and
>   recent credit exhaustion (`shadow_open_policy.py::decide_arm`): a re-run that fails at the
>   provider would feed the failure streak, which restarts must not.
> - **Some cells end `failed` with reason `lost_to_restarts`:** one interrupted by three
>   restarts, a steward cell (its comparison context does not survive the process), one whose
>   re-run is refused, and one whose candidate no longer resolves, or whose task record or
>   required plan was not kept at open. Its
>   `shadow_cell_ended` event names why. The rules and their order have one home:
>   `orchestrator/src/orchestrator/shadow_restart_policy.py`. The reasons
>   `orphaned_by_restart` and `cancelled_at_shutdown` are retired; nothing writes them.
> - **The row records `attempts` and the abandoned attempts' spend**
>   (`abandoned_cost_usd`, `abandoned_cost_credits`), apart from `cost_usd`, which stays the
>   finishing attempt's own. NULL means unmeasured: an interrupted run reports no spend. A
>   cell lost to restarts abandoned its final attempt too, so even a first attempt records
>   its abandoned spend as NULL.
> - **Cells lost to restarts are outside the failure streak:** they neither extend nor break
>   it, as a cap-excluded run does not.
> - **The report (C5) shows per line** `lost to restarts` (split from `failed`, as `stuck` is
>   from `cap_excluded`), `re-run` (cells with more than one attempt) and `abandoned $`
>   (`unmeasured` while any re-run or lost cell's spend is NULL).
> - Reclaiming the detached worktrees of cells that end `lost_to_restarts` stays with
>   task 7529.

**What a workflow cell produced is kept (task 11768).** Before its worktree is released,
the cell's final tip is kept under `refs/dark-factory/shadow-cell-tips/<cell_id>`, outside
`refs/heads`, so no branch listing, reaper or merge lane sees it. `git diff <base_sha> <tip>`
is written beside the result JSON (`evals/shadow_cell.py::cell_diff_path`), and the tip's sha
is the row's `tip_sha`, so the ref is found without loading the result. The cell's fixture
(the task text and production's plan it was handed) is also kept beside the result as
`<result stem>.fixture.json` (`evals/shadow_cell.py::cell_kept_fixture_path`, task 11771),
written before the ref, so a `tip_sha` implies both the diff and the inputs are kept. Keeping the tip is
best-effort: a failure is logged at ERROR and leaves `tip_sha` NULL, and never fails a
measured cell. **Retention:** nothing prunes these refs or diffs before gate task 5393 rules
on the campaign. Removing them is a deliberate action taken after that ruling.

### C2 — `ShadowCoordinator` (new module `orchestrator/shadow_eval.py`)

```python
class ShadowCoordinator:
    def __init__(self, config: ShadowEvalConfig, store: RunStore, events: EventStore,
                 runner: ShadowRunner, clock: Callable[[], datetime], seed: int) -> None: ...

    def should_open(self, task: dict, shape: str) -> OpenDecision:
        """Pure. Returns OpenDecision(open: bool, reason: str) for the shape's block.
        Reasons are a closed vocabulary: sampled_out | isolation_unavailable |
        budget_exhausted | host_saturated | shape_disabled | already_open. The arm reasons
        no_credentials and credits_exhausted are reported per arm by the open path, not
        here."""

    async def on_phase(self, task_id: str, phase: str, entering: bool) -> list[str]:
        """Harness-side hook: called for every phase_enter/phase_exit. Opens cells whose
        trigger matches; returns cell_ids opened. Never raises into the harness."""

    async def on_merge_finalized(self, payload: dict) -> list[str]:
        """Settles awaiting cells for payload['branch']. Returns cell_ids settled."""

    async def expire(self, now: datetime) -> list[str]:
        """Settles every awaiting cell past settle_deadline as expired. The sweep is
        explicitly bounded and NAMES what it deferred: awaiting cells accumulate for up to
        settle_deadline_hours (168h), so the fan-out is not bounded upstream (INV-8), and a
        silent truncation would be indistinguishable from 'nothing left' (INV-11)."""

    async def reconcile_on_start(self) -> list[str]:
        """Writes `failed` (reason=orphaned_by_restart) for every non-terminal row whose
        run_id is no longer live. Without it, a restart strands rows in `opened`/`running`
        with no exit owner at all (INV-6, INV-7)."""

    def storm_state(self) -> StormState:
        """paused: bool, reason: str | None — read by the harness before each on_phase."""
```

> **As built (task 11773).** `reconcile_on_start` returns `RestartSweep(reopened, lost)`: it
> re-opens and re-drives each re-runnable held cell of a gone run, and ends every other one
> `failed` with reason `lost_to_restarts`, never `orphaned_by_restart`. The C1 note above
> under the invariants gives the rules; `shadow_restart_policy.py` is their one home. This
> also supersedes the task-5387 note's `aclose()` bullet below: a shutdown leaves held cells
> held for this sweep, and `cancelled_at_shutdown` is retired.

Ordering invariants: `on_phase` for a task is idempotent per `(task, shape, candidate)`;
`on_merge_finalized` and `expire` are the **only** writers of `settled_at`; a cell whose
run fails writes `failed` before any settle can occur. Errors inside a cell never propagate
to the production slot (the coordinator wraps the runner; a wrapped failure is a `failed`
cell with the exception class in `reason`).

> **As built (task 5387, 2026-10-27).** The contract above is the design; where the code
> differs, the code below is authoritative.
>
> - **Constructor:** `ShadowCoordinator(config, deps: ShadowCoordinatorDeps, *, project_id,
>   run_id, incumbents)`. `seed` has one home, `ShadowEvalConfig.seed`. The isolation probe
>   in `deps` has no default.
> - **`on_phase(task, phase: WorkflowState, entering)`** takes the task record, because the
>   open decision needs the stratum and `branch_base_sha`.
> - **`should_open(task, shape)` is async:** it reads one store snapshot into one
>   `BlockInputs` and returns the block decision, `shadow_open_policy.py::decide_block`. The
>   open path, `shadow_eval.py::ShadowCoordinator._open_block`, also reads one `ArmInputs`
>   per arm once the block is admitted, for `shadow_open_policy.py::decide_arm`, which
>   reports `no_credentials` and `credits_exhausted` per arm (task 11756).
>   Two skip reasons were added: `unknown_candidate` and `no_base_sha`. A resolver that raises is still `unknown_candidate`, logged at ERROR, and
>   its skip carries `resolver_error`. A third, `role_not_admitted` (task 14534), is emitted once
>   per block for a configured name, or a steward arm, whose `EvalConfig.role` the shape does not
>   admit, with detail `role`. It is not an arm-gate reason
>   (`shadow_open_policy.py::ARM_SKIP_REASONS`), so the report counts no missed block for it.
> - **A block's snapshot, decision and inserts share one lock** per coordinator, so a block's
>   decision and its inserts are atomic: a concurrent opener of the same block reads it as
>   already open (task 11756). The daily cap still counts dollars already spent, so runs in
>   flight can overshoot it by their own cost until the budget storm guard pauses. Skips and
>   `shadow_cell_opened` events are emitted after the lock is released. A cell already
>   inserted is still announced and driven when a later arm's insert raises.
> - **A runner has three stages:** `ShadowRunner.prepare`, `run`, `release`. So `opened` and
>   `running` are real states. `release` is called exactly once for every worktree that
>   `prepare` returned, on every exit.
> - **C1 gains `run_ended_at`,** stamped when a cell leaves a held state
>   (`ShadowCellState.stamps_run_ended_at`). The `credits_exhausted` hold reads it over
>   `CREDIT_WINDOW`, so the hold runs from when the allowance ran out.
> - **`aclose()` leaves no held cell:** it cancels every drive, then fails whatever this run
>   still holds with `cancelled_at_shutdown`.
> - **Failed and cap-excluded cells** emit `shadow_cell_ended`, not `shadow_cell_settled`.
> - **Settling has three entries:**
>   - `on_merge_finalized`, keyed on the payload's `task_id`;
>   - the settle sweep `shadow_eval.py::ShadowCoordinator.settle_observed`. The harness's
>     `shadow-settle` pass runs it before `expire`, every
>     `shadow_wiring.py::SHADOW_SETTLE_INTERVAL_SECS`. It settles each awaiting cell from
>     whatever reference is observable, by the same rule as the catch-up below: a landing
>     whose live notice was missed or cancelled at shutdown, or the non-landing settle that
>     row 5 needs. Per task it reads the event store once and the live record at most once.
>     An absent record (a deleted task) is not a cancellation: its cells expire;
>   - a late-reference catch-up when a run completes. It settles the cell against a landing
>     recorded since the cell opened, read from the event store (the sweep and the catch-up
>     both read `merge_finalized` and `train_merged`), else `reference_kind=none`
>     when the task's live record is `cancelled`. It never reads a run outcome from
>     `task_results`.
> - **Who writes `settled_at`:** only a transition into `settled`/`expired`
>   (`ShadowCellState.stamps_settled_at`, enforced in `run_store.py::RunStore.advance_shadow_cell`),
>   whose only callers are the settle path and `expire`. This structural rule replaces the
>   list of writer names in the ordering invariants above.
> - **A landing is `done`/`done_wip_recovery` with a `merge_sha`, or a train landing**
>   (task 7995, `EventStore.latest_train_landing`). `superseded` and the retryable merge states
>   settle nothing on their own; a superseded train member settles on its train's landing.
> - **`expire(now)` returns `ExpireSweep(expired, deferred)`,** capped at `EXPIRE_BATCH_LIMIT`.
> - **The storm pause is durable:** it is the `shadow_storm` row in runs.db, and the open
>   gate reads that row. `storm_state()` returns an advisory `StormState(paused, cause,
>   detail)`. Only the call that creates the pause escalates. `resume()` restarts every
>   storm window at `resumed_at`.
> - **The USD budget counts plan-basis model spend (decision 10);** the ratio still
>   compares a cell only against production's metered `cost_basis`.
> - **An unreadable production cost store** skips the ratio, but only for a bounded time:
>   after `COST_UNREADABLE_PAUSE` consecutive failed reads, it pauses with cause
>   `cost_unreadable`. The count is process-local.
> - **Consequence leg 1 is an `architect`-shape cell.** Leg 2 opens from its completed run
>   when `shadow_scoring.py::consequence_leg_warranted` holds, linked by `parent_cell_id`.
> - **The C4 rules** live in `orchestrator/shadow_scoring.py`. `score_architect_cell` scores an
>   `architect` cell and `score_implementer_cell` scores every other shape. The caller picks the
>   rule by shape.

### C3 — live fixture builder (`evals/live_fixture.py`)

```python
def build_live_fixture(task: dict, *, base_sha: str, project_root: Path,
                       plan: dict | None, verify_commands: dict[str, str],
                       shape: str, cell_id: str) -> dict
```

Returns a dict accepted unchanged by `runner.load_task`'s consumers: `id =
f"shadow_{task_id}_{cell_id}"` (also the `task_id` handed to `create_eval_worktree`),
`pre_task_commit = base_sha`, `task_definition` from the task record's
title/description/details, `plan` as given (production's for `implementer`, the candidate's
for consequence leg 2, `None` for architect legs), **no `reference`** at build time — plus
the wider optional key surface named in §Premise (`setup_commands`, `modules`, `name`,
`max_execute_iterations`, `max_review_cycles`, `judge_after_each_iteration`,
`max_architect_turns`, `adversarial`), each emitted or deliberately omitted rather than
silently dropped.

Invariants: `build_live_fixture` reads nothing from the live repo beyond its arguments — the
plan dict is passed **in** by the caller, read from
`<worktree_base>/.task-meta/<worktree_name>/plan.json` **[S8]**, and the base is the caller's,
never "HEAD now". A shape that requires a plan, called with none, **raises**: it must never
emit a plan-less fixture that would later score as a candidate decline, which would silently
convert a data-plumbing bug into a capability measurement (INV-11 `no-silent-fail-soft`).

### C4 — settle and scoring rules

| Shape | `reference_kind=landed` | `reference_kind=none` |
|---|---|---|
| `implementer`, `end-to-end`, consequence leg 2 | verify gates (below); judge vs `reference_sha` diff; composite as `compute_composite` | verify gates + review outcome only; `composite_score` left `None`, never 0.0 |
| `architect` | `terminal_kind`; `plan_quality` judged vs reference diff | `terminal_kind`; `score_plan_structure` only; `plan_quality=None` |

For the workflow shapes (task 11768), the final verify gates are production's scoped task
verify over the modules the diff touches, at the cell's final tip. A cell's verdict
(`shadow_scoring.py::CellVerdict`) is:

- **usable** only when the gates are green and the last decided (non-error) review round
  had no blocking issues and reviewed the final tree, the tree the cell ended on;
- **not usable** when the gates are red or unmeasured, whatever the review, or when the last
  decided review round had blocking issues, whatever the tip. A final gate still failing on
  infrastructure after production's retry window leaves the gates unmeasured, and so not
  usable. This is deliberate: production holds such a task rather than landing it, so the
  cell's work was not shown to be landable either;
- **unreviewed** when the gates are green but no decided review round passed on the final
  tree: none was decided, or the last one reviewed an earlier tree. An unreviewed cell is
  counted on its own and never paired.

**[S1]** Production's paired metrics for the same task are read through leaf α's two
accessors — `RunStore.get_task_outcome` over `task_results` for the outcome, and
`CostStore.task_invocation_cost` over `shared.cost_store`'s `invocations` ledger for cost.
Those are different owners in different packages that merely share the `runs.db` file, and
neither accessor exists on main today. Never from logs, never from SQL written at the call
site. A cell settles exactly once.

### C5 — report (`orchestrator eval-shadow report`)

Per `(shape, candidate)`: `pairs`, `unpaired`, `unreviewed`, `cap_excluded`, `stuck`,
`expired`, `failed`; `unreviewed` counts the cells C4 calls unreviewed, and `stuck` the
`cap_excluded` cells whose reason is `stuck`, which `cap_excluded` then leaves out. The
report parses a `cap_excluded` row's reason into `CellEndReason` and refuses a row whose
reason is none. A consequence line's leg-1 cells that never settled are split the same way. The
shape's primary outcome as paired mean difference with a 95% bootstrap CI; **both cost
columns** — `credits per usable outcome` and `$ per usable outcome`, for candidate and incumbent
— with **every imputed figure tagged at the point of display** (decision 16; a row whose
`cost_basis` is `subscription` has a modelled dollar figure, and if the display cannot carry the
tag it omits the dollar figure rather than printing it bare); `terminal_kind` split; and `n_min`
(contract: a line whose `pairs < n_min` is printed with an `UNDERPOWERED` tag, not hidden).
Machine form: `--json` emits the same rows, `cost_basis` included so a machine consumer can also
tell a measured cost from a modelled one. Each workflow cell's result JSON also carries
`active_secs`, `waited_secs` and `verify_wall_secs` (task 11768). Each `eval-shadow report` line also carries
its cells' landed-test shares, and `orchestrator eval-shadow landed-tests` prints the
per-arm-vs-control view of §"Production's landed tests (task 11772)".

All-settled section (task 7995), printed after the paired table, which stays the headline.
Its title is "all settled cells, referenced or not: usable over decided, unreviewed counted
apart (the paired table above is the headline)" and its columns are `shape`, `candidate`,
`incumbent`, `settled`, `unreviewed`, `usable` and `usable/decided`; the full report holds
every shape's lines in one table, so each row names its shape. It counts every
readable settled cell of the line, referenced or not, by C4's verdict; its rate is usable
over decided, where decided is settled minus unreviewed. `--json` carries it on each line as
`all_settled` `{settled, unreviewed, usable, usable_rate}`.

**The full report (task 5392).** `orchestrator eval-shadow report` with no `--shape` reports
the four phase shapes (implementer, architect, architect-consequence, end-to-end); `--shape`
narrows it to one, and `--shape steward` still prints the steward view. Its sections, in order:

1. headline: each arm against `shadow_eval.control`;
2. all-in cost per finished task (implementer; "All-in cost per finished task (task 11779)"
   below);
3. arm against arm;
4. block completeness;
5. against production (the paired table above), where the control's own line is
   control-against-production;
6. architect (leg 1);
7. per stratum;
8. all settled;
9. side-by-side judging (implementer, §"Blind side-by-side judging (task 11771)").

`orchestrator eval-shadow consequence-view --candidate <architect> --against <architect>` is
the Fable-as-architect gate view. Both commands take `--running-from`, `--running-before` and
`--served-model`, and both exit 1 when incomplete. `--served-model` keeps a consequence chain by
its leg 1's model, because the incumbent implementer serves every leg 2. The steward shape
refuses all three options, since its view reads no window. The machine form of both, and of the
judging dict `eval-shadow judge --json` prints, lives only in
`orchestrator/src/orchestrator/evals/shadow_report.schema.json`. The `UNDERPOWERED` tag stays
the one home of the `n_min` comparison
(`orchestrator/src/orchestrator/evals/shadow_figures.py::is_underpowered`); the arm comparisons
and the consequence view carry it too.

#### All-in cost per finished task (task 11779)

The measure the adoption gate reads (Leo's rulings, 2026-11-25): what production would pay
per finished task with each candidate as the implementer, against the control
(`shadow_eval.control`), printed right after the headline, implementer shape only. The view
states facts; **it makes no adopt decision** and prints no adopt wording.

**Population.** A candidate's line covers the tasks where it and the control both have a
decided scored cell (settled, readable, usable or not usable by C4): the headline's population,
one definition in `evals/shadow_arms.py::scored_by_arm`. Tasks with an unreviewed or unsettled
cell, or no control cell, are counted in `not shared`; a task whose cell lacks an input
(`role_usage`, `dispatched_models`, or `verify_wall_secs` when a sheet was read) is counted in
`unmeasured` with its cell id and left out of the figures, never priced as zero. The control's
own line covers all of its scored tasks and carries no ratio.

**The formula.** For an arm on task `t`, with `E` the escalation charge and `s` the level-2
share (both from the price sheet):

    direct(arm, t)      = sum over the cell's workflow roles, except the eval judge, of that
                          role's price on the basis + verify_wall_secs / 3600 x verify price
    control_all_in(t)   = direct(control, t)
                          + [control not usable on t] x (direct(control, t) + E x s)
    arm_all_in(t)       = direct(arm, t)
                          + [arm not usable on t] x (control_all_in(t) + E x s)
    all-in per finished task = sum over shared t of all_in(t) / N

Every shared task counts once: it is finished by the arm's own usable pass or by the fallback.
A failed cell's redo is the control's all-in cost on the same task plus the expected escalation
charge (`E` per implementer-caused level-2 escalation, times the share that reaches level 2).
Applied to the control itself that rule would recurse without end on a task the incumbent
fails, so the control's base case charges its failure one more control run plus `E x s`, and the
redo is taken to finish. A candidate that fails where the control also failed therefore pays for
the control's failure too.

**Excluded, and why.** The eval judge's spend (role `judge`,
`evals/metrics.py::CANDIDATE_WORKFLOW_ROLES[RoleUnderTest.JUDGE]`) is an instrument cost the
eval adds to every arm alike (§"Production's conditions (task 11768)"), not something production
would pay. Abandoned attempts are restarts of the eval coordinator, reported in their own
column, not the model's work. Every production workflow role the cell ran (implementer,
debugger, reviewer and any other) is included.

**Two bases, side by side on every line.**

- *List basis*: each role's recorded list dollars (`EvalMetrics.role_usage[role].cost_usd`)
  plus the verify term. A role whose `cost_source` is `unpriced_proxy` has no list price, so
  the cell is unpriced on this basis. A role whose `cost_source` is `mixed` across more than one
  dispatched model is unpriced too, on both bases, since the blend may hide an `unpriced_proxy`
  share; on one model `mixed` only blends cache-rate variants and keeps its price. A subscription arm's list dollars are modelled and carry
  `[imputed]` where printed (decision 16).
- *Plan basis*: what the operator's purchases make each role cost. How a role's model is bought
  is decided by ordered rules over tracked tables, never by a candidate's name
  (`evals/shadow_cell_pricing.py::purchase_of`):
  1. a credit-tariff model (`evals/credits.py::CREDIT_TARIFFS`): the row's `cost_credits` x the
     plan's dollars per credit, counted once per cell;
  2. a metered endpoint model (`evals/configs.py::CANDIDATE_ENDPOINT_PRICES`): pay as you go,
     at its metered (list) dollars;
  3. a codex-backend candidate model (`evals/configs.py::codex_pi_candidates`): the ChatGPT
     login, list dollars x weekly login price / measured weekly capacity in list dollars, and
     unpriced while that capacity is unmeasured. Codex arms can only run on the ChatGPT
     login: the API-key variables never reach the codex child, and a missing login refuses
     the spawn (task 14423), so the purchase is known;
  4. a model with its own weekly limit (`shared/usage_gate.py::scope_for` over
     `usage_cap.scoped_cap_models`, i.e. Fable): the Claude seat at the scoped rate, list dollars
     x weekly seat price / the scoped weekly limit. Caveat: this rule keys on the scoping
     config, which is also an enforcement kill switch (`[]` disables scoping). With scoping
     disabled, a Fable model in `routing.allowed_models` falls to rule 5 and is priced at the general
     seat rate, under-pricing it on the plan basis although what the subscription costs has not
     changed; read a plan-basis Fable figure with scoping disabled as a floor;
  5. a model in `routing.allowed_models`: the Claude seat, list dollars x (monthly seat price x
     currency rate x 12/52 / weekly limit in list dollars);
  6. anything else: unpriced, naming the model.

  A role dispatched on models bought differently is unpriced, naming the role.

**The unpriced rule.** One unpriced cell makes that line's basis unpriced; the report prints
`unpriced: <reason>` in that basis's columns, never a partial figure. The other basis is
unaffected.

**The ratio.** Candidate over control, `sum(arm_all_in) / sum(control_all_in)` over the shared
tasks (equal to the ratio of the per-finished-task means, since both are over the same `N`),
with a 90% percentile bootstrap interval resampling tasks (`evals/paired_stats.py::
bootstrap_ratio_of_sums`, seeded like its siblings). The `below 1` column says `yes` exactly
when the interval's upper end is below 1. Beside both bases the line carries the blind
side-by-side judging record against the control (task 11771) and both arms' landed-test shares
(task 11772), both over the line's own cells on its measured tasks; a record that cannot be read
is named in the machine form (`judging_unreadable`, `landed_unreadable`) and marks its column
`[N unreadable]`, never shrinking it silently. Active minutes per finished task, by the same
fallback rule, come last.

**The price sheet.** Prices are instance-specific, so they live outside the repo in a private
YAML: `$ORCH_EVAL_PRICE_SHEET`, else `$XDG_CONFIG_HOME/orchestrator/eval-price-sheet.yaml`,
else `~/.config/orchestrator/eval-price-sheet.yaml` (the directory resolved once, in
`orchestrator/operator_config_home.py`, shared with the verify-host roster); `orchestrator
eval-shadow report --price-sheet PATH` overrides both for one run. Its schema is
`evals/price_sheet.py`'s; `config/eval-price-sheet.example.yaml` shows its shape with
placeholder prices, and a test loads that example so the two cannot drift. The report has no
built-in prices, and reads the sheet only when the implementer shape is in the report:

- *missing sheet*: the plan basis is unavailable, with the reason naming the path; the list basis
  prints model spend plus fallback only, flagged partial, saying the verify and escalation terms
  are excluded because no sheet was read;
- *malformed sheet* (an unknown key, a non-positive price, a share outside [0, 1], an unordered
  window, an unknown credit plan, an empty or non-mapping document): an error naming the file
  and field, no report printed. It is never read as missing.

The section's preamble prints the sheet path it read, the escalation charge, the level-2 share
with its window and population, and the verify price. `--json` carries it as `all_in` (null for
a shape other than implementer); its one home is `evals/shadow_report.schema.json`.

**The level-2 share, measured** (read-only, 2026-12-16, from the main checkout's
`data/orchestrator/runs.db` and `data/escalations/`): **0.25 = 5 / 20**, window 2026-11-16
(inclusive) to 2026-12-16 (exclusive). Method:

- population: `dark_factory` rows of `task_results` with `execute_iterations > 0` (the
  implementer ran) and `outcome` `blocked` or `escalated`, `completed_at` in the window, one
  count per task id. `block_phase` cannot isolate an implementer failure (most `dark_factory`
  blocked rows since 2026-11-01 have `block_phase` plan, merge or NULL), so `execute_iterations`
  stands in for it;
- numerator: those tasks with an escalation record (`data/escalations/*.json` and its dated
  `archive/` subdirectories) for that `task_id` whose `category` is `task_failure` or
  `review_issues` and that reached level 2: its own `level` is 2, or its id is in the `members`
  of a level-2 record.

The population is small, so the share is coarse; re-measure it the same way and copy the
result, with its window, into the private sheet. The example sheet carries this measured value.

### C6 — config (`ShadowEvalConfig`, green-tier hot-reloadable, under `shadow_eval:`)

`enabled` (default **false**), `sample_rate` (0..1, the probability a task is sampled),
`shapes` (enabled set), `candidates` (list of `EvalConfig` names, optionally
`<name>@<variant>`), `end_to_end_candidates`, `control` (default none; the incumbent
control arm, which must be listed in `candidates`, decision 8),
`consequence_implementer` (`implementer-opus-xhigh-control` — the `EvalConfig` name of the
incumbent implementer consequence leg 2 runs, resolved when the leg runs),
`daily_budget_usd` (50.0 — plan-basis model spend over the trailing 24h, decision 10;
the `auto_eval_redo_budget_usd` budget
semantics, but **[S2]** *not* its reload tier: that field is restart-only, so `shadow_eval`
is made green-tier by an explicit `_submodel_leaf_paths('shadow_eval', ShadowEvalConfig)`
entry in `config.py::RELOADABLE_FIELDS`),
`settle_deadline_hours` (168), `failure_streak_pause` (5), `cost_ratio_ceiling` (3.0),
`n_min` (12, provisional — see Open questions), `seed`,
`stuck_active_hours` (24.0; a workflow cell's active-time budget, decision 6, which the
config refuses when it is shorter than `config.py::production_work_limit_secs`).
The retired keys `max_concurrent` (decision 7) and `candidate_sample_rates` (decision 8)
are rejected when the config loads (task 11756).

## Boundary-test sketch (H) — the integration-gate signal

| # | Scenario | Preconditions | Postconditions |
|---|---|---|---|
| 1 | Implementer cell opens on PLAN exit | `enabled`, candidate sampled in, plan.json present, isolation landed | one `shadow_cells` row `opened`, its `worktree_path` set to a **detached** eval worktree at `branch_base_sha`; fixture `plan` equal to plan.json as it stood at the PLAN → EXECUTE edge, with its items reopened |
| 2 | Sampled-out task opens nothing | hash outside `sample_rate` | no row; one `shadow_cell_skipped(reason=sampled_out)` per candidate of the block |
| 3 | Isolation not landed | 4757 or 3096 absent (probe: invocation kwargs lack `strict_mcp_config=True`) | no cell; `skipped(reason=isolation_unavailable)`; coordinator `storm_state.paused=False` |
| 4 | Production lands | cell `awaiting_reference`; `merge_finalized(state=done, merge_sha=X)` | cell `settled`, `reference_kind=landed`, `reference_sha=X`; result JSON path set; one `shadow_cell_settled` |
| 5 | Production blocks and is cancelled | cell awaiting; `merge_finalized` never fires; task status `cancelled` observed in its live record, by the `settle_observed` sweep or the completion catch-up | cell `settled`, `reference_kind=none`, `composite_score=None` |
| 6 | Deadline passes | cell awaiting; `now > settle_deadline` | `expire()` → state `expired`, reason `settle_deadline`; never re-opened |
| 7 | Cap hit mid-cell (re-bound 2026-11-25 to rows 7a–7d by decision 6's amendment; executed by `orchestrator/tests/test_shadow_live_boundary.py::TestRow7CapsWaitLikeProduction`) | see 7a–7d | production's invocations and `TaskReport` are unaffected in every one of 7a–7d |
| 7a | Claude-pool cap, another account open | the borrowed gate has two accounts; the cell's first implementer session is capped on account A, with a resumable transcript | exactly one further implementer invocation, on account B, resuming that session; the cell ends `awaiting_reference`, not `cap_excluded` |
| 7b | Non-pool candidate on a frozen Claude pool | a codex candidate; every pool account capped | the codex implementer dispatches at once, with no pool token; the cell's Claude-backed judge waits for the pool's reset, as production's would; the cell completes |
| 7c | Cap-wait sanity bound spent | the cell's implementer invocation raises `AllAccountsCappedException` | `cap_excluded`, reason `usage_cap` |
| 7d | Unclassified provider limit | an endpoint candidate's implementer fails with HTTP 429 | `cap_excluded`, reason `provider_limit`; counts in no failure streak |
| 7e | Codex ChatGPT login absent (task 14423; not in `TestRow7CapsWaitLikeProduction`, executed by `orchestrator/tests/test_eval_shadow_runner.py::test_a_codex_cell_that_failed_without_its_login_ends_chatgpt_login_absent`, `orchestrator/tests/test_eval_shadow_runner.py::test_a_real_codex_cell_refused_its_login_at_dispatch_ends_chatgpt_login_absent` and `orchestrator/tests/test_shadow_coordinator.py::test_a_login_absent_run_neither_extends_nor_breaks_the_failure_streak`) | a codex candidate's run ends short of done while `$CODEX_HOME/auth.json` holds no ChatGPT login | `cap_excluded`, reason `chatgpt_login_absent`; counts in no failure streak |
| 8 | Host saturated | `saturated()` true at trigger | `skipped(reason=host_saturated)`; production dispatch proceeds |
| 9 | Consequence leg 2 | leg-1 architect cell produced a plan with `plan_steps>0` | a second cell, `plan_source=candidate`, incumbent implementer config, same `base_sha`; leg 1 and leg 2 rows linked by the `parent_cell_id` **column** — never a `cell_id` string prefix (heuristic 12; INV-1) |
| 10 | Consequence leg 1 declines | leg-1 `terminal_kind` is a decline | **no** leg 2; leg 1 settles with the decline recorded; report counts it in the `terminal_kind` split |
| 11 | Storm escape | five consecutive `failed`/`expired` cells | `storm_state.paused=True`; exactly one escalation filed; subsequent triggers `skipped(reason=paused)` |
| 12 | Report renders from rows only | rows present, result JSON deleted for one cell | report prints the row with `result_missing`, exit non-zero; no log-scrape |
| 13 | A cell can never reach the merge lane **[S5]** | a cell has run; its worktree is under `<root>-eval-worktrees/`, a sibling of `project_root` | two limbs, both **executed**, not read from prose: (i) **no ref exists** — `create_eval_worktree` is `git worktree add --detach`, so there is nothing to enqueue and no `merge_request` is ever filed; (ii) the coordinator module imports no merge client. No reaper exclusion is added: all four reapers already filter on `wt.parent == worktree_base` (`.worktrees`), which the eval root is not under |
| 14 | Runner failure is contained | the shape runner raises | cell `failed` with exception class in `reason`; the production slot's `TaskReport` is unchanged |
| 15 | One-step variant is honoured | candidate `X@one-step`, a plan with N pending steps | the cell's config carries `implementer_brief_variant=one-step`; every implementer invocation's brief names exactly one step; on a clean run `iterations == N`, and each iteration-log entry's `steps_completed` **list has length exactly 1** — the field is a list computed as a set difference, so this is the property ν *establishes*, not one today's mechanism has **[S3]**; the iteration cap equals `N + prerequisites + slack`, computed against the same `- progress_resume_total` adjustment the existing cap check uses |

## Decomposition plan

**Filed 2026-09-11 as tasks 5382–5395**, all `pending`, 21 dependency edges. Leaf sizing
follows the overlay bands (300–1,500 LOC, ≤10–12 files). Greek labels below carry their real
ids. **G7** notes are inline. Every leaf cites `docs/code-quality.md` heuristics in its brief
where they bind (small function scopes and stateless interactions for the coordinator; SPOT
for the reason vocabulary). Per-leaf capability→evidence bindings:
`plans/live-shadow-eval-prd.capability-manifest.md` and its YAML sidecar.

**Phase 1 — foundation**

- **α — cell store, config, events and the production-metric accessors** *(leaf, task
  **5382**)*. `shadow_cells` table and `ShadowCell` dataclass in `run_store.py` (extend the
  `_SCHEMA` constant — `CREATE TABLE IF NOT EXISTS` is idempotent, so a new *table* needs no
  `_migrate_*` helper), including the `parent_cell_id` and `worktree_path` columns and `run_id`;
  `ShadowEvalConfig` in `config.py` registered green-tier via
  `_submodel_leaf_paths('shadow_eval', ShadowEvalConfig)` **[S2]**;
  `EventType.shadow_cell_opened/skipped/settled` with the closed reason vocabulary as an enum
  (INV-1: the vocabulary is a schema, not prose); the additive `EvalMetrics.shadow_cell_id` /
  `reference_kind` fields; and **[S1]** the two accessors production's paired metrics are read
  through — `RunStore.get_task_outcome` over `task_results` and
  `CostStore.task_invocation_cost` over `shared.cost_store`'s `invocations`, the latter also
  retiring the hand-written SQL in `harness.py::Harness._auto_eval_budget_used_24h` (SPOT).
  **Signal:** `orchestrator check-config` accepts a `shadow_eval:` block with no unknown-key
  finding (it walks raw YAML through `config.py::census_config_keys`, and `OrchestratorConfig`
  is `extra='ignore'`, so an unregistered block exits 1 — the signal is real, not tautological);
  a hermetic test inserts a row through `RunStore` and reads it back including `parent_cell_id`
  and `worktree_path`; `reload_config` reports `shadow_eval.*` under `applied`; both accessors
  return production's recorded outcome and invocation cost for a seeded task. Modules:
  `orchestrator`, `shared`. Prereqs: none.
- **β — live fixture builder** *(leaf, task **5383**)*.
  `evals/live_fixture.py::build_live_fixture` reusing `task_sampler`'s
  `default_verify_commands` and stratum classifiers. **Signal:** for a synthetic task record +
  plan dict, the emitted fixture round-trips through `runner.load_task`'s consumers and
  `build_eval_orch_config` without error; the builder is proven argument-pure by a test running
  it against a temp dir with no git repo; and a plan-requiring shape called with `plan=None`
  **raises** rather than emitting a plan-less fixture (INV-11). Modules: `orchestrator/evals`.
  Prereqs: none.
- **γ — candidate slate refresh** *(leaf, independent, task **5384**)*. Update
  `evals/configs.py` model ids, base URLs, `CANDIDATE_ENDPOINT_PRICES` and `CODEX_RUST_MODEL`
  to the slate settled in decision 12, retire the 2026-03-19 `codex-gpt54*` / `gemini-*`
  entries from `EVAL_CONFIGS`, and author both Z.ai endpoint constants plus a startup probe
  that fails loudly. **[S7] Signal:** a **new literal slate pin** asserts each candidate's exact
  model string and its `input_per_1m`/`output_per_1m` and goes RED on a stale or placeholder id
  — the existing bundle tests assert against the constants they protect and cannot do this;
  `get_config_by_name` resolves every new name; `claude_endpoint_price_table()` has a priced
  entry for every non-incumbent model. G7: `guards-exercise-behaviour` — the pin is the
  mechanism, not prose about it. Modules: `orchestrator/evals`, `orchestrator/tests`.
  Prereqs: none.
- **ν — one-step implementer brief variant** *(leaf, task **5385**)*.
  `implementer_brief_variant` per-role config knob (green tier; default `whole-plan`), the
  `one-step` branch in `briefing.py::build_implementer_prompt`, bound scaling in
  `_execute_iterations` (subtracting `progress_resume_total`, as the existing cap check does)
  and the per-invocation implementer `max_turns`/`budget_usd` under the variant,
  `EvalConfig.harness_variant` plus the `<name>@<variant>` resolver in `get_config_by_name`
  (which must split the suffix *before* the linear scan and **refuse** an unknown variant rather
  than fall through to `None` — INV-11), and `build_eval_orch_config` mapping the field onto the
  knob. **Signal:** boundary row 15 executed against a real `TaskWorkflow` in eval mode on a
  synthetic 3-step plan; with the knob at its default the rendered brief and every bound are
  byte-identical to today's (the parity tripwire). G7: `contracts-machine-checked` — the variant
  is a validated enum, not prose in the brief. Modules: `orchestrator`, `orchestrator/agents`,
  `orchestrator/evals`. Prereqs: α, γ (both edit files ν also edits — real edges, not advisory).
- **δ — shadow invocation profile** *(leaf, task **5386**)*. `build_shadow_orch_config` =
  `build_eval_orch_config` + `strict_mcp_config=True` + null memory endpoint; **[S6]** the
  `sandbox_modules` plumbing that makes landlock actually engage for implementer legs (no eval
  call site passes it today); plus the **deterministic isolation probe** the coordinator consults
  (row 3): a check that the invocation kwargs a shadow cell would send carry strict MCP and that
  3096's eval-lane escalation containment is active. The probe must inspect the built invocation,
  never a task status — 4757 and 3096 are both still pending (INV-3). **Signal:** a test builds
  the profile and asserts the kwargs carry strict MCP, the null memory endpoint and
  `sandbox_modules`; with 4757/3096 absent the probe returns `isolation_unavailable`. G7:
  `guards-exercise-behaviour` — the probe inspects the built invocation, not a docstring.
  Modules: `orchestrator/evals`, `orchestrator/agents`. Prereqs: α, ν. Depends
  (out-of-batch): **4757**, **3096**.

  > **As built (task 5386).** Where this bullet and the code differ, the code is authoritative.
  >
  > - **The S6 gate** was `orchestrator/src/orchestrator/evals/runner.py::build_eval_orch_config`'s
  >   `sandbox: SandboxConfig(enabled=False)`, not a missing kwarg. `TaskWorkflow._invoke`
  >   already forwards `sandbox_modules`/`sandbox_extras` once the sandbox is enabled, through
  >   `orchestrator/src/orchestrator/agents/invocation_scope.py::invocation_scope`, so
  >   `agents/invoke.py` is unchanged.
  > - **The profile** is `orchestrator/src/orchestrator/evals/shadow_invocation.py::build_shadow_orch_config`.
  >   Strict MCP and the null memory endpoint are inherited from `EVAL_PROFILE`, not re-set.
  >   `run_eval` and `run_end_to_end` take it as `orch_config_builder`.
  > - **ε2 (task 5388) runs a shadow cell only through**
  >   `orchestrator/src/orchestrator/evals/shadow_invocation.py::run_shadow_eval` or `::run_shadow_end_to_end`.
  >   Both fix that builder, so the profile the probe checks is the profile the cell runs under.
  > - **The coordinator's isolation dep** is
  >   `orchestrator/src/orchestrator/evals/shadow_isolation.py::shadow_isolation_available`. Its
  >   findings come from `probe_isolation` over the legs `shadow_leg_invocations` builds, and a
  >   probe that cannot build its legs fails closed. Beyond strict MCP, memory and containment, it
  >   also refuses a sandboxed leg whose backend resolves to `none` (`sandbox_unwrapped`). It refuses
  >   any leg carrying an MCP server that is not spawned per invocation (`live_mcp_server`). A
  >   workflow leg's servers come from
  >   `orchestrator/src/orchestrator/workflow.py::compose_invocation_mcp_config`, the composition
  >   `TaskWorkflow._invoke` dispatches with.

- **ω — ZCode harness arm** *(leaf, probe-gated, task **5399**)*. **Stage 1 is a gate:** probe
  whether ZCode can be driven by the eval runner at all — a headless/non-interactive invocation,
  MCP server config (the implementer leg calls `mark_step_done`), an argument targeting the
  cell's detached eval worktree, and a per-invocation turn/cost bound. ZCode is documented as a
  *desktop* ADE, so the first two are genuinely in doubt. **If either is absent, stop**: land the
  finding as a committed note under `plans/` and escalate for a ruling on an alternative harness
  (the Coding Plan also supports OpenCode and Cline, both CLI-shaped). An unbuildable arm is a
  real answer; what must not happen is a reader unable to tell "measured impossible" from "not
  done" (INV-11). **Stage 2, conditional:** `_invoke_zcode` as a fifth arm of
  `agents/invoke.py`'s existing backend dispatch, plus a `glm-5.3` candidate with
  `backend='zcode'` against the Coding Plan endpoint — **with the same model on the Claude
  harness as its mandatory paired control** (the `pi-sonnet-control` pattern inverted). **Signal:**
  whichever branch fires, executed — the committed probe finding plus escalation, or a cell for
  the ZCode candidate running through `run_eval` against a real fixture alongside its
  Claude-harness control over the same fixture. Modules: `orchestrator/agents`,
  `orchestrator/evals`, `plans/`. Prereqs: γ (slate constants + Coding Plan endpoint), δ (same
  file: `agents/invoke.py`).

**Phase 2 — vertical slice (the integration gate)**

- **ε1 — coordinator core** *(leaf, task **5387**)*. `orchestrator/shadow_eval.py`:
  `should_open` (pure), the cell state machine, `expire` (bounded, naming what it deferred),
  **`reconcile_on_start`**, storm state, settle rules (C4) as pure functions over `EvalMetrics`
  and a reference. Hermetic tests cover rows 2, 5, 6, 10, 11 with an injected clock and a fake
  runner. G7: `holds-owned-and-bounded` — every awaiting cell has `owner` and `settle_deadline`;
  `status-matches-liveness` — no row stays non-terminal across a restart;
  `no-silent-fail-soft` — every non-open is a reason; `loop-thread-occupancy-bounded` — the
  expiry sweep is capped. **Signal:** the state-machine tests; a property test that `should_open`
  is deterministic in its inputs; and a restart-orphan test showing an `opened`/`running` row
  from a dead run reconciles to `failed` with `reason=orphaned_by_restart`. Modules:
  `orchestrator`. Prereqs: α.
- **ε2 — harness wiring + implementer shape, end to end** *(integration gate, task **5388**)*.
  Hook `on_phase` into `workflow.py::TaskWorkflow._enter_phase`, the sole emitter of both phase
  events (the only pre-existing seam is `_await_cancellable`'s `on_soft_cancel`; this adds the
  first observer). **[S4]** Hook `on_merge_finalized` as a further
  `req.result.add_done_callback` in `merge_queue.py::enqueue_merge_request`, where two already
  coexist — the event itself has no in-process consumer outside the merge worker. Create the
  detached eval worktree via `snapshots.py::create_eval_worktree`, run the `implementer` shape
  through `run_eval`, apply the PSI gate and `max_concurrent` checks, and set `cap_excluded` on
  a `detect_cap_hit` boolean. Its runner fills `CellRunOutcome.served_model` from the
  role-under-test invocation's `AgentResult.model_id` (also the `invocations.model_id` ledger
  column), leaving it `None` when absent (decision 12). **[S5]** Row 13 is re-bound: no reaper exclusion is added
  (structurally unnecessary), and the "never reaches the lane" claim is proved by the absence of
  any ref plus the coordinator's lack of a merge client — G6 branch 4, executed rather than
  asserted. **Signal: boundary rows 1, 3, 4, 7, 8, 13, 14, 15 executed against a real
  `TaskWorkflow` in eval mode** (the revival's `build_workflow` factory), with the production
  slot's `TaskReport` asserted unchanged. G7: `status-matches-liveness` — a cell whose runner
  dies writes `failed` through the coordinator before the slot returns;
  `loop-thread-occupancy-bounded` — the runner is awaited as a separate task, never inline in
  the slot. Modules: `orchestrator`, `orchestrator/evals`. Prereqs: β, δ, ε1, ν (row 15 runs as
  a shadow cell here).
- **θ1 — minimal report** *(leaf, task **5389**)*. `eval-shadow report` over the `implementer`
  shape: pairs, paired mean difference with bootstrap CI, `$ per usable`, counts,
  `UNDERPOWERED` tag, `--json`. Row 12. The CLI is **click** and every existing `eval*` command
  is a flat sibling, so `eval-shadow` is a new sub-group; nothing pins the command set.
  **Signal:** against a seeded `shadow_cells` fixture the report prints the contracted columns
  and exits non-zero on a missing result JSON. Modules: `orchestrator/evals`,
  `orchestrator/cli`. Prereqs: α (rows), ε1 (settle rules).

**Phase 3 — the remaining shapes**

- **ζ — architect and architect-consequence shapes** *(leaf, task **5390**)*. Trigger on
  `phase_enter(PLAN)`; leg 1 through `run_architect_eval` with `terminal_kind`; leg 2 opened
  only on `plan_steps>0`, through `run_eval` with `plan_source=candidate` and the incumbent
  implementer, **linked to leg 1 by the `parent_cell_id` column**; rows 9 and 10. **Signal:**
  rows 9–10 executed end to end; the report shows the consequence shape with leg-2 outcomes
  paired against production's implementer metrics for the same task. G7:
  `contracts-machine-checked` — the leg link is a column, not a string convention. Modules:
  `orchestrator`, `orchestrator/evals`. Prereqs: ε2, θ1.

  > **As built (task 5390).** Where this bullet and the code differ, the code is authoritative.
  >
  > - **Leg 1** runs through `orchestrator/src/orchestrator/evals/shadow_architect_runner.py::ArchitectShadowRunner`,
  >   via `orchestrator/src/orchestrator/evals/shadow_invocation.py::run_shadow_architect_eval`, at
  >   production's `max_turns.architect`.
  > - **Leg 2** runs through `orchestrator/src/orchestrator/evals/shadow_runner.py::ConsequenceShadowRunner`,
  >   with the incumbent named by `orchestrator/src/orchestrator/config.py::ShadowEvalConfig.consequence_implementer`.
  > - **A candidate opens only the shapes that put its `EvalConfig.role` under test**
  >   (`orchestrator/src/orchestrator/shadow_open_policy.py::shape_admits`).
  > - **Leg 2 is not re-sampled:** it inherits leg 1's draw
  >   (`orchestrator/src/orchestrator/shadow_open_policy.py::_sampled_out`).
  > - **The consequence report line's `terminal_kind` split** is taken over the candidate's leg-1
  >   population, joined to leg 2 by `parent_cell_id`
  >   (`orchestrator/src/orchestrator/evals/shadow_report.py::_leg_one_terminal_kinds`).
  >   Leg-1 cells that ended `cap_excluded`, `expired` or `failed` have no terminal kind and are
  >   counted on the line as `leg_one_ended` (text: `leg1_<state>` in the `terminal_kind` column).
  > - **The consequence line's incumbent cost columns are biased:** production's spend is taken
  >   since leg 2 opened (`orchestrator/src/orchestrator/evals/shadow_report.py::_production_costs`),
  >   a window fitted to the implementer shape, so it can omit production's early implementer spend
  >   or include its architect spend. A follow-up (ticket `tkt_0RXZ8YE0BBTXKGRFYR5B6VAJ3C`) bounds
  >   it by role or phase.
  > - **Leg 2's row carries the incumbent implementer's cost basis,** the model it runs, whatever
  >   the architect's basis (task 14534, decision 16;
  >   `orchestrator/src/orchestrator/shadow_eval.py::ShadowCoordinator._maybe_open_leg_two`). An
  >   incumbent that does not resolve to an implementer-role config at leg-2 open opens no leg 2,
  >   and the coordinator emits a skip naming the architect, with detail `incumbent`
  >   (`orchestrator/src/orchestrator/shadow_eval.py::ShadowCoordinator._leg_two_incumbent`): an
  >   incumbent no config answers is `unknown_candidate`, carrying `resolver_error` when the
  >   resolver raised, and one of another role is `role_not_admitted`, carrying
  >   `incumbent_role`.
  > - **With leg 2 enabled, leg 1 refuses a cell whose incumbent does not resolve** before any spend
  >   (`orchestrator/src/orchestrator/evals/shadow_architect_runner.py::ArchitectShadowRunner.prepare`);
  >   leg 2 still checks it at use.
- **η — end-to-end shape** *(leaf, task **5391**)*. Through `run_end_to_end`, which already
  takes the two role configs separately, gated on `end_to_end_candidates`. **Signal:** a cell
  for a listed candidate runs both roles live and settles with `$/done` paired; an unlisted
  candidate is `skipped(reason=shape_disabled)`. Prereqs: ζ.

  > **As built (task 5391).** Where this bullet and the code differ, the code is authoritative.
  >
  > - **The runner** is `orchestrator/src/orchestrator/evals/shadow_runner.py::EndToEndShadowRunner`,
  >   via `orchestrator/src/orchestrator/evals/shadow_invocation.py::run_shadow_end_to_end`. Like
  >   every shadow runner it cuts the cell's worktree in `prepare()`, and `run_end_to_end` adopts
  >   it through its `worktree_path`. It hands the workflow no initial plan, so the architect plans
  >   live only because the worktree's lane root holds no plan.json: `run_end_to_end` refuses an
  >   adopted worktree that holds one, which its workflow would otherwise resume.
  > - **One candidate drives both roles:** the cell's architect and implementer are both the
  >   candidate's model, backend and effort. Pairing a candidate with an incumbent for the other
  >   role is the consequence instrument, not this one.
  > - **The admitted roles** are implementer and architect; a judge-role candidate opens no
  >   end-to-end cell (`orchestrator/src/orchestrator/shadow_open_policy.py::shape_admits`).
  > - **An unlisted candidate is refused by the open gate**
  >   (`orchestrator/src/orchestrator/shadow_open_policy.py::_shape_disabled`): every shape offers every
  >   candidate to the gate, so the refusal is a named `shadow_cell_skipped`, never a silent no-op.
  > - **The architect candidate's endpoint env** reaches the cell's architect through
  >   `role_env_overrides['architect']`, layered in
  >   `orchestrator/src/orchestrator/evals/fixture_agent_env.py::cell_role_env_overrides`; the
  >   workflow forwards `env_overrides` only to the implementer and debugger.
  > - **The report line's cost columns are whole-run dollars per done on both sides:** the cell
  >   opens at production's PLAN entry, so the `since=opened_at` window covers production's whole
  >   run (`orchestrator/src/orchestrator/evals/shadow_report.py::_production_costs`), as the
  >   cell's `cost_usd` covers its whole workflow.
- **θ2 — full report and the η-gate view** *(leaf, task **5392**)*. All shapes;
  `terminal_kind` split; per-stratum breakdown; observed pair variance and iterations-per-step;
  the `architect-consequence` view for `architect-fable-max` vs `architect-opus-max` that
  esc-3637-1 consumes. The report can split a candidate's cells by `served_model` and at a
  change date on `running_at` (decision 12). **Signal:** the report over a seeded multi-shape store matches a
  committed golden output rendered from that store (INV-10 tier 1: it executes the renderer);
  `--json` validates against a committed schema. Prereqs: ζ, η.

  > **As built (task 5392, 2026-12-16).** Where this bullet and the code differ, the code is authoritative.
  >
  > - **Layering, each layer importing only downward:** per-cell reads
  >   (`orchestrator/src/orchestrator/evals/shadow_cell_readings.py::read_shape_cells`), the
  >   figures every view prints (`orchestrator/src/orchestrator/evals/shadow_figures.py`), lines
  >   against production (`orchestrator/src/orchestrator/evals/shadow_report.py::summarise_against_production`),
  >   arm against arm (`orchestrator/src/orchestrator/evals/shadow_arms.py::compare_arms`), the
  >   consequence view (`orchestrator/src/orchestrator/evals/shadow_consequence_view.py::read_consequence_view`)
  >   and the one composer (`orchestrator/src/orchestrator/evals/shadow_full_report.py::read_full_report`).
  > - **The architect line** (`orchestrator/src/orchestrator/evals/shadow_report.py::ArchitectLine`)
  >   takes `planned` as its primary outcome, with `plan_quality` secondary. It has no production
  >   cost column, because production's architect spend cannot be separated from its other spend
  >   (ticket `tkt_0RXZ8YE0BBTXKGRFYR5B6VAJ3C`).
  > - **Decision 12's split** is delivered as filter options, not as separate segment axes:
  >   `orchestrator/src/orchestrator/evals/shadow_cell_readings.py::CellWindow`, set by
  >   `--running-from`, `--running-before` and `--served-model`.
  > - **A block** is a task with a cell or an arm skip of the shape. Each arm's missed blocks are
  >   counted by one `orchestrator/src/orchestrator/evals/shadow_arms.py::BlockGap`, with
  >   `lost_to_restarts` a gap of its own. A cell of the arm on the task decides the gap over any
  >   arm skip (`orchestrator/src/orchestrator/evals/shadow_arms.py::block_completeness`).
  > - **The consequence view's cost is all-in per chain**
  >   (`orchestrator/src/orchestrator/evals/shadow_consequence_view.py::ArmChain`): every leg-1
  >   and leg-2 cell's spend, declines and ended cells included, over the usable leg-2 outcomes.
  >   Abandoned spend (task 11773) is shown beside it and never folded into it.
  > - **The incumbent cost-per-usable divisor** was already numerically right: on a pair,
  >   production is usable, so the count of pairs equals production's usable outcomes. Both
  >   sides now go through `orchestrator/src/orchestrator/evals/shadow_figures.py::cost_per_outcome`,
  >   so the two columns are one quantity by construction rather than by coincidence.

**Phase 4 — operator gates and companion corrections**

The PRD originally carried a single κ. It is **split**: one task would hold an open L2 for the
whole campaign — a hold whose exit owner cannot yet act (INV-7) — and a deterministic
`before_done.kind='predicate'` cannot express "escalate when the data arrives", because
predicate mode is check-then-**done**-or-escalate, so a passing check closes the task silently
and resolving the escalation re-runs the check and re-escalates.

- **κ1 — campaign activation gate** *(deterministic pure gate; born-at-L2 for Leo; task
  **5393**)*. Leo rules the `sample_rate`, the candidate slate and the enabled shapes, then sets
  `shadow_eval` in both `/home/leo/src/dark-factory/dark-factory-orchestrator.yaml` and
  `/home/leo/src/reify/dark-factory-orchestrator.yaml` and hot-applies each with
  `reload_config`, reading the returned `applied` / `restart_required` dispositions rather than
  the top-level `reloaded` flag. **Signal:** the escalation is filed and resolved with
  `shadow_eval.*` confirmed `applied` on both running orchestrators. No production config change
  beyond enabling the measurement. Prereqs: θ2, ω (the slate Leo rules on must
  include, or knowingly exclude, the ZCode arm), and 4757/3096 landed (δ's probe is what tells
  the truth about that, not the task statuses).
- **κ2 — the η-gate ruling** *(deterministic pure gate with a `delayed` milestone of 14 days
  anchored on κ1 reaching `done`; task **5394**)*. The gate criterion is `pairs ≥ n_min` for the
  fable consequence shape — and that threshold has **one home**, the report's own `UNDERPOWERED`
  tag (C5); κ2 points at it rather than re-implementing the comparison (INV-9). Read the observed
  pair variance θ2 prints alongside it and state in the ruling what power the campaign actually
  had; if the view is still UNDERPOWERED at 14 days, extending the campaign is a legitimate
  ruling. **Signal:** the escalation filed with the report attached; Leo rules esc-3637-1 on it.
  No config flip. Prereqs: κ1.
- **λ — companion corrections** *(leaf, docs, `complexity='simple'`; task **5395**)*. Amend
  `eval-framework-revival-prd.md` decision 1 and status; append a dated pointer note under
  `fable-architect-trial-v2-prd.md`'s TERMINATED status blockquote, following that file's
  existing convention; add an `OPERATIONS.md` §"Shadow eval" — as **`## 7a.`**, following the
  existing `6a.` precedent, so no heading below it is renumbered; and add the
  retired-for-capability marker as a row in
  `orchestrator/src/orchestrator/evals/tasks_hard_v2/README.md`'s existing table (`evals/tasks/`
  has no README, and a one-line marker does not justify creating one). **Signal:** the four
  documents carry the dated pointers; no restated contract (INV-9). Prereqs: ε2.

**Later additions**

- **Production's landed tests** *(task **11772**, after task 11768)*. The pre-registered check
  of §"Production's landed tests (task 11772)", in five modules under
  `orchestrator/src/orchestrator/evals/`: `landed_test_records.py` (typed values and the one
  disposition rule), `landed_test_trees.py` (landed test files, test ids, blinded trees),
  `landed_test_llm.py` (the blinded adapter and auditor), `landed_test_check.py` (the
  procedure) and `landed_test_report.py` (the per-arm-vs-control report). **Signal:** for a
  seeded task, a candidate that renamed one function fails production's test unmodified and
  passes after an adaptation whose recorded edit changes only the call; an adaptation that
  changes an expected value is rejected by the sanity or audit step.
- **Blind side-by-side judging** *(task **11771**, after tasks 11768 and 11772)*. The
  pre-registered procedure of §"Blind side-by-side judging (task 11771)", in
  `orchestrator/src/orchestrator/evals/`: `judge.py` (the one blinded pairwise judge, with its
  opus and codex seats), `empty_repo.py` (the fresh empty repo codex runs in; the ChatGPT
  login is `invoke_agent`'s `codex_auth`, task 14423, which retired `chatgpt_login.py`),
  `shadow_judge_records.py` (typed records and the order and swap-sample rules),
  `shadow_judging.py` (population, blinded cases and the resumable run) and
  `shadow_judge_report.py` (the per-candidate-vs-control report), run by
  `orchestrator eval-shadow judge`. **Signal:** no judge prompt carries a model or candidate
  name, and the implementer-shape `eval-shadow report` prints each candidate's opus and sol
  tallies and the judges' agreement.

## Out of scope

- **Any production routing change.** A favourable report is evidence for a flip task
  under `adaptive-model-routing-prd.md`, filed by Leo's ruling.
- **Fixing `eval-ofat`'s candidate selector** (decision 12) and any further offline
  campaign; the offline runners are kept as the instrument this PRD drives, not as a
  screen.
- **The replay-frame work, task 4844** (4758 is `deferred`, coalesced into 4844 along with
  4765; 4844 is the live successor). It concerns the offline instrument; this PRD neither
  depends on nor closes it (Leo may re-disposition it once κ1/κ2 run).
- **vLLM / self-hosted serving**, the LME programme, the memory-eval programme.
- **Dashboard panels** for shadow cells — a follow-up once θ2's `--json` exists.
- **A shadow reviewer or judge shape.** The judge OFAT axis stays offline. The side-by-side
  judging of task 11771 is not a shape: it judges finished cells' stored artifacts offline.

## Open questions

Resolved at decompose on 2026-09-11 are struck through with their resolution; the rest stand.

1. ~~**Exact provider model strings and list prices for γ.**~~ **RESOLVED** (Leo, after a live
   market check on 2026-09-10) — see decision 12 for the settled slate. γ is authored with
   authoritative constants, not placeholders. **Endpoint also RESOLVED** (Leo, 2026-09-11): access is a
   **GLM Coding Plan**, so the constant is `https://api.z.ai/api/coding/paas/v4` (OpenAI protocol)
   or `https://api.z.ai/api/anthropic` (Anthropic protocol) — the general `/api/paas/v4` errors
   with a subscription key. γ keeps the startup probe as a cheap fail-loud assertion. The
   consequence — credit metering rather than token metering — is decision 16, not an open
   question.
2. **`n_min` calibration.** 12 pairs is a screen floor chosen for legibility, not a power
   calculation — **confirmed unchanged by Leo at decompose**. **Suggested resolution:** θ2
   prints the observed pair variance so κ2's ruling can state the power it had; recalibrate in a
   follow-up. **θ2 (task 5392) now prints it**: the `pair var` / `var` columns, and `variance`
   on every paired difference in `orchestrator/src/orchestrator/evals/shadow_report.schema.json`.
3. ~~**Where the coordinator reads production's paired metrics.**~~ **RESOLVED** — and the
   substrate was mis-stated when the question was written **[S1]**. The invocation ledger is
   `shared/src/shared/cost_store.py::CostStore`'s `invocations` table, not part of
   `run_store.py`, and neither store has a per-task outcome accessor today. Leaf α builds
   `RunStore.get_task_outcome` (outcome) and `CostStore.task_invocation_cost` (cost); ε1 and θ1
   read only through those.
4. **Settle-deadline default.** 168 h assumes production lands within a week; long
   `merge-deferred` holds may exceed it. **Suggested resolution:** keep 168 h, count
   `expired` in the report, revisit after κ2.

   **Expected yield (measured 2026-12-13, task 7995).** Population: tasks whose first
   `phase_enter` execute fell in the window; a task pairs when it lands, directly or through a
   train, within 168 h of that entry.

   | window (UTC, end exclusive) | n | paired | all-settled | pre-5388 rule | cells per 12 pairs (now / pre-5388) | landed after 168 h (median) | union-train share |
   |---|---|---|---|---|---|---|---|
   | 2026-10-18 – 2026-11-18 | 1,030 | 0.875 | 0.876 | 0.643 | 14 / 19 | 8.3% (199.7 h) | 12.8% |
   | 2026-11-06 – 2026-12-06 | 1,179 | 0.965 | 0.966 | 0.687 | 13 / 18 | 1.2% (259.1 h) | 0% |

   No landing in either window was an attributed solo passer. Without train landings, which
   the settle rule did not read before task 7995, the first window's paired yield is 0.747.
   Gate 5393 sizes the campaign from the paired yield. Script:
   `plans/live-shadow-eval-settle-yield-2026-12/measure_yield.py`, run as
   `.venv/bin/python -I plans/live-shadow-eval-settle-yield-2026-12/measure_yield.py
   --window-start 2026-11-06 --window-end 2026-12-06`.
5. ~~**Cross-project report aggregation.**~~ **RESOLVED** in θ1, task 5389: per-project
   `orchestrator eval-shadow report --config <project yaml>`, no merged view; the reasoning
   is in the θ1 CLI commit message.
6. ~~**Consequence leg 2 reviewer.**~~ **RESOLVED** in ζ, task 5390: leg 2 runs the reviewer,
   keeping `run_eval`'s default review cycles; boundary row 9 pins it. The cost reasoning is in
   the commit message of ζ's wiring step ("wiring binds one runner per shape; consequence leg 2
   runs the reviewer").
7. **One-step bound values.** The per-invocation `max_turns`/`budget_usd` under
   `one-step` and the iteration `slack`. **Suggested resolution:** turns and budget at
   one third of the whole-plan role defaults, slack of 3; ν records the chosen values
   with their basis and θ2 reports iterations-per-step so κ2 can recalibrate. **θ2 (task 5392)
   now prints it**: the `iter/step` column, and `iterations_per_step` on each line in
   `orchestrator/src/orchestrator/evals/shadow_report.schema.json`.
