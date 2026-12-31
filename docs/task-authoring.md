# Task Authoring Reference

Reference for anyone — human operator or agent — filing tasks into the
dark-factory orchestrator: the metadata fields a task can carry, what each
does, how the scheduler interprets it, and the validation rules enforced
at write time. Field shapes and behavior, not day-to-day operation (see
`OPERATIONS.md`), overall system shape (see `ARCHITECTURE.md`), or repo
orientation (see `README.md`). For decomposing a PRD into a task batch,
see `skills/prd/SKILL.md` — the primary producer of the batch-submission
pattern in §1 and §9.

Every field shape below is load-bearing: it mirrors the validated Pydantic
models in `shared/src/shared/task_metadata.py` (and, for delivered-checks,
`shared/src/shared/capability_manifest.py`) and the fused-memory/scheduler
code that reads them. Treat each table and fenced shape as the contract,
not a paraphrase.

---

## 1. How tasks enter the system

**All task operations go through fused-memory MCP tools** — never the
Taskmaster CLI or Taskmaster MCP server directly. Routing through
fused-memory is what makes the `TaskInterceptor` emit reconciliation
events for every state transition; a task created or transitioned any
other way is invisible to reconciliation and the legibility tooling that
depends on it.

### Two creation paths

**1. Ticket → curator (default, single-task path).** `submit_task`
persists a ticket (`{"ticket": "tkt_<id>"}`) and returns immediately. The
`TaskCurator` (an async worker) decides — dedupe, combine, or create — and
lands the result in the SQLite task backend. Callers follow up with
`resolve_ticket` to obtain the final `task_id`, polling or blocking.

**2. `planning_mode=True` → `commit_planning` (batch path).** For
decomposing a PRD into many cross-dependent tasks (`/prd` decompose),
`submit_task(planning_mode=True)` bypasses the curator and writes the task
directly in `deferred` status — one committed write, no transient
`pending` state — so the scheduler can't claim a sibling before the rest
of the batch and its dependency wiring exist. Once every task and
dependency is in place, `commit_planning(task_ids="42,43,44",
target_status="pending")` atomically flips the whole batch from
`deferred` to `pending` (or to `cancelled` to discard it) under one
per-project write lock, so the scheduler sees a coherent batch on its next
poll rather than picking up siblings one at a time. A `pending` commit
also indexes the batch into the curator's search corpus;
`deferred`/`cancelled` commits are never indexed.

Workflow agent roles (architect, implementer, steward, deep_reviewer) file
their own follow-up tasks the same way, fire-and-forget, via `submit_task`.

### Write-tagging convention

Every write operation (task or memory) should carry:

- **`project_id`** — the project's canonical id (e.g. `"dark_factory"`).
- **`agent_id`** — a descriptive identifier for the writer, e.g.
  `"claude-interactive"`, `"claude-task-7"`, `"reconciliation-stage-1"`.

### `project_root` threading

Every task tool call takes `project_root` — the absolute path to the
target project's checkout (e.g. `/home/leo/src/dark-factory`). It's how
fused-memory locates the right per-project task backend and write lock;
pass the same value consistently for a given project across a session.

### Filing into another project

When a filing's origin project differs from the project it goes into, the
`submit_task` MCP tool stamps it, ahead of the split between the two creation
paths
(`fused-memory/src/fused_memory/middleware/cross_project_provenance.py::with_cross_project_provenance`):

- `metadata.filed_from_project` is set to the origin project's id.
- The description is prefixed with one sentence naming both projects
  (`fused-memory/src/fused_memory/middleware/cross_project_provenance.py::cross_project_line`)
  and a blank line, so the filing never reads as the target project's own
  work.

The origin is the project of the in-flight reconciliation run named by
`metadata._causation_id`
(`fused-memory/src/fused_memory/reconciliation/harness.py::ReconciliationHarness.project_of_run`,
which matches a cycle's run id or the run id its executing stage was
handed). Failing that, it is the declared `metadata.filed_from_project`, so a
run's project outranks a conflicting declaration. The target is the known
project whose root is `project_root`, else the basename id of `project_root`
(`fused-memory/src/fused_memory/models/scope.py::resolve_project_id`). Both
are normalised. Nothing is stamped unless the origin is known and differs
from the target.

The §3.5 parent-edge rule reads the project a filing goes into differently:
it takes the basename id alone, never the known project's id. Today every
known project's declared id equals its basename id, so the two readings
agree. For a project whose declared id differs, they can disagree about
whether one filing is cross-project.

A filing with no description text gets the metadata stamp only. A
description that already opens with the sentence is not prefixed again.

Only the `submit_task` MCP tool stamps. It is the sole in-process caller of
`TaskInterceptor.submit_task`, so a direct in-process caller of the
interceptor gets no stamp: such a caller must apply
`with_cross_project_provenance` itself.

A stamp naming another project also means the filing gets no follow-up
parent edge (§3.5).

**Refiling a misfiled task** is not a cross-project filing. fused-memory's
`refile_task` (run through `/refile`) moves an existing task: it copies the
text into the destination, re-points the dependents and cancels the source.
The destination gets no provenance sentence and no `filed_from_project`. The
two tasks are linked by `metadata.cross_repo_refile_of` on the destination and
`metadata.refiled_as` on the source, each a `"<pid>:<id>"` ref
(`shared/src/shared/task_refile.py`), and the source is cancelled with the
`refiled` cancel kind (§9 "Retiring a task").

### `test_strategy` is closed — use `details`

Decided, not deferred. The `tasks.test_strategy` column is Taskmaster
inheritance and there is **no write path**: neither `submit_task` nor
`update_task` declares the field, `SqliteTaskBackend.add_task`'s INSERT binds
the literal `''` in that column's position rather than a parameter
(`fused-memory/src/fused_memory/backends/sqlite_task_backend.py::SqliteTaskBackend.add_task`),
and `SqliteTaskBackend.update_task` never adds it to its updatable columns. It
also reaches no orchestrator role — and, being unwritable, never will. Measured
2026-09-11 (task 5359): 24 tasks carry content, out of ~5,365; all 24 are
terminal, with ids in 24–1143, i.e. the pre-fused-memory Taskmaster-JSON era.

Put per-task test direction in **`details`** instead. That field IS writable by
both tools and IS rendered to the architect by
`orchestrator/src/orchestrator/agents/briefing.py::BriefingAssembler._format_task`.

The column is not dropped, and that is deliberate: a migration on a live store
would destroy those 24 rows of real historical content and shrink the
four-column hygiene scan at
`scripts/scan_task_toolcall_leaks.py::SCANNED_COLUMNS` — its one actual reader —
for no benefit, since an unwritable field is already inert.

---

## 2. Task statuses & transitions

**Vocabulary** (`shared/src/shared/task_statuses.py`):

```
pending, in-progress, blocked, deferred, review, merge-deferred, infra-hold, done, cancelled
```

- `TERMINAL = {done, cancelled}`
- `WORKFLOW_PRESERVE = TERMINAL ∪ {deferred, blocked, merge-deferred}`

Status transitions `done`, `blocked`, `cancelled`, and `deferred` trigger
targeted reconciliation automatically.

**Legal transitions** (`shared/src/shared/task_transitions.py`; every pair
is annotated with its call site in code — this is a summary, not the full
state machine. `task_transitions.py` is the authority; `ARCHITECTURE.md` §3.1
redraws the complete edge set from it, plus the
`WorkflowStateMachine`/`TaskInterceptor` enforcement layers.
`docs/task-escalation-state-spec.md` is the normative specification
of the task-status × escalation-state graph — which status a task must be in
while an escalation owns it, and what each recovery sweep must write):

```
pending ─dispatch→ in-progress ─merge→ done
in-progress ─block→ blocked ─re-pend→ pending
pending ─deterministic-gate(born-at-L2)→ blocked
in-progress ─park(train)→ merge-deferred → done/blocked/cancelled/pending
in-progress ─requeue→ pending
pending/in-progress/blocked → deferred (with a deferral record) → pending/done/blocked/cancelled
any non-terminal → cancelled
in-progress ⇄ infra-hold; in-progress ⇄ review
blocked ─resume(infra)→ in-progress
done/cancelled ─reopen (audit, requires reopen_reason)→ *
```

**`deferred` carries a record.** Entering `deferred` needs a `deferral`
saying what ends the hold (refused `deferral_required` without one), a
`submit_task(planning_mode=True)` birth is stamped `planning` by the server,
and every exit from `deferred` removes the record in the same write. See §9
"Deferring a task".

**`cancelled` carries a reason.** A cancel names its `cancel_reason`, and
leaving `cancelled` removes a stamped record in the same write. See §9
"Retiring a task".

Load-bearing enforcement of who may perform which transition lives in
fused-memory's `TaskInterceptor`, keyed by actor class — for example, a
reconciliation actor may never transition a task away from `in-progress`.
Within a live agent workflow, `set_task_status` is restricted to the
steward role; every other role drives status changes indirectly through
the workflow's own state machine.

### `done_provenance` requirement

Every `done` write must carry a `metadata.done_provenance` object naming
its `kind`. This is server-side schema-enforced and backstopped by a
`git merge-base --is-ancestor` check where applicable — a task cannot be
marked `done` on the strength of an unverified claim.

| `kind` | Meaning | Conditional requirements |
|---|---|---|
| `merged` | Landed via the normal merge queue | `commit` required |
| `found_on_main` | Discovered already on `main` (e.g. stranded-task recovery) | `commit` **and** `note` required; `stamped_at` written server-side (see below) |
| `deterministic-deploy` | `DeterministicRunner` cross-unit deploy completed | — |
| `deterministic-deploy-scheduled` | `DeterministicRunner` self-restart scheduled via detached `systemd-run`; dependents wait until the restart is verified (see `docs/deterministic-runner.md` §2) | — |
| `deterministic-deploy-unverified` | `DeterministicRunner` cross-unit deploy with no `before_done.target_unit`: the script exited 0 (or a human resolved its gate or failure); no unit was inspected or verified | — |
| `deterministic-gate` | A pure deterministic gate (no `before_done`) resolved | `escalation_id` **required on write** — cites the resolving gate escalation, recorded verbatim (no cross-service lookup); exempt from the phantom-done `metadata.files` check (`docs/deterministic-runner.md` §3) |
| `deterministic-milestone` | A `kind='predicate'` milestone check exited `0` | — |
| `operational-verified` | A `normal`-task no-code operational ask closed via a resolved escalation, not a merge | `escalation_id` **and** `note` required |

A `found_on_main` close can also file a pure gate for the task's unexecuted
host half: see §5, "Host-state mutation is deterministic work", "When nobody
filed it".

The per-kind contract has one home:
`shared/src/shared/task_metadata.py::DoneProvenance`. It holds the kind
vocabulary, the fields each kind requires, and the evidence fields a `done`
write records for each kind; the table above summarises it. Three rules hold
for every kind:

- **Blank means absent.** A whitespace-only value counts as missing, so
  `commit: "  "` fails a `commit` requirement. Surrounding whitespace is
  trimmed before the value is recorded.
- **Evidence is type-checked, not filtered.** A wrongly-typed field such as
  `pid: "abc"` or `fire_delay_secs: "soon"` refuses the whole write with
  `done_provenance_invalid`; it is not silently dropped. A well-typed field
  the kind does not record (for example `pid` on `merged`, or an
  `escalation_id` on a kind whose row above does not name it) is
  discarded, so cite a resolving escalation in `note` when the kind does
  not record one.
- **The `deterministic-gate` `escalation_id` requirement is write-time
  only.** New `done` writes must carry it, while stored blobs written before
  task 5241, which lack it, still read without a schema warning.

A caller that fails a caller bar below is refused on its identity before the
payload's shape is checked.

`operational-verified` is commitless like the `deterministic-*` kinds, so
it is likewise exempt from the reopen-freshness gate (which only inspects
`merged`/`found_on_main`). It is accepted only from non-recon-stage
callers, on both the fresh `done` transition and the same-status
`done`→`done` repair path — a recon stage may never self-authorize an
operational close.

The five `deterministic-*` kinds carry a caller bar of the same shape, with
two factors (PRD `plans/memory-auto-consolidation-prd.md` C5/D11, where the
rationale lives). They are accepted only from a caller whose resolved
identity matches a prefix in
`reconciliation.deterministic_provenance_allowed_agent_prefixes` — default
`['orchestrator']`, green-tier hot-reloadable, and an **empty list denies
every caller**, which is the incident kill switch. They are refused
**unconditionally** from a `recon-stage-` caller regardless of that list, so
granting the prefix cannot buy a recon stage the ability to self-authorize a
runner-stamped close. Both refusals carry
`error_type='DeterministicProvenanceCallerNotPermitted'`, on the fresh
`done` transition and the same-status repair path alike.

That identity is **self-reported**: it is whatever `agent_id` the caller
sends. fused-memory serves stateless HTTP (`server.stateless_http`, default
true), where a tool call carries no clientInfo, so the clientInfo fallback in
`fused-memory/src/fused_memory/server/tools.py::_resolve_identity` does not
fire. A caller that sends no `agent_id` therefore arrives unidentified and is
refused. That is why the orchestrator sends `agent_id='orchestrator'` on
every status write
(`orchestrator/src/orchestrator/scheduler.py::Scheduler.set_task_status`).
The bar therefore deters a cooperating caller; it is not a security boundary.
The residual — a deliberate spoof — is made *visible* rather than
prevented: every `done` write, accepted or refused, leaves a write-journal
row carrying the resolved caller and the provenance kind.

#### `stamped_at` (server-written, `found_on_main` only)

`found_on_main` stamps additionally carry `stamped_at`: an ISO-8601 UTC
timestamp recording **when the attribution was asserted**.

- **Never supply it.** It is written server-side by fused-memory's
  `_validate_done_provenance` chokepoint, which every `found_on_main`
  producer funnels through (the fresh `done` transition, the same-status
  repair seam, agent `set_task_status` calls, and the orchestrator's
  `Scheduler.mark_done`). A caller-supplied value is **discarded with a
  warning**, not rejected — rejecting would break the repair seam, which
  re-submits an already-stamped blob. A repair **refreshes** the stamp,
  which is correct: a repair is a fresh assertion of the attribution.
- **Scoped to `found_on_main`.** No other kind carries it. `merged`
  already has independent landing evidence (merge-queue journal +
  ancestor check + commit citation); `found_on_main` is the
  attribution-by-inference kind that lacked any record of *when* the
  inference was made.
- **Its absence is load-bearing.** `updatedAt` cannot answer "when was
  this asserted?" — any later write to the task bumps it. So stamps
  written before task 3576 landed have no `stamped_at`, and because every
  write through the chokepoint since then populates it, **absence proves
  the stamp predates 3576**. The soak-gate predicate
  (`fused-memory/scripts/check_found_on_main_spurious_rate.py`) uses
  exactly this to separate legacy backlog (`stamp_class=legacy` —
  reported but never gating) from genuinely new stamps
  (`stamp_class=fresh` — which gate). For that reason the field is
  optional, not conditionally required, and must stay that way.
- **Absent ≠ unparseable.** That argument turns on the field being
  *missing*. A `stamped_at` that is *present* but unparseable proves the
  opposite — a post-3576 write whose freshness merely cannot be read — so
  the predicate classes it `stamp_class=corrupt`, logs it at `WARNING`,
  and **gates** on it. Only `legacy` is exempt from gating; silently
  demoting a corrupt stamp would be a fail-open in exactly the direction
  the gate exists to catch.

### Terminal-task write freeze (recon-stage boundary)

Reconciliation-stage agents (`agent_id` prefixed `recon-stage-`) may **not**
write to a terminal (`done`/`cancelled`) task via `update_task`. The
server-side guard (`fused_memory.middleware.recon_write_policy`) rejects such a
write with `ReconTerminalWriteRejected`. Only three narrow, sanctioned
exemptions exist:

- **The same-status `done_provenance` repair seam** — `set_task_status(id,
  'done', done_provenance={...})` on an already-`done` task, routed to
  `TaskInterceptor._repair_done_provenance_same_status`. It writes
  `done_provenance` **only**, and validates it (`kind` enum + `git merge-base
  --is-ancestor`); it cannot touch any other field.
- **`CLEARABLE_ANNOTATION_KEYS` clears** — a merge-mode clear of an advisory
  annotation (e.g. `possible_scope_mismatch`). These stay clearable and stay
  **advisory**: `possible_scope_mismatch` has no behavioural consumer that can
  block anything, so clearing it costs no enforcement. The dispatch-time
  cross-repo gate (§3.2.1) deliberately has **no leg** for it; its two blocking
  legs read `metadata.cross_repo` and `metadata.files`, neither of which is
  clearable. The stamp's one remaining effect there is cosmetic — its
  `suggested_project` supplies the owner **name** in an escalation raised by one
  of those other legs.
- **`x_`-prefixed annotation adds** — a merge-mode add of forward-compat
  `x_`-namespaced annotation keys.

There is intentionally **no** recon-stage corrective path for load-bearing
string content fields (`details`, `description`, `title`, `prompt`,
`priority`, `dependencies`). This is a permanent, intentional **human-gate
boundary, not a bug**: unlike `done_provenance` — a structured, schema- and
git-ancestor-validated evidence field with a mechanical ground truth (the
commit SHA) whose same-status repair seam can therefore be safely
auto-authorized even for a recon-stage caller — these fields are free-form
prose whose "correct" replacement is a human judgment call, exactly what the
terminal-write human gate protects. A recon stage must never self-authorize
such a correction.

When a terminal task's `details` (or another content field) is stale or wrong,
**file a human-gated workaround task** to correct it rather than re-diagnosing
the `ReconTerminalWriteRejected` rejection. Both prior recurrences were
resolved this way: `autopilot_video` 544 was documented-as-artifact, and the
644/650 pair went through a human-gated workaround task.

---

## 3. Dependencies

### 3.1 Local dependencies

A bare integer `depends_on` (e.g. `"5"`) records the dependency in the
task's integer `dependencies` table — the original, same-project
mechanism. A task dispatches only once every local dependency reaches a
TERMINAL status (`done`/`cancelled`); an intra-atomic-train
`merge-deferred` sibling is also accepted as satisfying.

The store refuses an edge that would close a cycle.
`add_dependency(A, B)` and `update_task(A, dependencies=[…B…])` walk from
B over the local table at every status: a `done` or `cancelled` task's
edges count, so reopening it cannot revive a cycle. A refusal carries
`error_type` `DependencyCycle` and `cycle` `[A, B, …, A]`, and nothing is
written: remove one of the named edges rather than retrying the call.
Self-loops and missing ids are refused on both; `update_task` exempts a
missing id already stored for the task, since writing it back adds no
edge. The graph is local only:
qualified external deps (§3.2) are not walked. The rule's home is
`shared/src/shared/dependency_cycle.py`.

### 3.2 Cross-project external dependencies

A task can declare a dependency on a task in **another** project using the
qualified `"project_id:task_id"` form (e.g. `"dark_factory:42"`). When
`add_dependency` receives a `depends_on` value containing `:`, it routes
the dep to `metadata.external_deps` (a list of canonical
`"project_id:task_id"` strings) instead of the integer `dependencies`
table — no schema migration required.

```python
# Qualified form → appended to metadata.external_deps
add_dependency(
    id="<dependent_task_id>",
    depends_on="dark_factory:42",   # project_id:task_id
    project_root="<project_root>",
)
# Bare integer → existing integer dependencies table (unchanged)
add_dependency(id="<id>", depends_on=13, project_root="<project_root>")
```

The foreign target is **not** verified at write time; existence is
resolved at gate time.

**Resolution: `get_external_statuses`**

The scheduler resolves `metadata.external_deps` at each dispatch tick via
the read-only fused-memory tool `get_external_statuses(deps: list[str]) ->
dict[str, str]`. It takes a list of `"project_id:task_id"` strings, looks
each up in the shared fused-memory registry, and returns a status per dep.
Unresolvable deps return explicit sentinels:

| Sentinel | Meaning |
|---|---|
| `"unknown_project"` | `project_id` not in the registry |
| `"unknown_task"` | Project known; no top-level task with that id |
| `"malformed"` | Not parseable as `project_id:task_id` |

**Dispatch-time policy**

The gate lives in the **dependent's** scheduler only — it does not affect
the upstream project's orchestrator. External deps are checked at dispatch
time; they are not re-evaluated after a task has been dispatched.

| Resolved status | Scheduler action |
|---|---|
| `done` | Satisfied — counts toward dispatch |
| `cancelled` | Not satisfied → `_mark_blocked(escalate_to_human=True)` immediately |
| `unknown_project` / `unknown_task` / `malformed` | Not satisfied; grace period then escalate after repeated unresolved cycles |
| Any other live status (`pending`, `in-progress`, …) | Not satisfied; keep waiting |
| Resolver error (transient timeout / server hiccup) | Not satisfied this tick — fail-safe wait, no grace counter increment |

A task is dispatched only when **all** local deps **and** all
`metadata.external_deps` are `done`.

Deterministic deploy and gate tasks (§5) use this same dependency
mechanism, including cross-project deps. The older convention of filing
deploy capstones in `dark_factory` with a `dark_factory`-internal
dependency — a workaround for an external-dep gate bug since fixed — is
retired; use a `task_kind='deterministic'` deploy or gate task with normal
deps instead.

### 3.2.1 Cross-repo deliverables (`metadata.cross_repo`)

A **cross-repo deliverable** is a task filed under one project whose
declared `metadata.files` are **all** owned by **one other** project — so
the filing project's own branch is legitimately **empty**, because the
actual code change lands on the owning project's branch (the reify-task
5308 shape: a `reify` task declaring only `orchestrator/…` dark_factory
paths). Left unmarked, the orchestrator's pre-merge Decision-1 gate would
see every declared file "not touched" on the (empty) local branch and
false-flag the task as undelivered.

`metadata.cross_repo` (boolean) marks such a task, with the companion
`metadata.cross_repo_project` naming the owning project. You normally do
**not** set these by hand: the **fused-memory submit path auto-sets** them
when it detects the all-foreign shape, i.e. when **every** `metadata.files`
entry is owned by **one** other **registered** project **and the filing
project is itself registered**. Both sides of that relationship must be
registered projects — a cross-repo deliverable is a relationship between two
**known** projects, not a blanket allowance for any namespace to declare
another project's files. A submission from an **unregistered** filer, or one
that **mixes** local and foreign files, is **not** tagged and stays a hard
path-scope reject (the task-2206 anti-bypass guard is preserved).

Ownership of a **relative** `metadata.files` entry is resolved against the
filing project's own root first: an entry whose leading directory exists in
the filing project is that project's, even when another registered project
has a same-named top-level directory (a stream_touch `sessions/…` entry is
never credited to mission_control). Only an entry whose leading directory
exists solely in another project makes the task cross-repo; generic names
such as `docs/` or `src/` count for neither side. The rule has one home:
`fused-memory/src/fused_memory/middleware/project_prefix_registry.py::ProjectPrefixRegistry.attributed_owner`.

When the marker is present, the orchestrator pre-merge narrowing gate treats
the task as a cross-repo deliverable: instead of flagging "files not
touched" and forcing a dishonest plan-narrowing pass, it routes the merge
attempt to the terminal outcome `OutcomeKind.plan_files_cross_repo` and
blocks it on the **normal** ladder with `category='cross_repo_deliverable'`
and `suggested_action='verify_external_landing'` — an honest state naming
the real situation (verify the deliverable landed on the owning project's
branch) rather than the false "implementation has not delivered". The
orchestrator additionally honors an explicitly-set `metadata.cross_repo` for
the absolute-path-foreign shape it can classify without the registry.

**A marked task no longer reaches merge time at all.** As of task 3121 the
orchestrator also runs a **dispatch-time cross-repo admission gate**
(`orchestrator/src/orchestrator/cross_repo_gate.py`), in `Harness._run_slot`
just ahead of the D4 substrate gate and **before any agent spins up**. A task
is blocked there with `block_reason='cross_repo_misfile'` and an **L1
`scope_violation`** when **either** of exactly two legs fires:

- `metadata.cross_repo` is truthy — the **marker** leg. This is the submit
  path's own assertion that the declared files are owned elsewhere, so the L1
  states foreign ownership as fact and names the owner from
  `metadata.cross_repo_project` (falling back to a project name embedded in the
  marker string, then to `possible_scope_mismatch.suggested_project`).
- every entry in `metadata.files` is an **absolute** path resolving outside the
  orchestrator's `project_root` — the **containment** leg, which needs no
  registry. Containment proves only "outside this `project_root`": with no
  cross-project registry the gate cannot tell a sibling checkout from a path no
  project owns, so when nothing names an owner the L1 says exactly that and
  offers both remedies (refile under the owning project, **or** correct
  `metadata.files` to in-tree paths).

`metadata.possible_scope_mismatch` is **not** a third leg and cannot block a
dispatch. It is an advisory prose stamp that over-fires by design, and the
shape it actually carries — registry **prefixes** such as `orchestrator/`, not
file paths — is not classifiable by path containment at all. It already fires
its own advisory escalation at submit time; here it only supplies an owner
**name** when one of the two real legs has fired.

Metadata that is present but unreadable is a logged **SKIP** — dispatch
proceeds (an unparseable blob is not evidence of a misfile) but the gate says
loudly that it read nothing, so a skipped check never passes for a clean one.
Absent metadata is the ordinary shape and is silent. When one of the two legs
fired, the fix for the blocked task is to **refile it under the owning project**
(or correct its `metadata.files`), not to unblock it in place.

If the classifier itself raises, the gate fails **CLOSED**: the task is blocked
(same `block_reason='cross_repo_misfile'`) and an L1 is filed whose summary
starts `CROSS_REPO_UNVERIFIED` and states that nothing about the task's paths
was established. That L1's advice is the opposite of the refile advice: the fix
is in the orchestrator (fix the classifier or the metadata shape that crashed
it, then unblock the task), **not** a refile. Both renderings live in
`orchestrator/src/orchestrator/cross_repo_gate.py::block_escalation_text`.

The merge-time `OutcomeKind.plan_files_cross_repo` route above is unchanged
and still applies to a task that reaches merge by another path. It was
previously the *only* consumer of the cross-repo signal, which is why a task
whose branch never got built — the reify-5638 shape — used to reach the
architect, burn an agent, and land an L2 anyway.

The dispatch gate reads the task **as it stands at dispatch**, so a marker or
a `metadata.files` list stamped **after** creation (the `files_tagged_at`
shape of the retired module tagger's historical stamps) is honoured too — a
submit-time gate structurally cannot see those.

**Merely CITING another project's paths in prose is not a scope error.** A
task whose description references `orchestrator/src/foo.py` as evidence, as
a thing to mirror, or as prior art is created normally — the citation never
blocks anything. It can, however, attract the advisory annotation
`metadata.possible_scope_mismatch` (plus a non-blocking `scope_violation`
escalation an operator then has to read), because a prose scan cannot tell
"modifies X" from "mentions X".

The annotation stays advisory, and has **no** behavioural consumer: nothing
reads it to block, reject, requeue, or gate anything. Its escalation is the
whole of its effect. The dispatch-time gate above deliberately has no leg for
it — turning a false-positive advisory into a stalled task plus a spurious L1
would be strictly worse than leaving it advisory, and its `matched_paths` carry
registry **prefixes** (`orchestrator/`, `fused_memory/`) rather than file paths,
so there is no independent evidence available to confirm it against. The gate
does read its `suggested_project` to *name* an owner in an L1 its own legs
raised; that is cosmetic, not a trigger.

A **declared deliverable** can, so it is what the advisory is attributed on.
The annotation is suppressed when your declared deliverables attest local
work — meaning **both** of:

- at least one declared deliverable path is owned by the project you are
  filing into, **and**
- **no** declared deliverable path is owned by a *different* project.

Declare those paths in `metadata.files` (S10/OQ-9).

`metadata.modules` is retired: it is not read here, and a new submission
carrying it is rejected (see §8 Tier-A).

When both hold, the prose citation is treated as incidental and neither the
annotation nor the escalation fires. **Supplying accurate deliverable
metadata is therefore the supported way to keep a legitimately
cross-repo-*referencing* task quiet** — and it is worth doing regardless,
since the same fields drive scope assignment and the pre-merge delivery
gate. Declaring only *unowned* paths (`README.md`, `docs/x.md`) does **not**
count: that is no evidence of local work, so the advisory still fires.

For the residual case — a task that genuinely belongs here but can declare
no filer-owned deliverable at all — pass `routing_override_reason` (a
non-empty string) as a **top-level `submit_task` parameter**. It is the
pre-existing explicit bypass and skips the path-scope guards entirely, both
the advisory **and** the hard reject, so use it only when you are sure the
task belongs to the submitting project.

> **It is not a `metadata` key.** The only read is
> `kwargs.pop('routing_override_reason')` in `TaskInterceptor.submit_task`, so
> a caller who puts it inside `metadata` gets **no bypass at all** — the guard
> runs and rejects exactly as if nothing had been passed. (The confusion is
> understandable: the interceptor *writes* the key **into** metadata
> afterwards, as the audit record of the override it already honoured.)

Since task 3123 the bypass is **audited, not silent**: every use files a
`scope_violation` escalation (id prefix `esc-task-path-guard-override`) into
the filing project's queue, recording your reason, the project you filed
into, and the paths that would have been flagged. (Both are rendered into
operator views and agent briefings, so both are bounded: a runaway reason is
clipped with an explicit marker naming the length it dropped, and a long path
list is elided in the one-line summary while the detail keeps every entry.
Nothing of a normally-sized justification is lost.) It fires even when
the guard would have allowed the submission anyway — an override that turned
out unnecessary is exactly the signal worth having. Repeating one identical
justification folds into a single record rather than flooding the queue, so
the cost of a genuinely recurring legitimate override stays low.

None of this relaxes the rule above. A submission whose **`metadata.files`**
mix local and foreign entries is still a hard reject — attribution is
consulted only after that check has already passed, so a locally-owned entry
can never buy a mixed `files` list past it.

### 3.3 Delivered-check dependency gate (`metadata.delivered_checks`)

A **local** (same-project) dependency can additionally carry
`metadata.delivered_checks` — a list of check descriptors asserting that
the capability the dependency claims to deliver is actually present on the
committed `main` tree, not just that the task record reached a terminal
status. Every scheduler tick, `Scheduler._compute_delivered_check_cache`
sweeps every distinct TERMINAL (`done`/`cancelled`) local dependency
carrying this metadata against `main` and caches the result per
`(dep_task_id, main_sha)` — a capability landing on `main` self-heals the
very next tick with no operator action, since a new SHA prunes the stale
cache entry.

`metadata.delivered_checks` is the executable copy: the gate reads nothing
else, and a capability-manifest sidecar is the authored record it is synced
from. A producer whose checks the stamper copied also carries
`metadata.delivered_checks_stamp`
(`shared/src/shared/delivered_check.py::DeliveredChecksStamp`), the base
of that copy, with which the manifest re-sync tells a sidecar edit from a
task-record repair
(`fused-memory/src/fused_memory/server/manifest_resync.py`).

**Descriptor shape** (`shared.delivered_check.DeliveredCheckMeta`; the
per-kind fields are mutually exclusive and cross-validated):

```
{
  name: str,                      # required; names the capability in escalations
  kind: "grep" | "script" | "path",

  # kind="grep" — file CONTENTS, against the COMMITTED tree at `main` via
  # `git grep -E -e <pattern> <ref> [-- <paths...>]`
  pattern: str,                    # required iff kind="grep"

  # kind="path" — file EXISTENCE, against the COMMITTED tree at `main` via
  # `git ls-tree -r --full-tree --name-only <ref> -- <path>`, once per entry
  expect: "present" | "absent",    # required iff kind="grep" or kind="path"
  paths: [str],                    # optional SCOPE for kind="grep";
                                   # required and non-empty for kind="path",
                                   # where each entry must be repo-relative,
                                   # non-empty and free of ".." segments

  # kind="script" — evaluated against the WORKING CHECKOUT via
  # `<project_root>/<script> <args>`, bounded by timeout_secs
  script: str,                     # required iff kind="script"
  args: [str],                     # optional, kind="script" only
  timeout_secs: int,                # required (>0) iff kind="script"; warned above the sweep's `check_timeout_secs`

  # any kind — the dated claim a world-claim check rests on; never part of
  # the verdict (see "Dated premises on world-claim checks" below)
  premise: {stated: str, as_of: "YYYY-MM-DD"},  # optional, any kind

  # any kind — what the check asserts: a deliverable or a precondition
  # (see "Producer and substrate checks" below)
  role: "producer" | "substrate",  # optional, any kind; default producer
}
```

`grep` is the primary kind (reads exactly what's on `main`, immune to
working-checkout dirtiness). `path` reads the same committed tree but asserts
EXISTENCE rather than contents, and is CONJUNCTIVE over its `paths`: every
listed entry must exist for `expect: "present"`, every one must be gone for
`expect: "absent"`. `script` is the escape hatch for capabilities that can't
be expressed as either, at the cost of running against the working checkout
rather than a materialized `main` tree.

**Producer and substrate checks**

A check's `role` says what it asserts:

- A **producer** check (the default) asserts something this task delivers.
  It must fail at the authoring tree and pass once the producer lands. That
  is the one rule the 2x2 below enforces.
- A **substrate** check asserts a precondition the task relies on, never a
  deliverable, so it is green by design. Its sidecar capability's verdict
  must be `PASS`, and the schema enforces that
  (`shared/src/shared/capability_manifest.py::ManifestCapability`). Declare
  it `role: substrate`. The gate then requires it to be green at authoring
  and rejects it as `substrate_not_green` when it is not. The stamper and the
  manifest re-sync refuse to copy it, as they do every reject.

At runtime both roles gate alike. A substrate check that fails at runtime
held at authoring, so its failure is the precondition regressing; its
escalation carries no `AUTHORING DIAGNOSIS`. The specimen is the reify
clerk-seat refusal.

**Non-vacuity: a delivered_check must FAIL when you write it**

A sound `delivered_check` **fails at the authoring tree and passes once its
producer lands** — 0→N or N→0 across the task. That is the whole content of
the check: it is a claim about a *change*, and a check that cannot observe a
change observes nothing. Because `commit_planning` runs *before* the task
lands, `main` at that moment **is** the pre-task tree, so the property is
decidable at authoring time with nothing but the manifest and git. The lint
reads `main` — the ref the runtime gate reads
(`shared/src/shared/delivered_check_polarity.py::GATE_REF`) — never the
checkout's `HEAD`, which may sit on another branch; where `main` does not
resolve, every check is reported `unevaluable` rather than judged. For
producer checks:

| | `expect: present` | `expect: absent` |
|---|---|---|
| **matches at authoring** | rejected `vacuous_present` | healthy |
| **no match at authoring** | healthy | rejected `vacuous_absent` |

The table covers every kind that carries an `expect`. For `kind: "grep"`,
"matches" means the pattern matches; for `kind: "path"` it means every listed
path already exists — the gate's own conjunctive reading. `script` has no
`expect`, so it has no cell and is not linted for polarity; it is checked only
against the sweep bound (`timeout_above_sweep_bound`).

A check in a rejected cell is already green the day it is written: landing the
producer cannot change its verdict, so the dependent is dispatched as if
unguarded. The opposite failure is worse — a check that can *never* go green
blocks its dependent forever, and at runtime that is indistinguishable from a
genuinely undelivered capability.

**Reject codes** (all nine block; the `_self_referential` and `_comment_only`
entries are diagnostic refinements of `vacuous_present` for grep, not separate
gates):

| Code | What fired | Measured specimen |
|---|---|---|
| `vacuous_present` | `expect: present` check already passes at authoring (the pattern matches, or every listed path exists) | task **5799** asserted `present` for patterns its own diff was scoped to *remove* — necessarily present already, which is what made them removable; the wedge landed on dependent 5919 |
| `vacuous_present_self_referential` | the only matches are the descriptor's own `pattern:` line in a manifest | task **2863**'s `fable-architect-eval-decision`, whose first match was the sidecar declaring it |
| `vacuous_present_comment_only` | the only matches are comments, not code; in a markdown file only an HTML `<!--` comment line counts, and a heading or bullet is content | task **2792**'s `archive_task_transcripts`, matching one fossil comment in `git_ops.py` |
| `vacuous_absent` | `expect: absent` check already passes at authoring (the pattern does not match, or no listed path exists) | the mirror cell: nothing to remove, so the check is green before any work starts |
| `filename_shaped` | `kind: grep`, `expect: present` pattern has zero content matches and either names a tracked **filename**, or is exactly the basename or stem of a file the task declares in `metadata.files` inside the check's `paths` (the file need not exist yet); a `paths` naming nothing but that declared file is the `filename_self_scoped` warn instead | task **3536**'s `test_workflow_merge_gating_strand` — authored before 3536 created that module, and a test module does not mention its own name, so `git grep` (which reads *contents*) could never see it. The rejection names the `kind: "path"` descriptor that says what was meant (see *Choosing a descriptor*) |
| `shim_path` | a `kind: grep`, `expect: present` check whose `paths` names a `.py` file that rebinds `sys.modules[__name__]`: an alias shim, so the code it asserts lives elsewhere | task **5036** left `orchestrator/src/orchestrator/merge_queue.py`, `landing_evidence.py`, `merge_gates.py` and others as 12-line shims over `orchestrator/merge_lane/`, stranding checks of 2886, 2887, 4033, 4646–4648, 4651, 4652, 4830 and 5388 |
| `removed_path` | an `expect: present` grep or path check naming a path a mainline (first-parent) commit deleted or moved away; the message names that commit | the move-shaped twin of `shim_path`: the path can never reappear unless someone re-creates it |
| `substrate_not_green` | a `role: substrate` check does not hold at the authoring tree (the pattern or path it asserts present is missing, or the one it asserts absent is there) | a substrate check is green by design, so red at authoring means the precondition is absent (record the capability `FAIL`, or make it a producer check) or the descriptor is wrong |
| `unevaluable_descriptor` | git cannot evaluate the descriptor at a ref that resolves: an ERE `git grep -E` rejects (`foo(`, `a{1,99999}`), or an absolute, `..` or bad-magic pathspec. The finding carries git's own error line | at runtime the check is `ERRORED` on every pass and holds its dependent forever; measured on git 2.43, each of these exits 128 once `main` resolves |

**Warn codes** (reported, never blocking):

| Code | What fired | Why it is not a reject |
|---|---|---|
| `absent_overbroad` | an `expect: absent` pattern also matches files outside the task's declared `metadata.files` | genuinely undecidable at authoring time — task **3534**'s pattern legitimately matched inside the very file it owned. On a hard gate a false reject costs more than a missed catch. Specimen: SCP task **1205**, whose whole-package pattern also matched a `def` another stream keeps |
| `absent_overbroad_sibling` | every match of an `expect: absent` pattern outside the task's declared files is removed by another open task's own `expect: absent` check (it deletes the file, or retires the line) | the check goes green only after that task lands, which is an ordering the author may already have chosen. Add a dependency on the named task, or narrow `paths` |
| `present_anchor_moved_by_sibling` | another open task's `kind: path`, `expect: absent` check deletes a path (or a directory above it) that this `expect: present` check is scoped to | if that task lands first the check can never go green, but it may land second. Re-path the check to where the code will live, or order the tasks. Specimen: reify's moved-file corrections |
| `filename_self_scoped` | a `kind: grep`, `expect: present` pattern names a declared file and every `paths` entry IS that file, so the grep goes green only if the file names itself | true for a component or class that defines its own name, often false for a module or test file, and nothing at authoring time tells the two apart. Measured on SCP tasks 209, 448, 453, 470, 474 and 475; `consent_enums.py` is the shape where it fails. Prefer the symbol the producer defines, or `kind: "path"` |
| `timeout_above_sweep_bound` | a `kind: script` check declares `timeout_secs` above the default of the scheduler sweep's per-check bound, the orchestrator's `delivered_checks.check_timeout_secs`; that default lives in `shared/src/shared/delivered_check.py::DEFAULT_SWEEP_CHECK_TIMEOUT_SECS`. Under the default the sweep cuts a longer run off at the bound and reads it `ERRORED`, so the declared value is not reached | a large declared value does not make a script slow: reify task **5285** declares 300 and finishes in 2 s. Declare `timeout_secs` at or below the bound; if the script really needs longer, make it faster or split it. Specimen: reify task **6964**'s `gui-pass-carries-no-filterset` declared 600, ran 4 min 3 s, timed out on 235 sweeps and held 8951, 8953, 8954, 8955 and 11605 |

**The standing authoring preference.** Assert the **new** symbol positively
rather than banning the old one: `kind: grep`, `expect: present`, `pattern` = a
class, function or constant that does not exist yet, scoped with `paths` to the
files this task actually writes. That is the shape all three measured repairs
took, and it is the only shape the gate can observe going green. When the
capability IS a file's existence, use `kind: "path"` naming the file the task
creates (or, with `expect: absent`, deletes).

**Stale scope paths.** Every `paths` entry of an `expect: present` check must
name live code at `main`. A path that never existed is the normal
forward-looking state and is not flagged; only a `sys.modules` shim or a path
the mainline removed is (`shared/src/shared/delivered_check_scope.py`). A path
check on a shim is not stale, since the file exists. `expect: absent` checks are
left to the 2x2 and the audit's `vacuous_live_gate`: a dead scope makes them
pass, not wedge. Three enforcement points: the authoring lint (reject, also
named in the runtime `AUTHORING DIAGNOSIS`); the audit's STALE PATHS section
(below); and `scripts/tests/test_sidecar_delivered_check_scope.py`, a tripwire
over every tracked sidecar at `HEAD` that fails the mover's own verify. The
tripwire sees sidecars only; metadata-only descriptors are the audit's. Repair:
repath BOTH halves (sidecar and task record), or drop the descriptor; a task
that genuinely re-creates a removed file scopes a grep to its parent directory.

**Where it is enforced.** Every write that introduces or changes a
delivered_check, through one gate
(`fused-memory/src/fused_memory/middleware/delivered_check_polarity_gate.py`),
with two deliberately different contracts. Only `commit_planning` consults the
`expect: absent` descriptors of the project's other non-terminal tasks, which
the two sibling warn codes need (a sibling's `metadata.files` is not a delete
declaration); the other entry points and the stamper judge without siblings.

- **Live-agent writes REJECT**: the caller can fix the metadata and retry. A
  reject-tier finding returns `error_type: "DeliveredCheckPolarityViolation"`
  and **writes nothing**.
  - **`commit_planning`**, `target_status == 'pending'` only: that is the only
    status that releases a task for scheduling, so gating a
    `cancelled`/`deferred` commit would only block cleanup. All-or-nothing
    over the batch, before any flip; the lock-charter rejection keeps
    precedence.
  - **`update_task`**: only the entries the write introduces or changes (an
    unchanged echo is never re-judged, under any `metadata_mode`), and never on
    a `done` or `cancelled` task, whose landed capability makes a correct
    repair green at `main`. Stored status is the gate's only sign that a
    producer has landed. A producer that landed without reaching `done` is
    still judged, and a correct repair to it is refused as
    `vacuous_present`. Two such cases: a task `blocked` with a stale charter
    because its own check failed at `main`, and a train member put back to
    `pending` after the train advanced `main`. To repair one, first stamp
    it `done` with `found_on_main` provenance and then write the repair, or
    drop the check.
  - **`submit_task`** on the curator path. A `planning_mode` task is judged
    when it is released.
  - **`set_task_status`** to `pending` of a task stored `deferred`:
    all-or-nothing over a comma-separated batch.
- **The capability-manifest stamper** — contractually never-raising and never
  blocking, so it cannot reject. A declared-filename `filename_shaped` reject
  carries the `kind: "path"`, `expect: "present"` descriptor it prescribes;
  the stamper **substitutes** that descriptor when it passes the lint, reports
  it under `manifest_stamping.sidecars[].substitutions` with an action line
  asking for the sidecar descriptor to be resynced, and otherwise **refuses to
  copy** the offending check and names it in
  `manifest_stamping.sidecars[].errors`. Dropping
  degrades toward the safe direction (a dependent dispatched ungated, the
  pre-gate status quo) rather than the wedge (a dependent blocked forever).
- **The capability-manifest re-sync** (the `resync_capability_manifests`
  tool and its hourly sweep,
  `fused-memory/src/fused_memory/server/manifest_resync.py`), which carries a
  sidecar edit that has landed on `main` into its producer. It is
  never-raising, like the stamper, and screens only the entries its write
  introduces or changes. It **refuses** rather than rejects: a check that
  fails the lint is dropped and named under the entry's `refused`, a
  prescribed `kind: "path"` substitute is reported under `substitutions`, and
  the rest of the write still lands. It never writes a `done` or `cancelled`
  producer (reported `skipped: terminal`), and never writes a sidecar.

**Fail closed on a verdict, fail open on infrastructure.** The validation is
applied unconditionally, but "git could not answer" is never a verdict: an
unevaluable check (no repo, an unresolvable ref, a git timeout, missing git,
or an argv no command line can carry) is reported as `unevaluable` and
**never** rejects. An availability failure must not be able to halt planning
— but it must not read as a clean bill of health either, which is why it is
reported rather than silently passed. Git erroring at a ref that RESOLVED is
not infrastructure: the lint resolves `main` first, so a `git grep` rc ≥ 2 or
a `git ls-tree` rc ≠ 0 there blames the descriptor, the
`unevaluable_descriptor` reject.

**Response keys**, each attached **only when non-empty** so a clean call's
response stays byte-identical to what it was before the gate existed.
`delivered_check_warnings` is attached only to a reply that
`shared/src/shared/mcp_envelope.py::write_failure_reason` counts as a
successful write, so a refused or failed write never carries it:

| Key | On | Carries |
|---|---|---|
| `delivered_check_warnings` | the result of `commit_planning`, `update_task`, `submit_task` and `set_task_status` | every `warn`- and `errored`-severity finding — the latter coded `unevaluable` — as `{task_id, name, code, severity, message}`; `task_id` is null for a submission |
| `polarity_warnings` | each per-sidecar report under `manifest_stamping.sidecars` | warn-tier findings for checks that were still copied |
| `substitutions` | each per-sidecar report under `manifest_stamping.sidecars` | `{task_id, label, name, code, replaced, substitute}` for each declared-filename grep copied as the `kind: "path"` check it prescribes |

The full `manifest_stamping` report shape is the contract in the
`fused-memory/src/fused_memory/server/manifest_stamping.py` module docstring,
the home `commit_planning`'s own docstring names;
`skills/prd/references/decompose-mode.md` Step 5.5 summarises it for decompose
sessions.

**Auditing the existing population.** `scripts/audit_delivered_checks.py` is a
read-only, status-aware sweep over the descriptors already committed, which the
authoring gate by construction cannot see. It is status-aware because
evaluating a descriptor against main yields a *bit*, not a verdict —
"`expect: present` and it matches" is the success state of a landed producer
*and* a never-fires gate on a live one, and a status-blind rule flags 313 of
548 descriptors (57%), overwhelmingly correctly delivered work. Exit 1 keys
only on `broken` (a done producer whose capability is nowhere on main),
`vacuous_live_gate` (an open producer whose check already passes),
`unwired_live_gate` (an open producer never stamped with its sound sidecar
check) and an actionable stale path (a live producer, or a done one with open
dependents; the rest are listed report-only). A run that cannot list the
git-tracked sidecars (a root that is not a checkout, or a git failure) also
exits 1, with a `sidecar discovery failed` COVERAGE row reading `yes` and a
detail line naming the root, so an
unlistable sidecar corpus never reads as an empty one; the tasks.db half is
still audited. `superseded` — a correct
descriptor that later work legitimately undid — is reported and never
actionable. Grep and path descriptors both get a disposition; a grep's
supersession is read from the commits that changed its pattern's occurrences,
a path's from the commits that deleted it (expect: present) or created it
(expect: absent). A separate report-only
section lists sidecar descriptors carrying a structural code (`vacuous_present_self_referential`,
`vacuous_present_comment_only`, `filename_shaped`). Those codes are measured
against today's tree, and a reworded comment or a later file flips them, so
they never affect the exit code and no gating test sweeps them.

**At runtime**, a `DEP_CAPABILITY_NOT_DELIVERED` escalation whose check is
mis-authored now carries an `AUTHORING DIAGNOSIS` block in its `detail`,
naming the code and a remedy. Without it a malformed check and a genuinely
undelivered capability produce identical records, and they need opposite
responses. Every such escalation also names the check's OWNER, which is the
dependency whose `metadata.delivered_checks` declares it, never the blocked
dependent. It says where the check is declared both as data in
`delivered_check_owner` (`escalation/src/escalation/models.py::DeliveredCheckOwner`:
the owner task, the check name, and the owner's sidecar with whether it declares
the check on `main`) and as the `Check owner:` / `Declared in:` / `Sidecar:`
lines of `detail`, which are rendered from that same value. A stale or
mis-authored check is corrected at the owner's sites (see "Stale scope paths");
the blocked dependent is only re-pended.

**Dispatch-time policy**

| Check outcome | Scheduler action |
|---|---|
| All checks DELIVERED on `main@SHA` | Satisfied — dep counts toward dispatch |
| ≥1 check FAILED, consecutive-fail streak `< grace_cycles` | Withheld; `delivered_check_gate_held` event emitted each held tick (hold-visibility only) |
| ≥1 check FAILED, streak reaches `grace_cycles` | Born-at-L2 `dependency_capability` escalation naming the failed check/pattern-or-script/dep id/`main` SHA and the check's owner and declaration sites (`delivered_check_owner`); dependent → `blocked`; streak cleared (re-fires on a later re-crossing) |
| A landing flips a terminal owner's `grep` or `path` check from DELIVERED at the landing's base to FAILED at its head while the owner has open dependents | Not the scheduler: the merge-landed hook files one L1 `delivered_check_flipped` record per (owner, check), against the OWNER, `agent_role='orchestrator-check-flip'`, naming the merging task, the check, its declaration sites (`delivered_check_owner`) and the open dependents. It is filed in the background once the landing lands, usually before any dependent reaches `grace_cycles`, but it races that gate rather than preceding it. The merge is never failed; `script` checks are not evaluated; an ERRORED evaluation at either ref is no flip; a pending record for the same (owner, check) suppresses another; train landings are not yet covered |
| A check ERRORS (git/script failure) or exceeds `check_timeout_secs` | Fail-safe wait — dep left uncached, **no** streak bump on either counter, retried next tick |
| `delivered_checks.enabled = false` | Gate entirely inert — no sweep, no cache, no streaks, no escalation; the dep gate takes its legacy arm-off path as if the metadata didn't exist |
| An open `dependency_capability` record's cited dep is no longer a dependency of the blocked task, no longer terminal, or no longer declares the check | Not the scheduler: the deterministic recon sweep dismisses the record as `stale-premise` and re-pends the dependent (see "Stale-premise carve-out" below) |

The born-at-L2 escalation (`agent_role='orchestrator-scheduler'`,
`severity='critical'`) bypasses the auto-watcher and routes straight to a
human, mirroring the cross-project external-dep gate's L1 filer but one
level up — a persistently false capability claim is a "someone must look
at this now" condition, not a routine triage item.

**Choosing a descriptor**

A `grep` for a SYMBOL NAME asserts that a string appears in a file, not that
a behaviour exists. It is satisfiable by prose — a comment, a docstring, or a
variable named after the thing — so it must never stand in for a behavioural
capability. Prefer a pattern that can only match a real implementation.

For a FILE-EXISTENCE capability — "does file X exist", "was file X added",
"was file X removed" — use `kind: "path"`, never a `kind: "grep"` pattern
naming the file. A grep reads file CONTENTS, so a pattern naming a file can
only go green if some file happens to mention that name in its text. The
canonical specimen, measured: task 3536 asserted `kind: "grep"`,
`expect: "present"`, `pattern: "test_workflow_merge_gating_strand"` scoped to
`orchestrator/tests/`. The FILE exists on `main`, but a test module does not
mention its own filename, so the check could never go green — and it blocked
four dependents (3537, 3544, 3545, 3837). `kind: "path"` with
`paths: ["orchestrator/tests/test_workflow_merge_gating_strand.py"]` says
what was meant. The grep form is now refused at every task write as
`filename_shaped`, whose message names this `kind: "path"` fix, and the
capability-manifest stamper copies that fix in its place.

When the capability IS behavioural, prefer `kind: "script"` pointing at a
COMMITTED predicate. If the same invariant is already gated elsewhere (a
`metadata.before_done` predicate, a CI check), point the delivered check at
THAT SAME script with the same `args`/`timeout_secs`: one encoding referenced
from two enforcement points cannot drift, whereas two independent encodings of
one demand can, and have.

A descriptor that no longer matches what the producing task actually lands is
worse than no descriptor — the dependent is then gated on a claim the dep never
makes. Drop the check rather than keep a false one.

The `script` kind carries a failure mode the table above records but whose
consequence it does not spell out: a missing, non-executable, or malformed
`script` yields ERRORED, and ERRORED is a fail-safe wait with no streak bump
and no escalation. That is a SILENT, indefinite hold on the dependent. Pin the
script's existence and executability with a test.

Every orchestrator, escalation and shared reader takes
`metadata.delivered_checks` through
`shared/src/shared/declared_checks.py::declared_checks`, so all of them read a
malformed declaration the same way. Three tooling readers still read the key
raw, by their own rules, and are not migrated yet:
`scripts/audit_manifest_descriptor_drift.py::_delivered_check_entries`,
`skills/review-all/scripts/program/clerk_batch.py::_checks` and
`skills/review-all/scripts/program/seam_scan.py::_anchored`.

An entry that is not a dict (a JSON object), or a value that is neither a list
nor empty (a bare dict, a string, a number), is never a check and never
"nothing declared". Both gates count it as ERRORED, but they degrade
differently. The dependency gate holds the dependent: the same silent
fail-safe hold as above. The mark-done gate withholds done and logs a WARNING,
and its caller takes its own no-landing-evidence path, which degrades toward
re-delivery. Landing evidence ignores the entry, and the briefing shows it as
a malformed entry. Repair the record rather than wait it out.

See `plans/write-triage-attach-target-contradiction.md` for the worked example
(tasks 4762 / 4810 / 3169).

**What the dispatched agent sees**

As of task 5359 a task's own `metadata.delivered_checks` is rendered into every
briefing built through
`orchestrator/src/orchestrator/agents/briefing.py::BriefingAssembler._format_task`
— architect, simple_task, revalidation, plan-completion, plan-tightening and
steward-initial. Before that it reached no role at all, so an agent was measured
against a contract it could not see: the gate
`orchestrator/src/orchestrator/delivered_checks.py::gate_mark_done_on_delivered_checks`
blocks the mark-done of the task CARRYING the checks, not only the dispatch of
its dependents.

For an author, the consequence is that the agent now reads your `pattern`. The
warning above — that a symbol-name grep is satisfiable by prose — is therefore
no longer only a hazard YOU can trip when authoring; it is one the agent can
trip while implementing. That is why the rendered section states plainly that
satisfying a pattern without delivering the behaviour is a defect rather than a
pass, and that a descriptor the task's work cannot satisfy should be escalated
(`escalate_blocker(category='design_concern')`) rather than written into the
tree to make the grep match. It does not restate the descriptor shape; it points
back here.

The implementer, amender, debugger, completion judge, reviewer and merger do
NOT see the field directly — they hold a plan plus a task id, or a diff, not the
task record. They inherit the constraint through the plan the architect authors
from it.

**Dated premises on world-claim checks**

Most checks assert a CHANGE their producer lands. A world-claim check asserts
a standing fact about the tree instead, one the producer does not itself make
true. The canonical case is `expect: absent`, and the measured rot was a
manifest check asserting "neither file exists" that stayed in force after both
files existed. Nothing in such a check says when its claim was last true, so it
rots silently. A world-claim check SHOULD carry a dated `premise` naming the
claim and the day it was verified (INV-9):

```
premise: {stated: "neither scripts/a.sh nor scripts/b.sh exists", as_of: "2026-08-24"}
```

`stated` is non-blank text, and `as_of` is a strict `YYYY-MM-DD` string
(`shared/src/shared/delivered_check_premise.py::CheckPremise`). Any kind may
carry a premise, whatever its `expect`. An undated check never warns.

- **Warn, never block.** On each delivered-check sweep, a premise whose `as_of`
  is more than `delivered_checks.premise_recheck_after_days` days old files ONE
  info L0 escalation (`agent_role='orchestrator-delivered-check-premise'`,
  category `risk_identified`) against the task that DECLARES the check, naming
  the check, the claim and its age. That role is not a mechanical one, so the
  info-L0 router hands the record to the curator rather than closing it. There
  is at most one escalation per (task, check name, `as_of`)
  (`orchestrator/src/orchestrator/delivered_check_premise_warn.py::PremiseRecheckWarner`).
  That holds across ticks and orchestrator restarts, and after the record is
  resolved, for as long as the record stays in the escalation archive: about
  30 days (`escalation/src/escalation/archive.py::DEFAULT_RETENTION_DAYS`).
  Once the archive has pruned it, a premise that is still overdue and was
  never re-dated can warn again.
  The sweep reads only a terminal producer that some pending task still
  depends on, so a premise warns only while the gate is still evaluating its
  check. Once every dependent has dispatched, the premise is never read again.
  A premise on a `kind: manual` sidecar check is accepted, but a manual check
  is never copied into `metadata.delivered_checks`, so it never warns.
  The check's verdict and its dependents' dispatch never change. Even a
  malformed stored premise is ignored for the verdict
  (`shared/src/shared/delivered_check.py::DeliveredCheckMeta.predicate_of`).
  A future `as_of` is never overdue.
- **The remedy is the recheck.** Re-verify the stated claim, then re-date
  `as_of` on BOTH the sidecar and the task record. If the claim has rotted, fix
  or drop the check instead. Re-dating mints a new dedupe key, so the next lapse
  warns again, while resolving the escalation without re-dating stays silent
  until the archive prunes the record. On
  the task record, `update_task` takes the whole list: `delivered_checks` is one
  top-level key, and `metadata_mode='merge'` replaces it wholesale, so send
  every entry.
- **A malformed premise is rejected at the write boundary.** `submit_task` and
  `update_task` validate every `delivered_checks` entry synchronously
  (`fused-memory/src/fused_memory/middleware/delivered_checks_guard.py::delivered_checks_error`).
  They return `error_type: "ValidationError"` naming
  `metadata.delivered_checks[i]`, the entry's name and the failing field (for
  example `premise.as_of`), plus a structured `invalid_entries` list. Nothing is
  filed or written.
- **Copied and shown.** `commit_planning`'s manifest stamper copies a sidecar
  premise into `metadata.delivered_checks` with the rest of the descriptor
  (`shared/src/shared/capability_manifest.py::metadata_check_entry`). The
  implementing agent's briefing shows it on the check's bullet as
  ``premise: `<stated>` (as of <as_of>)``.

**Config knobs** (`delivered_checks.*`, all green-tier hot-reloadable):

| Knob | Default | Meaning |
|---|---|---|
| `enabled` | `true` | Kill switch — set `false` to disable the gate entirely |
| `grace_cycles` | `3` | Consecutive FAILED ticks (per dependent, dep pair) before the born-at-L2 escalation fires |
| `check_timeout_secs` | `120` | Per-check wall-clock timeout; a hung check maps to the same fail-safe outcome as a runner error |
| `max_checks_per_tick` | `50` | Per-tick fan-out budget across all checked deps |
| `max_record_fetches_per_tick` | `50` | Per-tick fetch budget for terminal dep records, which the delivered-check gate and the scheduled self-deploy hold read (`docs/deterministic-runner.md` §2). Lowering it slows the cold-cache warm-up after a restart; one slot per tick is kept for never-cached deps |
| `record_revalidate_interval_secs` | `900` | Age in seconds at which a cached terminal dep record carrying `metadata.delivered_checks` is re-fetched, so an in-place correction of a done dep's check descriptor is seen within this interval; `0` re-fetches every tick |
| `premise_recheck_after_days` | `14` | Age in days past which a check's `premise.as_of` is overdue and files one info escalation against the declaring task (see "Dated premises on world-claim checks"). Must be ≥ 1. Never changes a verdict |

**Manual re-pend recipe:** exactly like the external-dep gate, a dependent
blocked by this escalation is **not auto-re-pended**. Once the underlying
capability actually lands on `main` (or the check itself is fixed), an
operator must manually set the dependent back to `pending` to reopen it —
a `close_only` resolution records the human decision but does not by itself
unblock the task.

**Stale-premise carve-out** (task 3048): the record's premise is that its
cited dependency (`delivered_check_owner.task_id`) is still one of the blocked
task's dependencies, is still terminal, and still declares the check. When any
of the three stops holding, the escalation-revalidation pass
(`orchestrator/src/orchestrator/dep_capability_premise.py::StalePremiseSweep`,
run by the deterministic recon sweep every
`deterministic_recon_sweep_interval_secs`, kill switch
`escalation_revalidation_enabled`) dismisses the record with resolution class
`stale-premise` and re-pends the dependent (`resolution_action='resume'`). Its
dependency gate then holds it behind its current dependencies, and the
delivered-check gate files afresh if a check on a current terminal dependency
still fails. A record without `delivered_check_owner`, or one a pending L2 or a
declared pin holds, is never swept.

### 3.4 Holder tasks

A **holder** is a task that never dispatches and that other tasks wait
behind, parked by an ordinary local dependency edge. A `done` or `cancelled`
dependency counts as satisfied, so one status write on a holder would release
everything behind it at once. The holder kind makes that write a human act.
This section has three parts: the kind, its first instance (the follow-up
holder) and its second (the path hold).

#### The holder kind

A task is a holder when its metadata carries a **registered marker** with a
non-null value. `followup_holder` is built in. Other markers are registered
in the fused-memory config key `holders.markers`, which is restart-only
(`fused-memory/src/fused_memory/config/holders.py::HoldersConfig`). The
deployed config registers `old_core_holder`, the marker on reify task 10510.
A marker may not be `followup_hold`, `deferred_watch` or `trigger_met`, nor
any other known task-metadata key (a typed field, registered submodel or
blessed key: `shared/task_metadata.py::is_known_metadata_key`), since every
task carrying it would become a holder. The
predicate is `fused-memory/src/fused_memory/middleware/followup_hold.py::holder_marker`.

Every registered holder gets the same three refusals:

- `set_task_status` refuses `done`, `cancelled` and `deferred` on the holder
  unless `release_holder` is the literal `true`. A cancel of a holder first
  meets the cancel-children gate (§9, `plans/cancel-with-children-prd.md`).
  So each live dependent that is not a held follow-up needs a disposition,
  such as `{'action': 'keep'}`, before the holder's own refusal answers.
  `done` and `deferred` do not meet that gate.
- `update_task` refuses a write that strips the marker, strips
  `deferred_watch` or sets `trigger_met` on the holder. That covers a
  `replace` that leaves either key out; an unchanged echo passes.
- A machine actor's `update_task` `dependencies` replacement that drops an
  edge onto an active registered holder is refused, and nothing is written
  (`followup_hold.py::edge_strip_refusal`). It is judged on the edge alone,
  so the held task needs no record. A human caller may drop the edge.

**Error tokens.** The follow-up holder keeps `followup_holder_protected`
(`FollowupHolderProtectedError`) and `followup_holder_edge_strip_refused`.
Any other holder answers `holder_protected` (`HolderProtectedError`) and
`holder_edge_strip_refused`, and both name its `marker`. An edge-strip
refusal's `error_type` is `HolderEdgeStripRefusedError` for every holder. A
protection refusal carries the holder's `held_count`, the number of active
tasks that depend on it, and a `protection` field naming the rule that
refused. It journals `followup_holder_protected` for the follow-up holder
and `holder_protected`, with `marker`, for any other. `release_holder` is
ignored on any task that is not a registered holder.

**Releasing.** `release_holder=True` on the follow-up holder promotes every
held follow-up (below), on all three statuses. On any other holder it only
lets the status through. `done` or `cancelled` then releases its dependents
by the satisfied edge, with no promotion and nothing written to them.
`deferred` releases nothing, because a deferred dependency is not satisfied:
it is refused only so that a holder stays a pending gate.

#### The follow-up holder (`metadata.followup_holder`)

Each project has at most one **follow-up holder**: a task that never
dispatches. Low-priority follow-ups wait behind it, parked by an ordinary
local dependency edge, until a promotion removes that edge. The contract is
`plans/follow-up-filing-shape-prd.md` §3 decisions 9–15 and §4.3. The one
implementation is `fused-memory/src/fused_memory/middleware/followup_hold.py`.

**The hold rule** (`followup_hold.py::hold_scope`). A task is held if its
priority is `low` or `polish`, its `task_kind` is `normal` or absent, it
carries no `execution_class`, and one of two arms matches:

- **an uncited follow-up**: it was filed as a follow-up
  (`metadata.source == 'agent-followup'` or
  `metadata.spawn_context == 'review_suggestions'`) and carries none of
  `prd_path`, `x_finding_key` or `human_decomposed`;
- **a finding-set member**: it carries `x_finding_key` and a valid
  `metadata.finding_set_hold {ruling}`, whatever its `source`, `prd_path`
  or `human_decomposed`. The marker records a ruling that a review-finding
  cleanup set is not to be scheduled individually; `ruling` names who ruled,
  when, and on which finding. A marker that holds nothing logs one WARNING
  naming `finding_set_hold` and the task (the backfill names the task id; a
  filing not yet created is named `None`). That covers a malformed marker
  and a valid one on a task the rule refuses, such as a medium priority or a
  missing `x_finding_key`, and the WARNING says which condition failed.

Every planning-mode birth carries `human_decomposed`, so the first arm never
holds a PRD decompose, and neither arm holds a task that a finding cites
unless it carries the marker. To keep a follow-up out of the hold, file it at
a higher priority, or attach the finding key or PRD that makes it wanted.

**Held means a dependency edge on the holder.** The edge decides whether a
task is held now. `metadata.followup_hold`
(`{holder, held_at, promoted?}`) is the record of the hold, and it stays on
the task after a promotion as history. Every promotion trigger finds a held
task through that record, so only `followup_hold.py` writes it: an
`update_task` that would drop or rewrite it, a `replace` included, writes
the stored record back unchanged (`followup_hold.py::carry_hold_record`). A
held task can also carry other dependencies, such as the edge on its
unfinished parent (§3.5); the edges compose by AND.

**Hold at filing.** A ticket-path `submit_task` that the rule matches is
created already held. The holder id is appended to its `dependencies`, and
its `followup_hold` record is written in the same `add_task`, so the
scheduler never sees it ready. A `followup_held {task_id, holder_id}` event
is journaled beside `task_created`, and the ticket's stored outcome
(`result_json`) carries `held_by`, the holder's id; `resolve_ticket` does
not return it. A `planning_mode` submission the rule matches, which can only
be a marked finding-set member, is born `deferred` AND held the same way and
journals the same `followup_held` event, so the set stays held after
`commit_planning`. Its synchronous answer carries `held_by`, the holder's
id, and an answer without `held_by` means the birth was not held. A failure
of the hold, such as `DuplicateFollowupHolderError`, is answered like any
failed planning insert, `{error, error_type}`, and the task is not created.
Both paths share one helper,
`followup_hold.py::hold_birth`. The holder is minted the first time a project needs one, and
its mint journals a `task_created` event with `source:
'followup-holder-mint'`, whether a filing or the backfill minted it.

**The backfill.** Each fused-memory start runs the hold over every known
project before the server serves
(`fused-memory/src/fused_memory/server/background_loops.py::backfill_followup_holds_at_startup`,
walking the primary root plus `DASHBOARD_KNOWN_PROJECT_ROOTS`). It holds
every `pending` task the rule matches unless the task already depends on the
holder or already carries a `followup_hold` record, so a promoted or released
task is never re-held and a second start holds nothing. It also leaves unheld
any pending follow-up that an active, non-deferred task waits on, directly or
through other stock follow-ups, whether that task is in the same project or in
another known project that cites it in `metadata.external_deps`
(`fused-memory/src/fused_memory/middleware/followup_hold.py::backfill`). Such
a wait existed before the hold, and none of promotion's triggers
(`plans/follow-up-filing-shape-prd.md` §3 decision 14) fires for it, so
holding the follow-up would jam its dependent silently. An edge between two
follow-ups the backfill holds stays held, since promotion's closure releases
them together. If the backfill cannot read a known project's store, that
project's backfill fails rather than holding blind. Each task's edge and
record land in one backend write, with no `task_modified` event. Each
project emits exactly one `followup_hold_backfilled {project_id, count}`
event, even when `count` is 0. One project's failure is logged at ERROR and
does not block startup or the other projects. The config key
`followup_hold.backfill_enabled` (default `true`) is restart-only.

**The holder's shape.** It is a deterministic pure gate:
`task_kind='deterministic'`, `always_escalates=true`,
`execution_class='decision'`, priority `low`, no dependencies, a
`deferred_watch` text, and the marker `metadata.followup_holder`
(`{project_id, minted_at}`). The store's marker is the only record of which
task is the holder. If a lookup finds two live markers in one project, it
raises `DuplicateFollowupHolderError` naming both ids. Then every filing in
that project that the hold rule matches fails and creates no task, and so
does the project's backfill, until all but one holder is released with
`release_holder=True`. The holder is never a curator pool entry or a combine
target.

**Protection.** The follow-up holder gets the holder kind's three
refusals, under its own error tokens (above). Its release is a human act,
and it promotes every held follow-up at once (below), whichever of the
three statuses the holder takes.

**Promotion** removes a held task's holder edge and stamps
`followup_hold.promoted {by, at, ref}`, then journals one
`followup_promoted {task_id, by, ref}` event. Its closure is walked level by
level, and each level's tasks land in one backend write
(`followup_hold.py::promote`,
`TaskBackendProtocol.drop_edges_with_metadata`); a task's event is journaled
only after its write. The exception is a human
`update_task` replacement. There, the caller's own write drops the edge, and
the stamp follows as a second write under the same lock, only once that
write has landed (`followup_hold.py::promote_after_update`). It never writes
`metadata.pending_since`, so a promoted task keeps its wait age. Every
follow-up hold event (`followup_held`, `followup_promoted`,
`followup_promotion_deferred`, `followup_hold_backfilled`,
`followup_holder_protected`) and a registered holder's `holder_protected`
refusal (`models/reconciliation.py::LEDGER_EVENT_TYPES`)
is a recorded row in the event buffer: it never counts toward
`reconciliation.backlog_hard_limit`, never starts a reconciliation run and
never reaches a stage, and it is swept with the drained rows once older than
`EventBuffer.cleanup_drained`'s max age. The
contract is `plans/follow-up-filing-shape-prd.md` §3 decision 14 and §4.3.
Every promotion runs under the write lock of the held task's project. For a
trigger in the same project that is the trigger's own lock; an external
citation (below) takes it after the trigger's lock is released:

- **An edge from a waiting, unheld task** (waiting: any active status but
  `deferred`, the set the startup backfill uses,
  `followup_hold.py::WAITING_STATUSES`; `by: dependent`, `ref`: the
  dependent's id): `add_dependency`, a task born with the edge through
  `submit_task`, or an `update_task` `dependencies` replacement. An edge
  between two held tasks promotes neither.
- **A landing that starts a task waiting**, from `deferred`, `done` or
  `cancelled` into any waiting status (`followup_hold.py::starts_waiting`),
  promotes the held tasks the landing task depends on, the same way:
  `commit_planning` of a batch task, a plain `set_task_status` (including a
  reopen, or a `deferred → blocked` landing), or the deferral-expiry sweep,
  which flips through the same chokepoint. A held task landing back on
  `pending` stays held.
- **An external citation from a waiting, unheld task in any known project**
  (`by: dependent`, `ref`: the dependent's qualified `project:id`), naming
  the held task in its `metadata.external_deps`: a qualified
  `add_dependency`, an `update_task` that writes `metadata.external_deps`, a
  ticket-path filing that is not held, or a landing that starts the citing
  task waiting (`followup_hold.py::starts_waiting`). Each held task it names
  is promoted under its own project's write lock, after the trigger's write
  lock is released, so no write holds two locks
  (`task_interceptor.py::TaskInterceptor._promote_external_dependencies_of`).
  A project the server does not know promotes nothing and logs a WARNING;
  the scheduler already escalates an external dependency it cannot resolve.
- **A citation** (`by: citation`, `ref`: the first finding key, else the PRD
  path): an `update_task` on a held task whose metadata payload carries
  `x_finding_key` or `prd_path`, the keys that keep a filing out of the hold.
  A held task carrying `finding_set_hold` is the exception: its citation is
  deferred before any registered guard runs, journaling
  `followup_promotion_deferred` with `guard: finding_set_hold` and a reason
  naming the ruling, and it stays held. Every other cause below promotes it
  as usual; a human removal or the explicit release is how the set leaves the
  hold.
- **A combine** (`by: combine`, `ref`: the candidate's ticket id): the
  curator combining a candidate the hold rule does not match into a held
  target. A candidate the rule matches leaves its held target held.
- **A human removal of the holder edge** (`by: human`):
  `remove_dependency(task, holder)` (`ref: remove_dependency`), or an
  `update_task` `dependencies` replacement that drops the holder id
  (`ref: update_task`). The replacement is refused for every machine actor
  class (orchestrator, harness, steward, reconciliation, escalation,
  deterministic) with error `followup_holder_edge_strip_refused`, and
  nothing is written: keep the holder id in the list. Removing any other
  edge of a held task leaves it held.
- **The explicit release** (`by: human`, `ref: release_holder`):
  `set_task_status(holder, done|cancelled|deferred, release_holder=True)`
  promotes every active held follow-up before targeted reconciliation runs,
  so the cancelled-dependency sweep finds no held dependents. The same call
  on a holder already at that status releases whatever is still held, so a
  release that stopped partway, or that a guard deferred in part, can be
  finished. The release journals its `followup_promoted` events in one
  buffer write (`TaskInterceptor.hold_emit_batch`, `EventBuffer.push_many`),
  not through the event queue, so neither the queue nor the backlog grows
  with it; if that write fails, each event falls back to the queue with a
  WARNING. df's holder had 2,903 held follow-ups on 2026-11-22. Measured on
  2026-12-17 (task 11406) on a test SQLite store, a `set_task_status` that
  released 3,000 took 8.8 s and 10.5 s in two runs, against 109.4 s for the
  code before it, on the same host under heavy load. The backlog grew by 1,
  the holder's own `task_status_changed` event. Before, it grew by 3,001,
  which the default limit of 500 (`reconciliation.backlog_hard_limit`)
  refused.

**When a promotion fails.** A promotion that another write set off runs
after that write has landed, and its failure never fails the write: the
error appears in the result's `post_write_warnings` (`post_create_warnings`
on a filing), and the write's event and reconciliation still run. The
failure also files one folded `followup_promotion_failed` escalation,
anchored on `followup-promotion-failure`, in the trigger's project queue; a
later failure folds into it while it is pending
(`fused-memory/src/fused_memory/middleware/followup_promotion_escalation.py`).
Every trigger is safe to repeat, because a promoted task is skipped. A
`remove_dependency` of the holder edge is different: the promotion is that
call's own write, so its failure is the call's failure.

**The repromote sweep** re-drives, from the store, every promotion whose
trigger's write landed without it, whether the promotion failed or the
server stopped in between (`followup_hold.py::repromote`). It runs at
startup and then every `followup_hold.repromote_interval_seconds` (default
900) over every known project
(`fused-memory/src/fused_memory/server/background_loops.py::start_followup_repromote_sweep`).
In a project with held tasks it promotes three kinds, each under that
project's write lock and re-checked there:

- a held task that a waiting, unheld task in the same project depends on;
- a held task that a waiting, unheld task in any known project names in
  `metadata.external_deps`;
- a held task carrying a citation, unless it carries `finding_set_hold`,
  whose citation stays deferred.

A task a promotion guard defers stays held, and the sweep does not journal
the deferral again on each pass.

The closure does not cross projects, so the sweep is also how the external
dependencies of a task promoted by citation, combine or release get
promoted. A combine or a release leaves nothing in the store to re-derive,
so its escalation is its recovery. A project with no held task reads no
other project's store. Each failure files the escalation above in the
queue of the project whose store or task failed, and names what failed:

- if the project's own store cannot be read, its pass promotes nothing;
- if another known project's store cannot be read, only the promotions its
  tasks would drive are skipped, and a project sweeping past it files
  nothing. The escalation lands in that project's own queue, filed by its
  own pass, which reads its store first, even when it holds no follow-up;
- if one promotion fails, the escalation names its task (the waiting local
  dependent, or the held task), and the pass goes on.

Both keys are restart-only; `followup_hold.repromote_enabled` (default
`true`) is the kill switch.

**The closure.** Promoting a task also promotes every held task it depends
on, transitively and each task once, with `by: dependent` and `ref` the id
of the promoted task that depends on it.

**Guards.** `followup_hold.py::register_promotion_guard` adds a function
that every promotion consults with the live row, the cause and the ref. A
`PromotionDeferral {guard, reason, stamp}` answer leaves that task held, journals
`followup_promotion_deferred {task_id, by, ref, guard, reason}` and promotes
none of its dependencies. `stamp` is optional metadata the guard wants kept
on the task it defers: the promotion writes it in the same lock, and it
appears in no event. A guard that raises counts as a deferral, with
`guard` its name and `reason` naming the exception, so a faulty guard keeps
its task held instead of failing the trigger. A human removal that a guard
defers returns error `followup_promotion_deferred` with the guard and
reason, and writes nothing. The server registers one guard at start,
`rider_carry.py::rider_promotion_guard` (`guard: rider`). While a host carries
the task (`rider_of`, §8) it defers every cause but `human` and `rider`, and
stamps the first one it defers on `rider_ledger.deferred_promotion`. The
release of that carry applies it. A caller outside
the interceptor passes `TaskInterceptor.hold_emit(project_root)` as the
`emit` every promotion function takes, so its events are journaled like the
interceptor's own.

`by` is one of `dependent`, `citation`, `combine`, `pack`, `rider` or
`human`. The packer calls `followup_hold.py::promote` itself, and so does the
release of a carried rider, with the cause the guard deferred. A rider that
lands with its host is not promoted through `promote`: the write that closes it
also records `by: rider`, with `ref` the host.
Held does not expire: there is no age-out (decision 15).

#### The path hold (`holders.path_holds`)

A project can hold tasks at filing by path, behind a holder of its own. The
one implementation is
`fused-memory/src/fused_memory/middleware/path_hold.py`.

**Config.** `holders.path_holds.<project_id>` is
`{holder, paths_file, release_key}`, keyed by project id and restart-only
(`config/holders.py::PathHoldConfig`); two keys that name one project, such
as `my-proj` and `my_proj`, are refused. `holder` is the id of the holder task
in that project, and it must carry a registered marker. `paths_file` is a
tracked TOML file in that project, relative to its root. fused-memory reads
only its `files` array of repo-relative paths, where a trailing slash names
a directory, and ignores its other keys. It re-reads the file on every
filing that names files. A filing whose metadata carries a truthy
`release_key` is not held.

```toml
files = ['src/engine/', 'src/engine.py']
```

**Matching** (`path_hold.py::matches_held_path`) goes one listed path at a
time. A listed path equal to a file holds it. A listed path ending in `/`
holds every file under that directory. A name prefix never matches:
`src/engine/` holds neither `src/engine_v2/core.py` nor a file named
`src/engine`. Any one matching file in `metadata.files` holds the filing.
Both sides are compared as repo-relative paths, collapsed lexically: a
leading `./` is dropped, and an absolute path under the project root is made
relative to it, so `./src/engine.py` and `<root>/src/engine.py` are held as
`src/engine.py` is. An absolute path outside the root, such as one in
another checkout, matches nothing.

**Independent of the follow-up hold rule.** Priority, `prd_path`,
`human_decomposed` and `source` play no part, so a PRD decompose filed in
planning mode is held too. A low follow-up that both rules match waits
behind both holders, and its `followup_hold` record names the follow-up
holder only.

**Hold at filing.** Both creation paths append the holder id to the
`add_task` dependencies, in the same write and under the project's write
lock. The path hold runs after the parent edge (§3.5) and before the
follow-up hold. It writes no record and journals no event besides
`task_created`. A path-held task leaves the hold by a human
`remove_dependency(task, holder)` or by the holder's release, never by
follow-up promotion: no citation, combine or waiting dependent releases it.

**It fails closed.** Suppose the list cannot be read: the file is missing,
it is not valid TOML, or it has no `files` array of non-empty strings. Or
suppose the configured holder does not exist or carries no registered
marker. Then any filing that names files fails with `path_hold_unavailable`
(`PathHoldUnavailableError`) and creates no task. A ticket resolves `failed`
with that reason, and a planning-mode call answers `{error, error_type}`.
The failure comes before the follow-up holder can be minted. A filing with
no files, or with a truthy `release_key`, is never blocked. A holder that is
`done` or `cancelled` holds nothing.

### 3.5 A follow-up's parent edge

**Scope.** A `submit_task` on either creation path, ticket or
`planning_mode`, that is filed as a follow-up. That is the hold rule's own
predicate, `fused-memory/src/fused_memory/middleware/followup_hold.py::filed_as_followup`:
`metadata.source == 'agent-followup'` or
`metadata.spawn_context == 'review_suggestions'`.

**The rule.** An architect or implementer follow-up filer stamps
`metadata.filed_from_project` with its own project id
(`shared/src/shared/filing_origin.py::filed_from_project` reads it), and the
`submit_task` boundary also stamps any filing whose origin project differs
from the project it goes into (§1 "Filing into another project"). The
review-suggestion router files unstamped, always into its own project. When
`metadata.spawned_from` names a task of the project the filing goes into that
is not `done` or `cancelled`, the follow-up is born with a plain local
dependency on that parent
(`fused-memory/src/fused_memory/middleware/followup_parent.py::with_unfinished_parent_edge`),
so it cannot dispatch before the parent lands. The filer sends no
`dependencies` for it; an edge the filer does send is kept. An unstamped
filing, or one whose stamp names no project, is read as filed from the
project it goes into: the stamp can only remove an edge, never add one.

The project a filing goes into is the basename id of its `project_root`
(`fused-memory/src/fused_memory/models/scope.py::resolve_project_id`), while
the stamp is the briefing's `fused_memory.project_id`. A project whose
declared id differs from its basename id therefore reads every stamped
follow-up as filed from elsewhere, and gets no parent edges. Each such skip
is logged at INFO, naming the stamp, the basename id and the root.

**No edge** is added when the parent is `done` or `cancelled`, when
`spawned_from` names no task in the project, or when the filing is not a
follow-up. A `spawned_from` alone does not make a filing a follow-up: a redo
task carries one too. Nor is one added when `filed_from_project` names
another project: the bare `spawned_from` id is that project's task, so it is
not read in the project the filing goes into. Nor when `spawned_from` names
the project's follow-up holder (§3.4): the holder never dispatches, and a
child waiting on it with no hold record would never be freed. Such a filing
stays exactly as eligible as it was filed.

A parent cancelled after the follow-up was filed still satisfies the edge
(§3.1), subject to the parent's `delivered_checks` (§3.3). The
cancelled-parent sweep handles the follow-up either way, since it already
treats a `spawned_from` child and a dependent alike.

The edge composes with the holder edge by AND (§3.4): a low follow-up of an
unfinished parent is born held and waiting on its parent. The parent edge
never promotes a held child. An unheld child's edge onto a held parent
promotes that parent with `by: dependent`, as any such edge does.

It is a plain dependency row, so the riders verb recognises a rider's parent
edge as its host edge (`plans/followup-riders-prd.md` decision 5). It is
written only at creation: a candidate the curator combines into an existing
task adds no edge to that task.

**The reverse pointer.** At creation on either path, a follow-up's id is
appended to its parent's `metadata.x_followups`, a list of task ids in filing
order. It uses the edge's own predicate: a follow-up whose `spawned_from`
names a task of the project it goes into. Unlike the edge, it is written for a
`done` or `cancelled` parent too, so a finished task still leads to the work
it spawned. It is not written for the follow-up holder, for a filing whose
`filed_from_project` names another project, or for a candidate the curator
combines into an existing task. It is best-effort: a failed write is logged
at WARNING, naming both ids, and never fails the creation
(`fused-memory/src/fused_memory/middleware/followup_parent.py::record_followup_on_parent`).

---

## 4. Fast path (`metadata.complexity`)

Set `metadata.complexity = "simple"` to route a task to the single-agent
SIMPLE_TASK fast path (one Sonnet agent explores, plans, edits, and
commits; the architect+implementer pair is skipped, but verify/review/merge
still run). The only meaningful value is `"simple"`, matched
case-insensitively and whitespace-stripped as the router matches it (so
`" Simple "` counts) — absent or any other value routes to the full
architect path.

**When to declare `"simple"`:** the change is a single coherent edit — docs
or comments, a rename, a localized behaviour-preserving refactor, a
typo/wording fix, a one-spot bug fix — that needs **no new abstraction and
no cross-module design**, and you can name the target file(s). A `simple`
task may be high-priority and may touch several files/modules, as long as
the *change* is mechanically simple. **When unsure, omit it** — the full
path is the safe default, and a mis-declared task simply falls back to the
architect.

**Declared files are mandatory:** a `simple` declaration must carry a
non-empty `metadata.files` of FILE paths. Otherwise `submit_task` rejects it
on both creation paths with `error_type: "SimpleTaskFilesRequired"` (guard
`simple_task_files_error`, `required_key: "files"`). `files: []` does not
satisfy it: it defers scope to the architect, and no architect runs. The fix
is to name the files or drop `complexity`. The match is case-insensitive,
like the router's. `update_task` is not gated.

**Hard-blocker veto:** if the task description contains a hard-blocker
token (`migration`, `architecture`, `integration test`, `design ... new`,
`implement ... new feature`), the fast path is vetoed even if
`complexity='simple'` is set.

**Hard escape:** `metadata.force_full_path = true` always forces the full
architect path regardless of `complexity`.

**Curator complexity hint:** on every `create` the curator judged as one, it
stamps `metadata.x_curator_complexity_hint` (`"simple"` or null) from the
criteria above. A degraded or fall-through create is not stamped, and neither
is a `drop` or `combine` that pool state vetoed into a create
(`CuratorDecision.vetoed_action`), so a null always means "judged, not simple".
A task is declarable when the hint is `"simple"`, the filer set no
`complexity`, and its non-empty `metadata.files` passes the
`simple_task_files_error` guard. Both arms of a declarable task carry
`metadata.x_routing_exp2_arm_key`, the `candidate_key` its arm was drawn from
at create. On the treated arm of `routing-exp-2`,
`split_bucket("routing-exp-2", candidate_key, 2) == 1`, a declarable task
also gets `metadata.complexity = "simple"`. A filer's own `complexity` always wins, and
`planning_mode` is untouched. The policy:
`fused-memory/src/fused_memory/middleware/curator_complexity_hint.py::with_complexity_hint`.

### Leaf-owner path (`metadata.execution_path`)

Set `metadata.execution_path = "leaf_owner"` to give a task to one Opus
session (role `leaf_owner`) that explores, plans, implements and self-checks
it, in place of the architect and implementer pair. Verify, review and merge
still run. The only meaningful value is `"leaf_owner"`, matched
case-insensitively and whitespace-stripped; absent or any other value
declares nothing. The vocabulary's home is
`shared/src/shared/execution_path.py`. The key says which pipeline shape runs
the task, and is independent of `complexity`, which says how big the change
is.

**What the role gets:** opus, a $25 budget, 200 turns and a 4 h absolute cap
(`invocation_timeout_by_role.leaf_owner`). Its briefing is the full task
record, `metadata.files` and `details` included. Per-task test direction goes
in `details` (see "`test_strategy` is closed" in §1).

**Precedence:** the declaration wins over `complexity="simple"`. The runtime
vetoes still force the full pipeline: `metadata.force_full_path`,
`metadata.auto_eval_redo`, and an open declared defect while defect tests are
in enforce mode. The order is defined once, in
`orchestrator/src/orchestrator/execution_path.py::select_execution_path`.

**A cap retires the path:** a session that ends at its turn or budget cap
stamps `metadata.routing.leaf_owner_saturated`, and every later dispatch of
the task takes the full architect path.

**A finished plan is resumed, not redone:** a re-dispatch whose worktree
already holds an accepted plan with every step done (after a lock-conflict
requeue, a resumed escalation or a timeout) runs no new session. It resumes
that plan through the pipeline's revalidation. The same holds for
`complexity="simple"`.

**The trial:** while `leaf_owner_path.trial_arms` is `"task_id_parity"`, a
declaring task with an even id takes the path and one with an odd id runs the
full pipeline as the control arm. The pre-registration is
`docs/leaf-owner-trial.md`.

### `execution_class` routes to a HUMAN — it is not "non-code work"

`metadata.execution_class` answers **who executes the task at dispatch**, not
what kind of edit it is. `'operational'` (and `'decision'`) are converted **at
submit** by `shared/src/shared/pure_gate_provenance.py::pure_gate_stamped` into
`task_kind='deterministic'` + `always_escalates=True` — a pure gate whose only
dispatch action is a born-at-L2 escalation **to a human**. Human attention is
the bottleneck; use these values only for work that genuinely requires an
operator (a ruling, an action no agent can take).

**A docs/comments/rename edit is agent work**: file it `task_kind='normal'` +
`metadata.complexity='simple'` (the fast path above — its stated scope names
docs edits). This mistake — declaring a mechanical docs leaf `'operational'`
because it "isn't code" — has been made by multiple independent sessions
(ruled by Leo 2026-08-24; tasks 4626/4671/4675/4680 were retyped out of it).
The conversion is not silent. On both the ticket and the `planning_mode`
path the `submit_task` response carries `routing_notice` (`pure_gate_from`,
`detail`, `hint`), and the stored task carries `metadata.pure_gate_from`
naming the trigger: `execution_class=operational`, `execution_class=decision`,
`operational_ask_registry`, `gitignored_deliverable` or `human_curator_gate`
(vocabulary: `shared/src/shared/pure_gate_provenance.py::PureGateTrigger`).
`operational_ask_registry` is the curator's route for an untagged ask matching
the operational-ask registry. The curator decides that after `submit_task` has
returned, so that path gets the stamp and `resolve_ticket`'s
`route_deterministic` reason, but no response notice. `gitignored_deliverable`
and `human_curator_gate` are an agent filer's conversions (§5, "Gitignored-only
deliverables are flagged at submit"). Only a submission whose routing the conversion actually rewrites is
marked: one that already declares the pure-gate shape, such as recon's
consolidation gate, gets neither `routing_notice` nor `pure_gate_from`.

**Human-only work is a `decision`, never a normal task.** A filing whose
deliverable requires a human, such as an operator ruling or a curator
adjudication sitting, is filed `execution_class='decision'`, plus
`metadata.human_curator_gate=true` when a curation is the deliverable. It is
never filed `task_kind='normal'`: a normal task dispatches an agent, which
cannot deliver it (the incident: task 5547, esc-4811-3). Every agent filing
site's prompt carries this rule
(`orchestrator/src/orchestrator/agents/roles.py::submit_only_instructions`),
and an agent filing that sends `human_curator_gate` on a normal task is
converted anyway (§5).

---

## 5. Deterministic tasks (`task_kind='deterministic'`)

Set `task_kind='deterministic'` on `submit_task` to skip the LLM pipeline
entirely (no worktree, no branch, no agent, no diff) and route to the
**`DeterministicRunner`** — a small state machine that runs an optional
committed action, escalates born-at-L2 when required, and marks the task
`done` once both are satisfied. Dispatch eligibility uses the same
dependency gate as every other task (§3).

**A branch never completes a deterministic task.** The runner, or a
gate's own resolve, is the only path to `done`, so a `task/<id>` branch
that lands on main under a deterministic task's id is not completion
evidence. Three consumers of landing evidence skip it: the
already-landed dispatch gate
(`orchestrator/src/orchestrator/scheduler.py::Scheduler._consult_already_landed`),
the stranded reconciler
(`orchestrator/src/orchestrator/harness.py::Harness._reconcile_one_stranded`),
which gives an unclaimed in-progress row the revert it would get with no
branch, and the escalation moot judge
(`orchestrator/src/orchestrator/escalation_moot.py::subject_state`). The
reconciler and the moot sweep
(`orchestrator/src/orchestrator/escalation_moot_sweep.py::MootSweep._subject_state`)
log a WARNING, because such a branch is usually a fix branch a sitting
named after the gate. One consumer does not skip it yet: the merge lane's
landed-row reconciler
(`orchestrator/src/orchestrator/merge_lane/worker.py::reconcile_landed_row`,
RC-2), which task 13053 covers. Name fix branches for the fix, never
`task/<gate id>` (task 13052; the 11739 incident of 2026-12-06).

`task_kind` is a first-class `submit_task` parameter (`'normal'` default |
`'deterministic'`), persisted to `metadata.task_kind`.

**`update_task` holds the same invariants.** When a write's metadata delta
touches a key the guard reads (`task_kind`, `before_done`, `always_escalates`,
`milestone`, `recurrence`, `trigger_chain`, `x_finding_run`), the metadata the
write would leave behind is judged, and the write is refused for every
violation one of those touched keys causes; a violation the stored row already
carried through keys the write leaves alone does not block it. The
`before_done.script` existence and executable-bit check re-runs only when the
delta touches `task_kind` or `before_done`, so a re-arm that rewrites only
`milestone` never stats the script
(`fused-memory/src/fused_memory/middleware/deterministic_task_guard.py`,
`GUARDED_METADATA_KEYS`, `SCRIPT_STAT_KEYS`).

**`metadata.before_done`** — committed-script reference (set at
`submit_task`):

```
{
  script: "<repo-relative path>",  # must exist & be executable
  args: [],                         # list[str], default []
  env: {},                          # dict[str,str], default {}; reaches the script on every path, see below
  cwd: "<project_root>",            # str|None; default project_root
  timeout_secs: 120,                # int, required; runner kills + escalates on timeout
  target_unit: None,                # str|None; None → cross-unit (no self-kill)
  kind: "deploy",                   # "deploy" | "predicate"; default "deploy" — see §6 for "predicate"
  script_root: "project",           # "project" | "factory"; default "project" — see below
  recheck_secs: None,               # int|None; strict int >= 300; predicate only — see below
}
```

**`before_done.recheck_secs`** (`int | None`, default `None`) declares that a
predicate may answer "not yet" (exit `75`, §6) and how many seconds the
runner then advances `metadata.milestone.at`. It is a **strict** int
(`true`, `"86400"` and `86400.0` are rejected, not coerced) with a floor of
`300`. It is valid only with `kind='predicate'` **and** a `dated`
`metadata.milestone`; it is forbidden on `kind='deploy'` and with a
`delayed` or absent milestone. The kind half is checked by `BeforeDone`, the
milestone half by `TaskMetadata`'s cross-field validator, so the milestone
half also holds on `update_task`. The rule is PRD C1
(`plans/completion-driven-triggers-prd.md`, "C1 — the predicate exit-code
contract gains a re-arm verdict"); the verdicts it unlocks are §6's table.

**`before_done.script_root`** (`'project'` | `'factory'`, default
`'project'`) selects what a relative `script` resolves against.
`'project'` is the orchestrator's configured `project_root`, as above.
`'factory'` resolves `script` against the dark-factory checkout
(`shared/src/shared/repo_paths.py::resolve_dark_factory_root`), with the same
containment, existence and executable-bit checks, so a predicate that ships
with the factory can gate a task in any project. `'factory'` is allowed
**only** with `kind='predicate'`; a deploy that asks for it is rejected.
`cwd` is unchanged (`project_root`). An unresolvable factory root is a
structured rejection at `submit_task`. A root that resolves at submit but not
when the runner runs the check is a no-verdict leg (§6): an escalation with
the summary "Predicate script root unresolvable", task `blocked`, no
`gate_escalated_at`. The rule is PRD C6
(`plans/completion-driven-triggers-prd.md`, "C6 — factory-rooted predicate
scripts").

A relative `script` (even when `cwd` is set) and a relative `cwd` resolve
against the orchestrator's **configured** `project_root` — the `project_root` in its
`dark-factory-orchestrator.yaml`, the same root `submit_task`'s guard
validates the script under — never against the orchestrator process's
working directory. See
`shared/src/shared/before_done_paths.py::resolve_before_done_paths`.

`env` reaches the script on every path. A predicate, no-target or
cross-unit deploy runs the script with `env` overlaid on the
orchestrator's own environment. A self-target deploy (`target_unit` is the
orchestrator's own unit) runs the script in a `systemd-run` transient unit
as `/bin/sh -c 'KEY=value … <script> <args>'`. That script starts from the
systemd user manager's environment plus `env`, not from the
orchestrator's, because `systemd-run` passes on none of its caller's
environment. The assignments prefix the script alone, so the unit's RP-4
on-failure escalation submit sees none of `env`. Keys must be portable
environment variable names, matching `[A-Za-z_][A-Za-z0-9_]*`. A deploy
(`target_unit` set) refuses any other key with a born-at-L2 `infra_issue`
and does not run the script. The mechanism is
`orchestrator/src/orchestrator/proc_supervision.py::RestartPlan`.

A deploy whose `before_done.script` is `scripts/restart-fused-memory.sh`
passes `--drain` in `args` and sets `timeout_secs` to at least the
fused-memory lease max-age,
`shared/src/shared/fleet_coordination.py::LEASE_MAX_AGE_SECS`
(`Tier.FUSED_MEMORY`, 7,800 s). On overrun the runner SIGKILLs the
script's process group
(`orchestrator/src/orchestrator/before_done_script.py::terminate_process_tree`).
SIGKILL skips the script's exit-trap restart, so a deploy cut mid-drain
leaves fused-memory drained and not restarted: no reconciliation cycle
starts for any project until something else restarts it, and nothing
escalates. Recover by hand with `scripts/restart-fused-memory.sh --now`. A default-path
deploy cuts it at the 2,100 s recon-gate cap (OPERATIONS.md §"fused-memory
drain restart (`--drain`)").

**`metadata.always_escalates`** (`bool`, default `false`) — file a
born-at-L2 escalation after the action completes (or immediately if no
action); task goes `blocked` until resolved.

**Field-combo presets:**

| `before_done` | `always_escalates` | Behaviour | Use for |
|---|---|---|---|
| present | `false` | run action; escalate only on failure; else `done` | **auto-deploy** |
| present | `true` | run action; then escalate born-at-L2; `done` after `resume` | act-then-ask (incompatible with `human_curator_gate`) |
| absent | `true` | escalate born-at-L2 immediately; `done` on `resume` (immediately, unless it waits on a dependency, milestone or `deferred_watch`, or carries any `external_deps` or delivered-check dependency — see `docs/deterministic-runner.md` §"Resuming a pure gate"); re-fires instead if resumed behind a new dependency, external dependency or milestone | **pure gate** |
| absent | `false` | **rejected** at `submit_task` (ill-formed no-op) | — |

**Validation (enforced at `submit_task`):** `task_kind='deterministic'`
with `before_done=None` and `always_escalates=false` is **rejected**
("ill-formed no-op"). `before_done` set on a `normal` task is also
**rejected** ("before_done is only valid on deterministic tasks"). A truthy
`human_curator_gate` together with a non-null `before_done` is likewise
**rejected** ("human_curator_gate is only valid on a pure gate") — see
[The human-curator-gate contract](#the-human-curator-gate-contract).

**Born-at-L2 escalations:** all filed with `severity ∈ {critical, urgent}`
and sentinel `agent_role='orchestrator-deterministic'`; the server retains
`level=2` (no L0→L1→L2 climb). The task goes `blocked` while the L2 is
open (quiescence guard — no re-dispatch, no churn).

**Blocking vs detached self-kill — *determined*, not a knob:**

- `before_done.target_unit` equals this orchestrator's own unit → detached
  `systemd-run --user` with `--on-failure` (done = `scheduled`; the
  dispatching orchestrator is **not** killed). The script is re-checked for
  existence and the executable bit before the unit is registered; an
  unrunnable script blocks the task instead of marking it `scheduled`
  (`docs/deterministic-runner.md` §2).
- `before_done.target_unit` names a unit other than own → blocking
  subprocess + fresh `MainPID`/`ActiveEnterTimestamp` verify against a
  pre-run baseline (done = deployed-and-verified, kind
  `deterministic-deploy`).
- `before_done.target_unit` is `None` or omitted → blocking subprocess
  driven on the script's exit code ALONE, with no baseline inspect and no
  fresh-PID verify, because there is no unit to inspect (task 2632 /
  esc-2585-1). Done means the script exited 0. Every done write for such a
  deploy, the crash, human-resolution and gate resumes included, records
  kind `deterministic-deploy-unverified`; the rule's home is
  `orchestrator/src/orchestrator/deterministic_runner.py::_deploy_done_kind`.

**Runner stamps** (written by `DeterministicRunner`, never
author-supplied): `before_done_ran_at`, `before_done_verified_at`,
`gate_escalated_at`, `gate_escalated_preconditions` (pure gates only), and
`done_provenance` (stamped for all five
`deterministic-*` kinds — see the requirement table in §2 for
per-kind semantics; `deterministic-milestone` is stamped on both the
first-pass check and the post-escalation re-check described in §6).
Both gate stamps are removed by fused-memory when the task enters or
leaves `done`/`cancelled` (task 3638), so a closed gate carries neither
and a reopened one files afresh.

A **pure-gate** close cites the resolving `milestone_gate` record via
`done_provenance.escalation_id`, exactly as the curator-gate close already
does (§8, "The human-curator-gate contract") — both go through one rule in
`orchestrator/src/orchestrator/deterministic_runner.py::_cite_gate_escalation_id`.
The two closes keep distinct `note` text, which is what makes a genuine
curator closure distinguishable from a generic one in the audit trail.

**A gate that fired prematurely.** Hold it first, resume it second. Add the
dependency (by CLAUDE.md's `planning_mode=True` → `add_dependency` →
`commit_planning` rule) and/or a `milestone` (§6), then
`resolve_issue(action='resume')`. When the hold lands, the runner files a
fresh gate escalation itself, because the task now waits on more than its
`gate_escalated_preconditions` record (rationale:
`docs/deterministic-runner.md` §3), so nobody clears `gate_escalated_at` by
hand. The hold must be wired BEFORE the resume: a resume with nothing new
to wait on closes the gate at once, at resolution time (task 3638). One
transitional exception: a gate whose metadata has no
`gate_escalated_preconditions` record fired before task 9520 deployed, and
closes when the hold lands. For it, set `gate_escalated_at` to null after
wiring the hold and before the resume; with no stamp it is not a held pure
gate, so the resume re-pends it and it files afresh on dispatch. The
exception can go once no blocked gate lacks the record.

**`done_provenance.kind='operational-verified'`** — a related but distinct
closure path (see §2), used for `normal`-task no-code operational asks
(e.g. a restart/redeploy/confirm) closed out via a resolved escalation
rather than a `DeterministicRunner` action or a code merge.

**Dep convention:** deterministic deploys and gates use **normal**
dependencies — including cross-project `project_id:task_id` deps (§3.2).

### Host-state mutation is deterministic work

**The rule.** A step that writes host state outside the task worktree is
never a step of a normal task. That covers installing or editing an
INSTALLED systemd user unit, any write under `~/.config`, `/etc` or another
`$HOME` path, and running an installer that copies onto the host. Every lane
of a normal task runs in the OS sandbox, which grants only
`orchestrator/src/orchestrator/agents/write_set.py::WriteSet.writable_paths`.
Everything else, `$HOME` included, is read-only: the write fails with EACCES
even where POSIX bits permit it, and `dangerouslyDisableSandbox` does not lift
it. A deterministic task gets no worktree, branch or agent, because
`orchestrator/src/orchestrator/harness.py::Harness._run_slot` routes it before
any is created; `DeterministicRunner` then runs its committed `before_done`
from `project_root`. Tasks 3642, 3713, 3763 and 4510 each planned such a write
as a normal step, and each failed on it (esc-4510-3).

**The scope boundary.** Editing a unit template that lives in the repo is
ordinary normal work; only the copy onto the host is deterministic. Task 4510
is the worked split: a repo-owned pin plus its tests as a normal task, with
the deploy in deterministic siblings 4543 and 4544. Earlier precedent: tasks
2584/2585 and 3617.

**Filing the host half.** File it as a follow-up of the repo-half task, so
§3.5's parent edge holds it until that task lands:

- If the installer is already on main, file it `task_kind='deterministic'`
  with `before_done` naming the installer.
- If the repo half creates the installer, `before_done.script` cannot name it
  yet: the script must already exist and be executable under `project_root`
  at `submit_task` (above). File it with
  `metadata.execution_class='operational'` instead, which §4 converts to a
  deterministic pure gate.

**When nobody filed it.** A `found_on_main` close bypasses the planning that
asks for this split, so fused-memory files it at close time (task 4615). When
any writer closes a task that is not `task_kind='deterministic'` with
`done_provenance.kind='found_on_main'`, and its `metadata.files` names a
host-install artifact (a systemd unit, a unit drop-in, or an `install-*.sh` /
`install_*.sh` installer; the rule is
`shared/src/shared/host_half.py::host_install_paths`), the done-write files a
deterministic pure gate. The gate has `execution_class='operational'`,
`spawned_from` and a dependency on the closed task, `files` naming the
host-install paths, and a description that is its runbook. Nothing is filed
when a deterministic task in the same tag already depends on the closed task
or names it in `spawned_from`, at any status, so filing the host half yourself
as above suppresses it. A filing failure, or a cancelled filing, logs
`host_half_successor_failed:` and files one folded `host_half_successor_failed`
escalation under the anchor `host-half-successor-failure` in the project's
queue
(`fused-memory/src/fused_memory/middleware/host_half_successor_escalation.py::file_host_half_successor_failure`),
and never fails the close
(`fused-memory/src/fused_memory/middleware/host_half_successor.py::file_host_half_successor`).
Later failures fold into the open record, so use the audit sweep below for the
full list.
`reconciliation.file_host_half_successors: false` in fused-memory's config
switches it off. The read-only sweep
`fused-memory/scripts/audit_found_on_main_host_half.py --project-root <main checkout>`
lists the closes still missing their host half in every tag, and exits 1 when
it finds one.

**Enforcement.** plan-tools flags such a step when it is authored. The
`add_plan_step`, `add_prerequisite`, `replace_plan_step` and `confirm_plan`
responses carry `host_config_paths` (`{paths: {<step id>: [<path>]}, note}`)
for any `~/.config` or `/etc` path an entry names
(`orchestrator/src/orchestrator/mcp/host_config_paths.py`). The flag is
advisory: prose cannot tell a read from a write. Its sibling for another
task's `.task-meta` is `foreign_task_meta` (§9, "Superseding another task's
plan").

**`systemd-run --user` is not a route.** A transient `systemd-run --user`
unit runs under the user manager, outside the lane's sandbox, so it can
complete such a write (measured in task 3713). Do not use it from a lane. It
defeats the containment the sandbox exists to provide. It makes an unreviewed
host change outside the merge, with no `done_provenance`. And
`systemctl --user daemon-reload`/`restart` report success even when the write
behind them failed. Use the deterministic route.

### Gitignored-only deliverables are flagged at submit

A `task_kind='normal'` submission is flagged when **every** declared
`metadata.files` path is gitignored in the target project. The check runs
`git check-ignore`, which consults the index, so a tracked file is never
flagged even if an ignore rule matches it. One committable path anywhere in
the list suppresses the flag.

Such a task is structurally undeliverable. Its plan still passes, because
`confirm_plan` only checks that `plan.files` is declared and non-empty. But
no commit can ever touch a gitignored path, so neither of these can be
satisfied:

- the merge-time plan-files-touched gate (`plan_files_not_touched`);
- `done_provenance` (§2).

**Exempt (no flag):**

- `files=[]`;
- `task_kind='deterministic'`;
- `execution_class` `operational` or `decision`;
- a hand-set `metadata.cross_repo` (§3.2.1);
- any case where git cannot answer, such as a non-git root or a declared
  path outside the repo. These fail open.

A path whose extension is not on the lock-charter allowlist (for example
`tasks.db`) is refused earlier, as a "directory declaration" with
`LockCharterViolation`, so this lint never sees it. That rejection lists
such paths under `unrecognised_extension_paths`, and its hint gives the same
`task_kind='deterministic'` routing as this lint. An upper-case spelling of a
listed extension, such as `README.MD`, is not listed there: it gets only the
advice to lowercase the extension. Leave a gitignored path out
of `metadata.files` whatever the `task_kind`: the lock-charter check runs
first and classifies it as a directory either way.

**Posture.** By default the lint only warns. When the submission succeeds,
it merges a `gitignored_deliverable_warning` key into the result and logs a
`gitignored_deliverable_lint.flagged` census line, so the census counts
accepted filings only. Setting
`FUSED_GITIGNORED_DELIVERABLE_ENFORCE=1` makes it a hard reject
(`ValidationError`) instead.

**Agent filings are converted, not flagged.** A filing from an agent filer is
converted instead of flagged or rejected, whatever the enforce switch says.
An agent filer is one whose `metadata.source` is in
`shared/src/shared/agent_filing_sources.py::AgentFilingSource`: the
architect/implementer follow-up, steward triage and sweep-up, and deep-review
and review-checkpoint sites. The filing becomes a pure gate stamped
`pure_gate_from='gitignored_deliverable'`, and the `submit_task` response
carries `routing_notice` (§4). An agent filing carrying `human_curator_gate`
on a normal task is converted the same way, stamped `human_curator_gate`.
Other callers keep the warn/enforce posture above
(`fused-memory/src/fused_memory/middleware/agent_filing_routing_guard.py::route_agent_filing`).

**Fix.** Most such tasks should be filed as `task_kind='deterministic'`:

- with `before_done` pointing at a committed script, for a scripted action;
- or with `always_escalates=True`, for a human gate.

If a code deliverable really is intended, declare at least one committable
path.

---

## 6. Milestone tasks (dated / delayed)

`metadata.milestone` is an orthogonal, time-based dispatch gate — **not**
a new `task_kind`. Setting it holds a task out of dispatch until its time
trigger fires. Once it fires, a deterministic predicate
(`before_done.kind='predicate'`) or pure gate carrying it dispatches ahead
of the tier-scored queue, whatever its `priority` (task 11330;
`orchestrator/src/orchestrator/timed_gates.py::is_timed_gate`). Any other
milestone task (a normal task, or a deploy) dispatches through its normal
tier-scored path unchanged. A milestone is allowed on **both** `normal` and
`deterministic` tasks (orthogonal to `task_kind`), so it can gate a normal
LLM-agent task, a deterministic predicate check (below), or a pure human
gate (a `dated` milestone on a deterministic task with
`always_escalates=True` and no `before_done`).

Two time modes:

- **`dated`** — fires at an explicit wall-clock instant.
- **`delayed`** — fires `after_secs` seconds after the task's own
  dependencies (local deps **and** `metadata.external_deps`, §3) are
  satisfied.

**`metadata.milestone`** (set at `submit_task`; validated by the shared
`Milestone` model):

```
{
  mode: "dated" | "delayed",
  at: "<ISO-8601 datetime>",  # required iff mode="dated"; datetime.fromisoformat-parseable; forbidden iff delayed
  after_secs: <int>,          # required and > 0 iff mode="delayed"; forbidden iff dated
}
```

The `mode`-conditional fields are a strict *iff*: a `dated` milestone must
not also carry `after_secs`, and a `delayed` milestone must not also carry
`at`. This is enforced by the shared `Milestone` model
(`shared/src/shared/task_metadata.py`) and re-checked by the `submit_task`
guard — a malformed spec (`delayed` with no `after_secs`, `dated` with an
unparseable `at`) is rejected at submit with a structured `ValidationError`
and never persisted.

**Scheduler-stamped fields** (never author-supplied):
`milestone_deps_satisfied_at` (`delayed` mode only — the frozen-once
wall-clock UTC anchor, stamped the first tick all of the task's
dependencies go `done`) and, only on a predicate check failure,
`gate_escalated_at` (shared with §5). A predicate re-arm (below) adds
`milestone.scheduled_fire_at`. A task author never sets any of these
fields.

**Predicate exit-code contract (`before_done.kind`):** `before_done` gains
a discriminator, `'deploy' | 'predicate'` (default `'deploy'` — every
existing deterministic task is byte-identical). `kind='deploy'` is the
existing act-then-done/ask behaviour in §5; `kind='predicate'` is
check-then-done-or-escalate, and is only meaningful paired with a
milestone. In `kind='predicate'` mode the `DeterministicRunner` runs the
script and decides by **exit code only** — it parses no output:

| Exit code | Outcome |
|---|---|
| `0` | task `done`, `done_provenance.kind='deterministic-milestone'` (a **bounded structured verdict** carried as `note` — see below) |
| non-`0` (other than the `75` rows below) | born-at-L2 `milestone_check_failed` escalation (detail carries the exit code + stdout tail) + task `blocked` |
| `75`, `before_done.recheck_secs` declared, milestone `dated`, stall streak below `deterministic.predicate_recheck_stall_cap` | **re-arm**: the task returns to `pending` with `milestone.at` advanced to now + `recheck_secs`, stamps nothing terminal and files **no** escalation. The runner records `predicate_recheck` and `predicate_verdict` and emits a `predicate_rearmed` event. A re-arm that cannot be written is a no-verdict leg instead (see below) |
| `75`, the streak reaches the cap (default 30) | born-at-L2 `milestone_check_stalled` (`critical`, `agent_role='orchestrator-deterministic'`), stamps `gate_escalated_at`, resets the streak to 0, task `blocked`. `resume` keeps waiting with a fresh streak. `abandon` cancels the gate, which releases its dependents because a cancelled dependency satisfies. To end a trigger chain, abandon its human gate first, then this gate |
| `75` **without** the declaration (no `recheck_secs`, or the milestone is not `dated`, e.g. a post-submit edit — task 3093) | today's `milestone_check_failed` escalation, plus one detail line naming the missing declaration. Never a silent re-arm |
| timeout / runner error (**no verdict**) | born-at-L2 escalation + task `blocked`, **no** `gate_escalated_at` stamp in *either* case — the check is simply re-attempted on the next dispatch. Category is `infra_issue` for an ordinary predicate, `milestone_check_failed` for a task carrying `metadata.recurrence` (§6.1) |

Exit `75` is `os.EX_TEMPFAIL`. The runner reads it as "not yet", a re-arm,
only when `before_done.recheck_secs` is declared **and** the milestone is
`dated` (`orchestrator/src/orchestrator/predicate_recheck.py::recheck_declaration`).
Otherwise it is an ordinary failing verdict, the third `75` row:
`milestone_check_failed`, `gate_escalated_at` stamped, task `blocked`. The
re-arm rewrites the `milestone` dict whole (`metadata_mode='merge'` is shallow) and writes three
keys in one update: `milestone`, `predicate_recheck`
(`{consecutive, first_rearmed_at, last_checked_at, next_check_at}`) and
`predicate_verdict`. The rewritten milestone keeps the link's first `at` as
`milestone.scheduled_fire_at`, which later re-arms never move; the scheduler
still reads only `at` (`shared/src/shared/milestone_rearm.py::rearmed_milestone`).
A re-arm whose metadata write is refused, or whose milestone has no readable
ISO fire time, re-pends nothing: it files the no-verdict category and blocks,
since an unadvanced `at` would re-dispatch at once into the same `75`. The
streak cap is the config leaf
`deterministic.predicate_recheck_stall_cap` (default `30`, hot-reloadable).
`predicate_verdict` is the parsed trailing-JSON tier of the payload described
below, refreshed on every verdict-bearing exit (`0`, `75`, other non-`0`) so a
stamp never outlives the check that produced it. A predicate that wants its
"not yet" share preserved emits it as a trailing JSON object. The authority is PRD C1 (`plans/completion-driven-triggers-prd.md`,
"C1 — the predicate exit-code contract gains a re-arm verdict"); the chain
that consumes it is PRD C2 and `docs/quality-findings-contract.md` §11. The
filing calls themselves live in `skills/_shared/filing-the-trigger-chain.md`.

The no-verdict row covers every way a run produces no exit code — the outer
wall-clock guard, the script overrunning its own `before_done.timeout_secs`,
a `script_root='factory'` whose factory root does not resolve at run time
(summary "Predicate script root unresolvable"), a stored `before_done` record
the runner refuses (a missing, non-string or blank `script`, a non-string
`cwd`, or a `script_root` the record may not use, reaching it through
`update_task`; summary "Predicate before_done refused
(check not run)"), and an unexpected error in the runner seam. Only a **non-zero exit** other than a declared re-arm `75` — a
real verdict — stamps `gate_escalated_at` and thereby latches the task into
the resume/resolve-to-done path.

**What the `rc == 0` `note` carries (task 3286):** `predicate check passed
(rc=0)`, plus — when the script emitted one — a single extracted payload:
either a **trailing JSON block** (re-dumped compactly) or the **last output
line if it is clean**, capped at 400 chars. Log-shaped lines (a leading
timestamp, or a standalone `DEBUG`/`INFO`/`WARNING`/`ERROR`/`CRITICAL`
token) are dropped, and an over-cap payload is replaced wholesale by an
elision marker rather than sliced mid-structure. An unrecognized shape
yields the verdict prefix alone.

The two extraction tiers give **different guarantees**. The trailing-JSON
tier is a true allowlist — only a parseable payload survives, and every
preceding log line is excluded structurally. The last-clean-line tier is a
best-effort heuristic with a log-shape *denylist*, so a log line under a
bare `name message` formatter (no timestamp, no level token) can still
reach the note; the cap bounds that to one ≤400-char line, and the
recurrence guard shares the same blind spot.

**If you want your predicate's verdict preserved, emit it as a trailing
JSON object** (the only tier with a real guarantee) **or as one clean final
line.** The reason for the bound is that
`note` is not a private field — fused-memory's reconciliation
`_format_outcome_echo` appends it to a Mem0 completion-summary write, so
whatever lands there is ingested into memory. Task 2902 is the specimen: a
chatty script's server-log noise reached the knowledge graph this way.
Nothing is lost to debugging — the orchestrator logs the raw output in full
at INFO before summarizing, and the non-`0` row below still carries it
verbatim in the escalation detail (an escalation is read by a human, never
memory-ingested). `scripts/scan_provenance_note_log_leaks.py` is the
read-only recurrence guard.

A predicate must be **safe to re-run**. It is either read-only, or an
idempotent action whose re-run can do no harm: the orphaned-worktree reclaim
removes worktrees as it checks, but it reclaims only what is still eligible
and never deletes a branch (OPERATIONS.md §"Orphaned-worktree reclaim
(04:00)", "The predicate acts", has the worked argument). An action that a
second run could repeat, compound or undo does not belong in a predicate.
That rule is why resolving the escalation (`resume`) safely **re-runs** the
check rather than trusting the resolution blindly —
it drives to `done`, re-files `milestone_check_failed`, or, for a gate
declaring `recheck_secs`, re-arms (§6's `75` rows) from whatever the check
reports this time. `kind='predicate'` **forbids**
`before_done.target_unit` (no unit to verify — no systemd inspect /
PID-verify on a predicate) and forbids top-level
`always_escalates=True` (predicate escalation is already conditional on a
non-zero exit); the `submit_task` guard enforces both. A predicate never
stamps `before_done_ran_at` / `before_done_verified_at` — by the rule above,
re-running it on crash-resume is harmless.

**Frozen-once delayed-anchor semantics:** for `mode='delayed'`, the
scheduler stamps `milestone_deps_satisfied_at` in a per-tick sweep the
first tick ALL of the task's dependencies (local and external) are `done`;
the timer then runs `after_secs` from that anchor. The anchor is a
**persisted wall-clock UTC ISO string**, not an in-memory/monotonic timer,
so a multi-day delay **survives orchestrator restarts** — it's recomputed
each tick from the persisted value, with no in-memory timer to lose. It is
frozen-once: a later dependency regression never rewrites the anchor or
restarts the timer. Dispatch still re-checks *live* deps at eligibility,
though — a milestone fires only when both the timer has elapsed **and**
deps are currently satisfied, so a regressed dependency still withholds
dispatch even after the timer elapses. A `delayed` milestone with no
dependencies has them trivially satisfied at filing, so its timer starts
immediately. `mode='dated'` simply withholds while `now < at`. A malformed
or unrecognized `metadata.milestone` value fails safe — withhold dispatch
indefinitely, with a one-time WARNING log — rather than dispatch early or
crash the tick.

Moving or adding a pure gate's milestone after it fired re-arms it (§5, "A
gate that fired prematurely"). One caveat: a new dependency does not
restart a `delayed` milestone's frozen-once `milestone_deps_satisfied_at`
anchor, so a gate that already carried that anchor re-fires as soon as the
dependency lands rather than `after_secs` later. It asks early; it never
skips the human.

**Exemplar** (autonomous — no human involvement unless the check fails):
"one week after task X lands, check merge flakiness is under 5%, else
escalate." A deterministic task depending on X, with:

```
{
  "milestone": {"mode": "delayed", "after_secs": 604800},  # 7 days
  "before_done": {
    "kind": "predicate",
    "script": "scripts/check_merge_flakiness.sh",
    "args": ["--window-days", "7", "--threshold", "0.05", "--value", "0.03"],
    "timeout_secs": 120
  },
  "always_escalates": false
}
```

(`--value` is normally populated by a wrapper that computes the measured
rate from CI logs — out of scope here; the script only owns the threshold
comparison, per its header.) The anchor stamps when X reaches `done`;
`after_secs` later the check runs. Exit `0` → `done`
(`deterministic-milestone`); non-zero → `milestone_check_failed` at L2
(same `agent_role` / severity / level as the born-at-L2 escalations in
§5) — predicate mode reuses the `DeterministicRunner` (§5), and the
delayed anchor waits on the same dependency gate described in §3.

**Exemplar — a predicate that may answer "not yet"** (re-checks daily,
until the check exits `0`). The complete `submit_task` metadata, with a
`dated` milestone (`recheck_secs` forbids `delayed`) and a factory-rooted
script:

```json
{
  "task_kind": "deterministic",
  "milestone": {"mode": "dated", "at": "2026-12-01T00:00:00+00:00"},
  "before_done": {
    "kind": "predicate",
    "script": "scripts/check_run_completion.py",
    "script_root": "factory",
    "args": ["--run", "review-dark_factory-20261004", "--threshold", "0.7", "--project-root", "<project_root>"],
    "timeout_secs": 120,
    "recheck_secs": 86400
  }
}
```

(`milestone.at` is the first check; every `75` moves it forward by
`recheck_secs`. The script's arguments are owned by PRD C3,
`plans/completion-driven-triggers-prd.md`.)

### 6.1 Recurring chains (`metadata.recurrence`)

A recurring job is not a self-rescheduling task — it is a **chain** of
`task_kind='deterministic'` predicate links, one per run. Completing a link
mints its successor, so every run, every failure, and every overdue check is
an ordinary visible task in the tree rather than opaque state inside a
systemd timer. See `docs/prds/recurring-deterministic-tasks.md`.

**`metadata.recurrence`** (set at `submit_task`; validated by the shared
`Recurrence` model):

```
{
  key: "<stable kebab-case chain id>",  # required; shared by EVERY link of one chain
  interval_secs: <int>,                 # required and > 0; cadence. Strict int:
                                        #   true / "86400" / 86400.0 are REJECTED,
                                        #   not coerced.
  minted_from: "<predecessor task id>", # mint-stamped; null on the seed link
}
```

`key` is the chain's identity: every link of one chain carries the same
value, so it doubles as a slug and a grep anchor (lowercase alphanumeric
segments joined by single hyphens, at most 100 characters — the same shape,
regex *and* length cap, as a memory topic slug).

`interval_secs` is measured from the predecessor's **terminal** time, never
from a missed slot: a late or long-running link shifts the whole chain
forward instead of accruing catch-up runs. There is no backfill.

**Mint-stamped field** (never author-supplied): `minted_from`, the
predecessor's task id. An author writes the seed link *without* it and it is
stamped on every successor — the same author-never-sets-it rule as §6's
`milestone_deps_satisfied_at`.

**Read it by VALUE, never by key presence.** `minted_from` is declared with a
`None` default, so a seed link an author wrote *without* the key comes back
out of any `parse_metadata` round-trip carrying an explicit
`"minted_from": null`. The seed-vs-successor discriminator is therefore
`minted_from is None`, which holds on both the as-authored and the
round-tripped form; `'minted_from' in recurrence` reads **true** for a
round-tripped seed and would misclassify it as a minted successor.

**Carrier contract.** A task carrying `recurrence` MUST be all three of:

- `task_kind='deterministic'`,
- `before_done.kind='predicate'` (§6's exit-code contract), and
- a valid `metadata.milestone` with `mode='dated'` — the link's fire time,
  which is what the mint advances by `interval_secs`. A `delayed` anchor has
  no fire time to advance from.

Anything else carrying `recurrence` is rejected at `submit_task` with a
structured `ValidationError` plus a hint, and **never persisted** — the
shape by `shared/src/shared/task_metadata.py::Recurrence` and the
cross-field carrier rules by
`fused-memory/src/fused_memory/middleware/deterministic_task_guard.py::_validate_recurrence`,
exactly the split §6's `Milestone` already uses.

**The carrier contract is submit-time only.** `submit_task` is the sole
boundary that checks the three-way relation above. `update_task` never runs
that guard, and the check the submodel registration buys at the write
boundary covers the `recurrence` *shape* alone. So a later `update_task`
that flips `before_done.kind` to `deploy`, deletes `metadata.milestone`, or
attaches `recurrence` to an existing normal task lands exactly the state
this contract forbids, with no error raised. That is not specific to
`recurrence`: it is the root cause task **3093** tracks, which `milestone`
(§6) and `task_kind` are already symptoms of. Don't do it. The mint does
re-verify the carrier of the link it renews, through
`deterministic_task_error`, and fails soft when it no longer holds; any other
consumer acting on a chain link should likewise re-verify rather than assume
submit-time validation still holds.

**75 re-arms in place; never mints.** A carrier whose predicate declares
`recheck_secs`, whose milestone is still `dated`, and which exits `75` (§6's
re-arm row) is not terminal: it returns to `pending`
with its own `milestone.at` advanced, so no successor is minted and the chain
holds one live link throughout. Minting happens only when the link completes
`done`. The chain gauge and the successor's run label read the link's
scheduled fire time (`shared/src/shared/milestone_rearm.py::scheduled_fire_at`),
not the re-armed `at`, so a carrier still re-arming past its fire time plus
grace reads overdue.

**Forbidden until ruled.** `recurrence` on a *deploy*-kind deterministic
task — or on any non-predicate `before_done`, or on `task_kind='normal'` —
is rejected. This is deliberately **unruled, not unimplemented** (PRD "Out
of scope"): a recurring chain of act-then-done deploys has no agreed
semantics for what re-running the action means. A future ruling can lift the
restriction; until one exists, the rejection *is* the contract.

**Exemplar** — the daily orphaned-worktree reclaim, seed link (note: no
`minted_from`). Its predicate acts as it checks, which §6's safe-to-re-run
rule allows because the sweep is idempotent. Its chain is documented in
OPERATIONS.md §"Orphaned-worktree reclaim (04:00)":

```
{
  "task_kind": "deterministic",
  "milestone": {"mode": "dated", "at": "2027-01-01T04:00:00+00:00"},
  "before_done": {
    "kind": "predicate",
    "script": "scripts/reclaim-orphaned-worktrees-predicate.sh",
    "timeout_secs": 900
  },
  "recurrence": {"key": "orphaned-worktree-reclaim", "interval_secs": 86400}
}
```

**What a carrier gets today.** Every escalation a carrier's deterministic
run files carries `category='milestone_check_failed'`, with one exception:
the stall-cap escalation of a carrier declaring `recheck_secs` is
`milestone_check_stalled` (§6's stall row). Both are deny-listed
(`escalation/src/escalation/authority.py::L2_AUTO_CLOSE_DENY_CATEGORIES`),
so a recurring job's failures are discriminable instead of disappearing into
the crowded `infra_issue` bucket; an alarm or route keyed on a carrier's
failures must match both. `milestone_check_failed` covers the no-verdict legs
in §6's table as well as the non-zero-exit verdict; the **stamp** rule in that table
is unchanged either way. A non-carrier predicate's no-verdict legs stay
`infra_issue`, and so do `kind='deploy'` deterministic tasks — the
deterministic-recon sweep's Source B auto-closer keys on that category to
resolve deploy-stranded escalations, so widening the carrier rule to deploys
would make that population un-auto-closable.

**Minting.** Completing a carrier link `done`, through any writer (the
orchestrator, `resolve_issue`, an interactive `set_task_status`), mints
exactly one `pending` successor at the fused-memory interceptor. It copies
`description`, `details`, `priority`, `task_kind`, `before_done`, `files` and
`recurrence.{key, interval_secs}`; it gets `recurrence.minted_from` = the
predecessor's id, `metadata.source='recurrence-mint'`, and `milestone.at` =
the predecessor's persisted terminal time (the `updatedAt` its `done` write
stored) plus `interval_secs` (whole seconds, no catch-up). The title is the
chain's base title plus a ` [due <at>]` run label, not a verbatim copy: the
store's `candidate_key` UNIQUE index counts `done` rows, so a same-title,
same-files successor would be refused as a duplicate of its own predecessor
(`fused-memory/src/fused_memory/middleware/recurrence_mint.py::_successor_title`).
`cancelled` ends the chain, and an existing non-terminal link with the same
`key` suppresses the mint. A mint failure never fails the status write: it
logs `recurrence_mint_failed:`. A request cancelled after its `done` write
committed does not abandon the mint, which runs on to completion; a mint that
is itself cancelled logs that same line. A link completed inside the same
wall-clock second as its predecessor would give its successor its own run
label, so that mint fails the same way.

A failed mint, or a crash between the `done` write and the mint, leaves the
chain *broken*: its current link is `done` and no live link exists
(`shared/src/shared/recurrence_chains.py::current_links` is the one
definition of a chain's current link). It stays broken until fused-memory's
re-mint sweep
(`fused-memory/src/fused_memory/middleware/recurrence_mint.py::run_remint_sweep_loop`)
repairs it. The sweep runs at startup and then hourly. Under the write lock it
re-reads each chain it found and leaves alone one that is no longer broken,
then mints through the same C-2-checked path, so a re-run never double-mints
and a chain ended since the sweep looked stays ended. It anchors the
successor's `at` on the predecessor's stored terminal time. Each repair logs a
`recurrence_remint:` WARNING and journals a `task_created` event with
`trigger='remint_sweep'`. A chain that still cannot be minted, such as the
same-second run-label collision or a carrier that no longer verifies, logs
`recurrence_mint_failed:` on every sweep.

---

## 7. Per-task model pins (`metadata.model_overrides`)

Set `metadata.model_overrides` on a task to pin specific agent roles to a
specific model for that task only — the highest-precedence layer in the
orchestrator's route resolver (see `ARCHITECTURE.md`'s routing section for
the full layered precedence and the operator-facing `routing.*` config
block).

**Shape:** an object mapping full role name → model string:

```
{
  "implementer": "opus",
  "reviewer_comprehensive": "haiku"
}
```

**Validation split** — submit-time SHAPE guard vs. resolve-time model
STRING check, because fused-memory does not know the orchestrator's
allowlist:

- `submit_task`/`update_task` shape-validate at write time via
  `shared.task_metadata.validate_model_overrides` against
  `KNOWN_ROLE_NAMES` — an unknown role name, or a non-string/empty-string
  model value, raises `ValidationError` and the write is rejected. The
  fused-memory `model_overrides_guard` mirrors this at both `submit_task`
  and `update_task`.
- The orchestrator resolver separately validates the model *string*
  against `routing.allowed_models` (and any configured per-model ceiling)
  at resolve time, fail-safe.

**Fail-safe semantics:** a well-formed override naming a model outside
`routing.allowed_models` (or past its configured daily ceiling) is skipped
at resolve time, recorded in `RoutingDecision.rejected`, WARN-logged, and
never blocks dispatch — the override is the resolver's highest-precedence
layer (`metadata_override`) and sets `model` only (never
effort/budget_usd/max_turns).

**Role-name caveat:** keys must be the full dispatch role name from
`orchestrator.agents.roles.ROLES` (e.g. `implementer`,
`reviewer_comprehensive`), not a collapsed config key.
`resettled_adjudicator` and `blocker_severity_checker` are also pinnable full
dispatch names, though they are outside `ROLES`. `reviewer` and `module_tagger` are accepted by
the shape guard (`KNOWN_ROLE_NAMES` is a superset covering `ROLES`, the
dispatch identities outside it such as `resettled_adjudicator` and
`blocker_severity_checker`,
`ModelsConfig`'s collapsed key `reviewer`, and the retired names in
`shared.task_metadata.RETIRED_ROLE_NAMES`) but are accepted-but-**inert**
as override keys — the resolver's layer-1 reader keys strictly on the
literal `role_name` it was invoked with, never a collapsed config key, and
no dispatch site uses a retired name, so an override authored under either
silently never matches at resolve time.

The full known-role set today (`shared.task_metadata.KNOWN_ROLE_NAMES`):

```
architect, implementer, debugger, reviewer, reviewer_comprehensive,
merger, steward, module_tagger, deep_reviewer, judge, simple_task,
leaf_owner, resettled_adjudicator, blocker_severity_checker
```

Of these, `reviewer` is the accepted-but-inert collapsed config key, and
`module_tagger` is a retired name (accepted and inert, kept for historical
pins only) — never use either as a `model_overrides` key if you want the
pin to actually take effect.

---

## 8. Task metadata vocabulary & census

`parse_metadata` (`shared/src/shared/task_metadata.py`) validates every
task's `metadata` blob on read and write and returns a list of
`SchemaWarning`s for anything it can't reconcile; the write-boundary
backend logs one WARNING line per warning via `_emit_schema_warning`
(`fused-memory/src/fused_memory/backends/sqlite_task_backend.py`). This is
the schema-drift census that enforce-gate runbooks grep for.

**Census line and the `code=` discriminator:**

```
task_metadata.schema_warning task_id=<id> code=<class> field=<key> error=<message>
```

The literal `task_metadata.schema_warning` token is the stable grep
anchor — never move or rename it. `code=` is the warning's class
discriminator (`unknown_key`, `invalid_field`, `invalid_submodel`,
`unparseable_json`, `not_an_object`, `invalid_metadata`). Separate
enforcement-relevant classes from routine vocabulary noise with:

```
grep 'task_metadata.schema_warning' | grep -v code=unknown_key
```

### Tier-A: blessed keys

A frozenset of load-bearing conventional metadata keys is exempted from the
`unknown_key` scan even though these are not (yet) typed `TaskMetadata`
fields. The default ground for blessing a key is that real writers
(orchestrator, curator, `DeterministicRunner`, escalation flows) already rely
on it; a Meaning cell names the ground only where it differs. This is
`_BLESSED_METADATA_KEYS` in `shared/src/shared/task_metadata.py`, one row per
key. "authors" in the Writer column means a prose convention with no code
writer, and "none in code" means no code reads the key. The point-in-time
census behind a blessing is in commit history, not here:
`git log -S"'<key>'" -- shared/src/shared/task_metadata.py` finds the
blessing commit. For a key the frozenset spells by a constant (an upper-case
entry such as `PURE_GATE_FROM_KEY`), search for the constant's name instead:
`git log -S PURE_GATE_FROM_KEY -- shared/src/shared/task_metadata.py`. The
figures the frozenset's comments carried until task 9244 are in its
`refactor(9244)` commit, which `-S` does not surface for every key;
`git log --grep='refactor(9244)' -- shared/src/shared/task_metadata.py` finds
it.

<!-- tier-a-blessed-keys-table:begin -->

| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `_causation_id` | reconciliation stage filings, e.g. `fused-memory/src/fused_memory/reconciliation/policies/briefing_refresh.py::queue_briefing_refresh_tasks` | `fused-memory/src/fused_memory/middleware/cross_project_provenance.py`, `fused-memory/src/fused_memory/middleware/task_creation_journal.py::CreationAttribution.from_submission` | The id of the reconciliation run whose stage filed the task; it decides the origin project of a cross-project filing (§1). |
| `agent_id` | authors and stage filers (write-tagging convention, §1) | none in code | The agent that filed the task. |
| `audit_trail_rotation` | `fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._with_bounded_audit_trail` | the same, through `fused-memory/src/fused_memory/recon_state/audit_trail_rotation.py` | The rotation rollup of a long-running audit-trail task (§10). |
| `before_done_ran_at` | `DeterministicRunner` (`orchestrator/src/orchestrator/deterministic_runner.py`), `orchestrator/src/orchestrator/harness.py::Harness._action_teardown_and_set_status` | `DeterministicRunner`, `orchestrator/src/orchestrator/harness.py::_deterministic_deploy_stranded` | Runner stamp: when the `before_done` action ran, so a crash-resume does not run it twice (§5). |
| `before_done_verified_at` | `orchestrator/src/orchestrator/deterministic_runner.py::DeterministicRunner._writeback_deploy_success` | `DeterministicRunner`, `orchestrator/src/orchestrator/harness.py::_deterministic_deploy_stranded` | Runner stamp: when a deploy's restart was verified (§5). |
| `before_done_verified_pid` | `orchestrator/src/orchestrator/deterministic_runner.py::DeterministicRunner._writeback_deploy_success` | `DeterministicRunner` (crash-resume) | Runner stamp: the PID the verified deploy recorded, carried into `done_provenance` on a crash-resume (§5). |
| `branch_base_sha` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._write_branch_base_sha`, `scripts/restamp_degenerate_branch_bases.py` | the already-landed gates (`orchestrator/src/orchestrator/harness.py::Harness._already_landed_dispatch_gate`, `orchestrator/src/orchestrator/merge_lane/landing_evidence.py`), `escalation/src/escalation/git_authority.py` | The commit the task's branch was cut from. |
| `cancel_dispositions` | the cancel gate (`fused-memory/src/fused_memory/middleware/cancel_children_gate.py`) | the residue backstop, `get_cancel_children`, `/review` phase 3 | A child's per-parent cancel disposition records; also a `SLICES` row (below). |
| `cancel_reason` | the status write that enters `cancelled` (`fused-memory/src/fused_memory/middleware/cancel_reason_gate.py`), `scripts/migrate_cancel_reasons.py` | the `cancel_reason_write_authority` check in `fused-memory/src/fused_memory/backends/sqlite_task_backend.py` | Why a task was cancelled (§9 "Retiring a task"); also a `SLICES` row (below). |
| `capability_manifest` | authors (an older PRD decompose convention) | none in code | The path of a PRD's capability manifest. Current sidecars are derived from `prd_path` by `shared/src/shared/capability_manifest.py::sidecar_path`. |
| `claimant_exception` | `fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._apply_status_transition` | `shared/src/shared/task_claimant.py::ledger_covers_claimant` | Ledger entry for a terminal write that honoured an explicit claimant (shape below). |
| `combined_at` | the task curator's combine flow (`fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._execute_combine`) | none in code | When the automated task curator combined another task into this one. |
| `complexity` | authors; `fused-memory/src/fused_memory/middleware/curator_complexity_hint.py::with_complexity_hint` | `orchestrator/src/orchestrator/simple_task_gate.py::is_declared_simple_task`, `orchestrator/src/orchestrator/routing.py` | `"simple"` routes the task to the single-agent fast path (§4). |
| `consumer_ref` | `/prd` decompose (`skills/prd/references/decompose-mode.md`) | none in code | The downstream task or user surface that consumes the leaf. |
| `cross_repo` | the fused-memory submit path (`fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._attach_cross_repo_marker`), when the task's `metadata.files` are all owned by one other registered project and the filer is registered | the dispatch-time admission gate (`orchestrator/src/orchestrator/cross_repo_gate.py`), which blocks the task before any agent spins up, and the pre-merge narrowing gate (`orchestrator/src/orchestrator/merge_lane/gates.py::is_cross_repo_task`) | Marks a cross-repo deliverable (§3.2.1). |
| `cross_repo_project` | the same as `cross_repo` | `orchestrator/src/orchestrator/cross_repo_gate.py` | The project that owns a cross-repo task's files (§3.2.1). |
| `cross_repo_refile_of` | the refile saga, on a created destination (`fused-memory/src/fused_memory/middleware/task_refile.py::_RefileRun._ensure_destination`) and on an adopted one (`fused-memory/src/fused_memory/middleware/task_refile.py::_RefileRun._ensure_adopted`) | `fused-memory/src/fused_memory/middleware/task_refile.py::TaskRefile._destination` (finds an earlier refile's destination, and refuses to adopt a task that names another source), `fused-memory/src/fused_memory/middleware/task_refile.py::_RefileRun._verify` (no source write until the destination reads back with it), and PRD lineage (`shared/src/shared/prd_attribution_core.py::parse_link` via `LinkField.CROSS_REPO_REFILE_OF`, which classifies the cross-project ref as an unresolvable `cross_project_link`) | On a refiled task's destination: the `"<pid>:<id>"` ref of the source it was refiled from (§1 "Refiling a misfiled task"). |
| `curator_action` | the task curator's combine flow (`fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._execute_combine`) | `scripts/audit_combine_gate_marker_loss.py` | The automated task curator's verdict on the task. Not the human curator of the `human_curator_*` keys: the prefixes keep the two actors apart. |
| `curator_justification` | the task curator's combine flow (`fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._execute_combine`) | none in code | The automated task curator's stated reason for its verdict. |
| `dedupe_skipped` | the task curator (`fused-memory/src/fused_memory/middleware/curation_deferral.py::dedupe_skipped_marker`) | the re-dedupe sweep; follow-up packing (`fused-memory/src/fused_memory/middleware/pack_sweep.py`) | `{reason, at}`: a create no curator verdict judged, or one judged over a pool every corpus stream refused to read (`corpus-refused: <streams>`). The re-dedupe sweep key. |
| `dry_run_proposals` | `orchestrator/src/orchestrator/dry_run_unblock.py::run_dry_run_unblock` | `orchestrator/src/orchestrator/b3_gate.py`, `orchestrator/src/orchestrator/agents/briefing.py::BriefingAssembler._format_prior_proposal` | The dry-run unblock proposals recorded for a blocked task. |
| `escalation_id` | follow-up and suggestion filers; `submit_task` derives it for a follow-up bundle (`followup_items`, below) | `fused-memory/src/fused_memory/middleware/r4_idempotency.py::check_r4`, `fused-memory/src/fused_memory/middleware/cancel_children_gate.py` | The escalation a filing answers; with `suggestion_hash`, the R4 idempotency key. |
| `execution_class` | recon-stage filers and authors | the fused-memory submit-boundary guards (below) | Routes `operational` and `decision` work to a human (§4). Blessed, not typed (below). |
| `execution_path` | authors | `shared/src/shared/execution_path.py::declared_execution_path` | `"leaf_owner"` gives the task to one leaf-owner session (§4). |
| `failing_test_keys` | the three filers (flake ledger, main-health fix filer, offline lane), through `orchestrator/src/orchestrator/failing_test_owner.py::owner_metadata` / `::record_sighting` | `orchestrator/src/orchestrator/failing_test_owner.py::find_open_owners` | The failing-test index keys an owner task holds: one open owner per failing test, whichever filer met it first. |
| `failing_test_sightings` | the same three filers, through `orchestrator/src/orchestrator/failing_test_owner.py::record_sighting` | none in code (forensics) | The `{filer, test}` sightings folded onto an adopted owner by the filers that met its failing tests later. |
| `filed_from_project` | follow-up filers; the `submit_task` boundary | `shared/src/shared/filing_origin.py::filed_from_project` | The project a filing came from (§1, §3.5). |
| `files_tagged_at` | none (retired 2026-08 with the module tagger, task 4523) | `scripts/census_tagger_debris.py` | When the module tagger stamped the task. Blessed for historical carriers. |
| `force_full_path` | authors; `orchestrator/src/orchestrator/harness.py::Harness._dispatch_auto_eval_redo` | `orchestrator/src/orchestrator/execution_path.py::_has_runtime_veto` | `true` forces the full architect path (§4). |
| `gate_escalated_at` | `DeterministicRunner` | `DeterministicRunner` | Runner stamp: when a pure gate escalated (§5). |
| `gate_escalated_preconditions` | `DeterministicRunner`, through `orchestrator/src/orchestrator/gate_preconditions.py` | `orchestrator/src/orchestrator/gate_preconditions.py` | Runner stamp: what a pure gate waited on when it escalated (shape below). |
| `grammar_confirmed` | `/prd` decompose, as the reify overlay's substrate-confirmed flag (`skills/prd/references/project-overlay.md`) | none in code | The substrate the leaf builds on is confirmed to exist. |
| `human_curator_adjudicated_at` | the human curator, through `update_task` | `DeterministicRunner`'s pure-gate resume guard | ISO-8601 proof that the content review happened (contract below). |
| `human_curator_gate` | authors of a pure gate | `DeterministicRunner`'s pure-gate resume guard; the `shared/src/shared/task_metadata.py` cross-field validator | Marks a pure gate that only a human's content adjudication can close (contract below). |
| `human_decomposed` | `fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._submit_task_planning_mode`, on every planning-mode birth | `fused-memory/src/fused_memory/middleware/followup_hold.py` | The task was born in a planning-mode batch (§3.4). |
| `invariants` | authors (prose convention) | none in code | The design invariants (`docs/legibility/design-invariants.md`) the task touches. Tier-B canonical for `inv`. |
| `last_blocked_at` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._mark_blocked` | `orchestrator/src/orchestrator/agents/briefing.py::BriefingAssembler._format_prior_proposal` | When the task last blocked; the briefing's stale-briefing check. |
| `main_health_signature` | `orchestrator/src/orchestrator/main_health_fix_owner.py` | the same, through `find_tasks_by_metadata` | The sha-independent main-break signature a fix-main task owns; its dedupe key. |
| `merge_carrier_hold` | an operator or skill, through `update_task`; `Scheduler.mark_done` resets it | `orchestrator/src/orchestrator/merge_deferred_recovery.py::ParkedMember.from_task` | The record `{holder, since, reason}` keeps the abandoned merge-deferred sweep off a hand-parked carrier (below). |
| `merge_first_enqueued_at` | none since task 2172 moved the stamp to `RetryLedger.merge_first_enqueued_at` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._stamp_first_merge_enqueue`, a legacy fast path that adopts a numeric value | When the task first entered the merge queue. Blessed for historical carriers. |
| `merge_lane` | `orchestrator/src/orchestrator/main_health_fix_owner.py::build_main_fix_task_arguments`, `orchestrator/src/orchestrator/offline_lane_filing.py`, the operator tool `escalation/src/escalation/server.py::merge_relane` | `orchestrator/src/orchestrator/merge_lane/worker.py::lane_for_task_metadata`, `escalation/src/escalation/merge_lane_resolution.py::resolve_merge_lane` | The merge-queue priority lane, `normal` or `high` (below). Blessed for being load-bearing and stable, not for corpus volume. |
| `merge_phase_liveness` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._stamp_merge_phase_entered`, cleared by `::_clear_merge_phase_entered` | none in code | `{entered_at}`, stamped at merge entry. Stays blessed for historical carriers once task 9614 retires the writer. |
| `modules` | none (retired 2026-08) | `orchestrator/src/orchestrator/cli.py` (task listing), `scripts/mint_hard_v2_fixtures.py` | Historical carriers only; rejected on new submissions (below). |
| `optimistic_path` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._stamp_optimistic_path` | `orchestrator/src/orchestrator/auto_eval_trigger.py::optimistic_block` | Which optimistic shortcut the run took (`simple_task`, `revalidation_skip`, `leaf_owner`), for the auto-eval trigger. |
| `origin_finding_id` | authors (LLM prose convention) | none in code | The retired alias of `source_finding_id`, kept blessed for its landed carriers. Corpus dominance, `esc-3796-1` (below). |
| `pending_since` | `fused-memory/src/fused_memory/backends/sqlite_task_backend.py::stamp_pending_since` | `orchestrator/src/orchestrator/pending_age.py::read_pending_age` | Machine-authored: when the task last landed in `pending`. Stripped from caller writes (below). |
| `pending_since_backfilled` | the task-store back-fills (`fused-memory/src/fused_memory/backends/sqlite_task_backend.py`) | the dashboard task views | Machine-authored: marks a row a back-fill anchored from `updated_at` (below). |
| `plan_authored_at` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._mirror_plan_text_fp` | `fused-memory/src/fused_memory/middleware/amendment_advisory.py::amendment_advisory`, `fused-memory/src/fused_memory/middleware/pack_sweep.py` | When the task's plan was authored. |
| `plan_text_fp` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._mirror_plan_text_fp` | `fused-memory/src/fused_memory/middleware/amendment_advisory.py::amendment_advisory` | Fingerprint of the task text the plan was authored against (§9 "Amending a planned task's text"). |
| `prd_path` | `/prd` decompose and other PRD-bound filers | `fused-memory/src/fused_memory/server/manifest_stamping.py`, `fused-memory/src/fused_memory/server/manifest_resync.py`, `fused-memory/src/fused_memory/middleware/followup_hold.py` | The PRD the task belongs to; its capability-manifest sidecar is derived from it. Tier-B canonical. |
| `prd_task_label` | `/prd` decompose | `fused-memory/src/fused_memory/server/manifest_stamping.py`, `fused-memory/src/fused_memory/server/manifest_resync.py` | The task's label in its PRD's decomposition plan, byte-for-byte the sidecar's `label`. Tier-B canonical. |
| `predicate_recheck` | `orchestrator/src/orchestrator/predicate_recheck.py` | the same | Runner stamp: a predicate's re-arm streak (below, §6). |
| `predicate_verdict` | `orchestrator/src/orchestrator/predicate_recheck.py` | `orchestrator/src/orchestrator/review_due.py` | Runner stamp: a predicate's parsed JSON payload (below, §6). |
| `premise_correction` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._write_back_premise_corrections`, through `Scheduler.amend_task_text` | `orchestrator/src/orchestrator/premise_correction.py::amendment_for` | The plan-time premise corrections written back to the task text; the write-back's idempotency record. |
| `program` | authors (prose convention) | none in code | The multi-task program the task belongs to. |
| `program_stream` | authors (prose convention) | none in code | The program workstream the task belongs to. |
| `ptodo_fingerprints` | `orchestrator/src/orchestrator/ptodo_liveness_sweep.py` | the same, through `find_tasks_by_metadata` | The PTODO findings a healing task carries; its dedupe key. |
| `pure_gate_from` | `shared/src/shared/pure_gate_provenance.py::pure_gate_stamped` | `fused-memory/src/fused_memory/middleware/operational_routing_guard.py` | Machine-written: which conversion rewrote a submission into a pure gate (below). |
| `reblock_guard` | `orchestrator/src/orchestrator/harness.py::Harness._check_reblock_guard` | the same | `{count, signature}` of repeated same-signature re-blocks; past the threshold the blocked-to-pending flip is withheld. |
| `recurrence` | authors; successors by `fused-memory/src/fused_memory/middleware/recurrence_mint.py` | `DeterministicRunner`, `fused-memory/src/fused_memory/middleware/deterministic_task_guard.py`, `shared/src/shared/recurrence_chains.py::recurrence_key` | A recurring chain's spec (§6.1); also a `SLICES` row (below). |
| `refiled_as` | the refile saga (`fused-memory/src/fused_memory/middleware/task_refile.py::_RefileRun._stamp_source`) | the same saga, on a re-run | On a refiled source: the `"<pid>:<id>"` ref of its destination (§1 "Refiling a misfiled task"). |
| `related_memory_ids` | the recon Stage 1/2 prompts (`fused-memory/src/fused_memory/reconciliation/prompts/`) | none in code | The memory ids the originating finding cites. Corpus dominance, `esc-3796-1` (below). |
| `related_tasks` | authors (LLM prose convention) | none in code | Related tasks. Tier-B canonical; corpus dominance, `esc-3796-1`; blessed rather than typed or retired (Known gaps). |
| `review_suggestions_not_filed` | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._note_unfiled_suggestions` | the same | Review suggestions the workflow did not file; shape `orchestrator/src/orchestrator/review_suggestions/not_filed.py::UnfiledSuggestion`. |
| `rider_of` | `fused-memory/src/fused_memory/middleware/rider_carry.py`, only | `orchestrator/src/orchestrator/riders.py::offerable`, `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._reconcile_rider_carry`, and `pack_sweep.py`, `cancel_children_gate.py` and the combine in `task_interceptor.py` under `fused-memory/src/fused_memory/middleware/` | The id of the host task that carries this held follow-up, an int; absent when no host does (below). |
| `source` | every filer (`agent-followup`, `prd-decomposition`, `review-all`, ...) | `fused-memory/src/fused_memory/middleware/followup_hold.py::filed_as_followup` | The channel the task was filed through. |
| `source_finding_id` | authors (LLM prose convention) | none in code | The finding the task was spawned from. Tier-B canonical; corpus dominance, `esc-3796-1` (below). |
| `spawn_context` | follow-up and sweep filers, e.g. `orchestrator/src/orchestrator/review_suggestions/curator_intake.py`, `orchestrator/src/orchestrator/flake_ledger.py` | `fused-memory/src/fused_memory/middleware/followup_hold.py::filed_as_followup`, `fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._build_candidate` | What spawned the filing (`agent_followup`, `review_suggestions`, ...). |
| `spawned_from` | follow-up filers; redo and host-half successors | `fused-memory/src/fused_memory/middleware/followup_parent.py::with_unfinished_parent_edge`, `fused-memory/src/fused_memory/middleware/cancel_children_gate.py` | The task the filing was spawned from (§3.5). |
| `stage1_finding_id` | authors (LLM prose convention) | none in code | The Stage-1 finding specifically, not an alias (Tier-B below). Corpus dominance, `esc-3796-1`. |
| `stream` | authors (prose convention) | none in code | The workstream the task belongs to. |
| `substrate_confirmed` | `/prd` decompose, as the default substrate-confirmed flag | none in code | The substrate the leaf builds on is confirmed to exist. |
| `suggestion_hash` | follow-up and suggestion filers; `submit_task` derives it for a follow-up bundle (`followup_items`, below) | `fused-memory/src/fused_memory/middleware/r4_idempotency.py::check_r4`, `fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._check_escalation_idempotency` | The filed suggestion's identity; with `escalation_id`, the R4 idempotency key. |
| `superseded_by` | the cancel gate (`fused-memory/src/fused_memory/middleware/cancel_children_gate.py`) | the residue backstop, `get_cancel_children`, `/review` phase 3 | A cancelled parent's superseders (below). Tier-B canonical. |
| `trigger_chain` | authors (`skills/_shared/filing-the-trigger-chain.md`) | the submit guards (`fused-memory/src/fused_memory/middleware/trigger_chain_guard.py`, `fused-memory/src/fused_memory/middleware/deterministic_task_guard.py`) | A completion-driven trigger-chain record; also a `SLICES` row (both below). |
| `user_observable_signal` | `/prd` decompose (`skills/prd/references/gates.md`) | none in code | The leaf's user-observable signal of delivery. |

<!-- tier-a-blessed-keys-table:end -->

`tests/scripts/test_task_authoring_blessed_keys_drift.py` (task 3780) pins
this table's Key column to `_BLESSED_METADATA_KEYS`, so keep edits inside the
`tier-a-blessed-keys-table` markers, with exactly one backticked key in each
Key cell. The Writer, Reader and Meaning cells are not machine-checked.

Blessed keys are normally disjoint from typed `TaskMetadata` fields and
`shared/src/shared/task_metadata.py::SLICES` rows, which already suppress
`unknown_key`. `recurrence` (§6.1), `cancel_dispositions`, `cancel_reason`
(§9) and `trigger_chain` (`plans/completion-driven-triggers-prd.md` C2) are
the four deliberate overlaps: each is *also* a `SLICES` row, so each is doubly
exempt. The blessing is deliberate belt-and-braces. It keeps the key
suppressed if its `SLICES` row is ever removed, and it is what makes
`fused-memory/scripts/migrate_task_metadata_to_x_namespace.py` refuse to
`x_`-namespace it, which for a slice-backed key with live readers is the
correct refusal.

Three of the entries belong to the completion-driven trigger chain
(`plans/completion-driven-triggers-prd.md` C1/C2;
`docs/quality-findings-contract.md` §11):

- **`trigger_chain`** — author-set, typed
  (`shared/src/shared/task_metadata.py::TriggerChain`):
  `{role: 'completion_gate' | 'human_gate', skill: 'review' | 'hotspot-survey' | 'review-all', run_id, superseded_by}`.
  `skill` is the bare name (no leading slash) and `run_id` must start with
  `<skill>-`. The submit guard enforces the carrier rules (a completion gate
  is a dated `recheck_secs` predicate; a human gate is a pure gate) and allows
  one open chain per project and skill. Both are submit-time only (task 3093).
  The filing calls are in `skills/_shared/filing-the-trigger-chain.md`.
- **`predicate_recheck`** — runner-stamped, never author-supplied: the
  re-arm streak `{consecutive, first_rearmed_at, last_checked_at, next_check_at}`
  (§6).
- **`predicate_verdict`** — runner-stamped, never author-supplied: the
  predicate's trailing JSON-object payload, parsed; or
  `{"elided": true, "chars": N}` over the 400-char cap; or `null` when a
  declared `75` carried no JSON object (§6).

`gate_escalated_preconditions` is runner-stamped, never author-supplied:
`{dependencies, external_deps, milestone}`, what a pure gate waited on when
it escalated, written beside `gate_escalated_at` (§5).

`pure_gate_from` is machine-written at conversion, never author-supplied: the
`submit_task` tool drops a caller-supplied value (metadata cloned from
`get_task`, say), and `shared/src/shared/pure_gate_provenance.py::pure_gate_stamped`
stamps it with a
`shared/src/shared/pure_gate_provenance.py::PureGateTrigger` value (§4). It
is written only when the conversion rewrote the submission's routing: a
submission that already declared the pure-gate shape
(`task_kind='deterministic'` with `always_escalates=True` and no
`before_done`) is never stamped, whatever its `execution_class` (the rule is
`shared/src/shared/pure_gate_provenance.py::is_pure_gate_shape`). It is history,
not current state: `update_task`'s shallow metadata merge keeps it after a
retype, so a watcher or retype workflow pairs it with the current
`task_kind`/`always_escalates` before treating a task as a mis-filed conversion.

`deferral` is, like `milestone`, a registered submodel
(`shared/src/shared/task_deferral.py::DeferralRecord`) and deliberately not
Tier-A blessed. Only the status writers write it: `set_task_status` and
`commit_planning` stamp it, and every exit from `deferred` removes it.
`update_task` and `submit_task` refuse any add, alter or removal with
`deferral_write_authority`; an unchanged echo of the stored record passes.
Its shapes and use are §9 "Deferring a task".

`merge_rejoin` is a registered submodel
(`shared/src/shared/merge_rejoin_record.py::MergeRejoinRecord`, cardinality
dict), machine-only and deliberately neither Tier-A blessed nor
`x_`-namespaced. It holds a restart rejoin's `stamp` and the `count` of
rejoins since the task last landed (plans/one-merge-request-per-task-prd.md
D18, D19). Its writers are the recovered-merge owner, which stamps it; the
rejoining workflow, which consumes the stamp; and `Scheduler.mark_done`,
which resets it. Each writes in merge mode, and only `mark_done` writes
another key in the same update: `merge_carrier_hold`, below. Authors must
not write it. Operator meaning: `OPERATIONS.md` §"Restart rejoin".

`merge_carrier_hold` is Tier-A blessed, with its one home in
`shared/src/shared/merge_carrier_hold.py`. Its value is the record
`{"holder": "<session or skill>", "since": "<ISO-8601 UTC>", "reason": "<what
it waits for>"}`, and while it is set the abandoned merge-deferred sweep never
re-drives the hand-parked carrier. The sweep files a blocking
`merge_carrier_hold_overdue` L1 once the hold is older than 24 h. A bare `true`
is the legacy form: it still holds, and alarms at once because its age is
unknown. A record missing a field, or whose `since` has no UTC offset, does not
hold. An operator or a skill sets the record with `update_task`, and
`Scheduler.mark_done` resets the key to `false` at the done write. Operator
meaning: `OPERATIONS.md` §"Abandoned merge-deferred members (task 4737)".

`superseded_by` and `cancel_dispositions` are the cancel-with-children
vocabulary (contract `plans/cancel-with-children-prd.md` §4.8). Their shapes
live in `shared/src/shared/cancel_dispositions.py`; read them there. A
cancelled parent carries `superseded_by: list[int]`, the tasks that replace
it. Each child carries `cancel_dispositions`, a list holding one entry per
cancelled parent. An entry's `parent` is always qualified as
`"<project_id>:<id>"`, because an external dependent's entry lives in another
project's store, where a bare id names a different task.

`cancel_reason` is the record of why a task was cancelled (§9 "Retiring a
task"); its shapes live in `shared/src/shared/cancel_dispositions.py`
(`CancelReason`, `CancelReasonRecord`). Its writer is the status write that
enters `cancelled`, plus `scripts/migrate_cancel_reasons.py`, which stamps
the `legacy` kind on cancelled rows filed before the gate through the
`stamp_legacy_cancel_reason` seam. `update_task` and `submit_task` refuse any
add, alter or removal with `cancel_reason_write_authority`; an unchanged echo
of the stored value passes (task 14074). A stored
`cancel_reason` that is not a record (pre-gate free text, or any other value,
kept as its JSON) moves aside in the write that stamps a record, whether the
migration's or a later cancel's: to `x_cancel_reason`, or, when that already
holds other text, to the first free `x_cancel_reason_<n>` (n from 2). A null
one is simply overwritten. So no stored value ever refuses a cancel
(`shared/src/shared/cancel_dispositions.py::preserved_text_fields`). Authors
pass it as the `cancel_reason` argument, never through `update_task`.

`declared_scope` is the size a task declared when it was filed. It is a
registered submodel (`shared/src/shared/declared_scope.py::DeclaredScope`,
cardinality dict), machine-only and deliberately not Tier-A blessed. Its
`band` is one of `undeclared`, `narrow`, `moderate`, `broad`; the thresholds
live only in that module's `derive_declared_scope`. `submit_task` stamps it
once, `basis='submit'`, on both creation paths (ticket and planning mode).
`submit_task` and `update_task` refuse any add, alter or removal with
`declared_scope_write_authority`; an unchanged echo passes, so a replace-mode
write must carry it verbatim. The refusal's `reason` is `added`, `altered` or
`removed` (a replace that omits the key), and its `stored` is the stamp on the
row, or null when it has none. It is never re-derived at plan refinement or at
`done`. The only re-stamp is a curator combine (`basis='combine'`, task
8415). An absent key, on a task filed before the stamp existed, means no
information, never `undeclared`. The modules allowed to import it are pinned
by `tests/repo_guards/test_declared_scope_readers.py`
(`plans/follow-up-filing-shape-prd.md` §3 decisions 6–8), and no verify,
merge-lane, triage or routing path may read it: the same test fails if one of
those modules names the key or anything `shared.declared_scope` exports.

`followup_items` is the list of observations one follow-up task was filed to
address. It is a registered submodel
(`shared/src/shared/followup_items.py::FollowupItem`, cardinality list),
machine-keyed and deliberately not Tier-A blessed. Each item is `{key,
summary, files, origin_task, origin_escalation_id}`: `summary` is one line of
at most 300 chars and `files` is non-empty. On creation `submit_task` derives
every R4 key server-side, on both creation paths
(`shared/src/shared/followup_items.py::with_derived_bundle_keys`):
`origin_task` is `spawned_from`, or `unparented` without one; each item's
`key`; the top-level `escalation_id` `agent-followup-<parent>`, absent when
unparented; and the top-level `suggestion_hash` over the sorted item keys. Any
caller value for these is overwritten. It refuses, with error
`followup_items_refused` and a `reason` of `not_a_list`, `invalid_item`,
`item_count`, `duplicate_key` or `undeclared_files`, a bundle outside 1..5
items, one that repeats a key, or one with an item file missing from
`metadata.files`. A submission without the key keeps its caller-supplied R4
keys: steward and review-cycle filings, and pre-bundle singles, which
`legacy_item` reads as one item. `merge_items` is the one union every later
writer uses. The architect briefing renders the list numbered, and in v1 only
architect and implementer filers bundle (`plans/follow-up-filing-shape-prd.md`
§4.1 and §3 decisions 1 and 3–5). The key is a row of
`shared/src/shared/task_metadata.py::SLICES`, so every process that parses
metadata validates it.

`followup_holder` and `followup_hold` are the follow-up holder's marker and a
held task's record (§3.4). Both are registered submodels
(`shared/src/shared/followup_hold_records.py::FollowupHolder` and
`::FollowupHold`, cardinality dict), registered in
`shared/src/shared/task_metadata.py` itself, so every process that parses
task metadata knows them. Both are machine-written only and deliberately not
Tier-A blessed. Only `fused-memory/src/fused_memory/middleware/followup_hold.py`
writes them: the mint writes the marker, and the hold at filing and the
startup backfill write the record. A held task's `followup_hold.promoted`
(`by` one of `dependent`, `citation`, `combine`, `pack`, `rider`, `human`) is
the history of its release. The dependency edge on the holder, not this
record, decides whether the task is held now. `finding_set_hold` is a third
registered submodel (`shared/src/shared/followup_hold_records.py::FindingSetHold`,
cardinality dict), written by the filing instrument at filing and not by
`followup_hold.py`, which only reads it (§3.4).

`rider_ledger` is a held task's rider history: the hosts it was offered to
and the declines it drew (`plans/followup-riders-prd.md` §4.4). It is a typed
slice (`shared/src/shared/rider_ledger.py::RiderLedger`, cardinality dict)
and a row of `shared/src/shared/task_metadata.py::SLICES`, so every process
that parses metadata validates it. It is machine-written only, and
deliberately not Tier-A blessed. Its one writer is
`fused-memory/src/fused_memory/middleware/rider_carry.py`. The host's own `done`
or `cancelled` write and the carry sweep reach it inside fused-memory. The verbs
`apply_rider_verdicts`, `stamp_rider_deliverability` and `release_rider` reach
it from outside: the orchestrator harness calls all three, an operator may call
`release_rider` (`OPERATIONS.md` §"Follow-up riders"), and every recon stage is
denied them. Its fields:

- `offers`, `last_host` and `last_offered_at` count each offer, in every
  `riders.mode` (`observe`, `shadow` and `offer`). In `observe` and `shadow`
  nothing else about the task changes.
- `declines` and `last_decline_reason` count each offer that ended declined in
  `offer` mode, whether the architect or the harness declined it. The reasons
  are `shared/src/shared/rider_ledger.py::RiderDecline`.
- `carried_at` and `merged_keys` are stamped in `offer` mode when a host
  accepts the rider: when the carry began, and the item keys it added to the
  host's `followup_items`. `merged_keys` is absent when it added none.
- `waited_on_host` is `true` when the rider already depended on the host before
  the carry, and absent otherwise. Ending the carry then leaves that edge.
- `deliverable_at` is when the harness last found every step of the rider done.
  A rider without it is released when its host lands, not closed.
- `deferred_promotion` (`{by, ref, at, guard}`) is the first promotion the rider
  guard held back during the carry (§3.4).
- `releases` and `last_release_reason` count the carries that ended without the
  rider landing. The reasons are
  `shared/src/shared/rider_ledger.py::RiderReleaseReason`.

`carried_at`, `merged_keys`, `waited_on_host`, `deliverable_at` and
`deferred_promotion` describe the current carry, and are cleared when it ends.
The others are the task's history and stay.

Two readers rely on it. The selector
(`orchestrator/src/orchestrator/riders.py::select_rider_offers`) ranks fewer
`declines` first. PRD 2's pack exclusion reads it through
`fused-memory/src/fused_memory/middleware/pack_sweep.py::_rider_ledger`:
`declines` as an int, 0 when absent, and the last decline's reason.

`rider_of` marks a held task that a host carries: the host's plan does its
work. The same writer sets it, in the one write that also adds the host to the
rider's `dependencies`, so the two always agree; a rider that already depended
on the host gains no second edge. A carried rider keeps its holder edge, so it
is still held. The host gains the rider's items in `followup_items` and a
`Riders:` block in its `details`, between `<!-- riders:begin -->` and
`<!-- riders:end -->`. The block is rewritten whole on each carry and each
release, so do not edit inside it. No carry writes either task's
`metadata.files`.

A carry ends in one of two ways. Both clear `rider_of` and drop the host edge
the carry added.

- **Closed.** The host lands `done` by a commit on main and the rider is
  stamped deliverable. In the host's own write the rider goes `done` with
  `{kind: merged, commit}` naming the host's commit, whatever kind the host's
  provenance has.
- **Released.** The rider is still held and may be offered again, and the host
  loses its items and its line in the block. The host's plan could not deliver
  it (`steps_undone`, `step_removed`, `file_dropped`, `records_lost`), the host
  finished without delivering it (`not_deliverable`, `host_not_merged`,
  `host_cancelled`, `close_failed`), the carry sweep found it older than
  `followup_packing.py::RIDER_RESERVE_DAYS` on a host that is not at work
  (`host_stalled`), or an operator asked (`human`).

A host that finished without settling its riders is settled by the next carry
sweep, as its own write would have done.

`submit_task` and `update_task` refuse a caller-supplied `rider_of` or
`rider_ledger` with `error_type` `RiderWriteAuthorityError`, whose `paths`
names the keys. An unchanged echo of a stored value passes, so a
`metadata_mode='replace'` payload must carry both keys through verbatim.

`claimant_exception` is the machine ledger entry
`{claimant_run_id, target_status, agent_id, tag, stamped_at}`. The
fused-memory interceptor writes it, atomically with the status, on a `done`
or `cancelled` write that explicitly supplies a non-NULL claimant: the one
case where a terminal row may legitimately keep a claimant. The metadata
merge is shallow, so it is latest-wins. The alarm tier is a terminal row
with a claimant and no matching `claimant_exception`
(`docs/prds/claimant-invariant-detection.md` D-5, E-2).

The finding-provenance family — the id trio (`source_finding_id`,
`stage1_finding_id`, `origin_finding_id`) plus `related_memory_ids` — is the
one Tier-A family that does **not** meet the "already relied on by real
writers" criterion stated above: it has no code reader and no code writer,
and is a pure LLM prose convention. It was blessed by `esc-3796-1`
(2026-08-17) on corpus-dominance grounds instead, because leaving the
dominant spellings unblessed is what manufactures the census noise the scan
exists to surface. The per-key census behind that ruling is a point-in-time
measurement rather than an invariant, so it lives in commit history (see the
table's preamble) and is cited by id everywhere else. See Tier-B below for
which spelling to use in new writes.

Where the id trio names **which finding** a task was spawned from,
`related_memory_ids` is the **memory-ids half** of that same family, naming
the memory ids the finding cites. It carries the same qualification as the
trio (no code reader, no code writer, blessed on corpus-dominance grounds by
`esc-3796-1`, not on the "already relied on by real writers" criterion), and
was canonicalized from the strongest already-existing plural spelling rather
than minted fresh. The family is no longer writer-less in practice: the
recon **Stage 1/2 prompts now name both canonical keys literally**
(`fused-memory/src/fused_memory/reconciliation/prompts/`), so the prompt is
the writer. Grepping for a *code* writer and finding none is therefore not
evidence that these entries are dead.

`modules` is **retired 2026-08 — historical carrier, no live writer; rejected
on new submissions.** It stays blessed so the immutable terminal and deferred
carriers do not emit `unknown_key`: the same corpus-dominance reasoning that
blessed the writer-less finding-provenance family (`origin_finding_id` et al.,
`esc-3796-1`, described just above), applied in reverse — un-blessing a
dominant key manufactures the census noise the scan exists to surface.

- A **new** `submit_task` carrying top-level `metadata.modules`, on either
  creation path, is rejected with `error_type: "RetiredMetadataKey"`
  (`retired_key: "modules"`, `replacement_key: "files"`). Declare scope in
  `metadata.files` with FILE paths, or `[]` to defer to the architect.
- `update_task` and `commit_planning` stay tolerant, so existing carriers can
  be re-written whole.
- Lock derivation and the §3.2.1 attestation do not read `modules`.
  Declare scope in `metadata.files` only (S10/OQ-9,
  `plans/review-all-s10-task-write-contract-metadata-modes-success-signal-and-registry-prd.md`).
- Quoting the key in prose, or nesting it under an `x_` key, never trips the
  guard, which is why there is no bypass flag.
- Retained readers: the `orchestrator/src/orchestrator/cli.py` task listing
  (historical display), and `scripts/mint_hard_v2_fixtures.py` (historical
  eval corpus, where `files` on a done task is the merge diff, i.e. the
  answer).

See `plans/metadata-modules-retirement-prd.md`; run evidence is in
`plans/metadata-modules-migration-run.md`.

`execution_class` is blessed on the standard "already relied on by real
writers" criterion — unlike the finding-provenance trio, which is the
documented exception. It is machine-read at the fused-memory submit boundary
by `execution_class_guard`, `operational_routing_guard` (which coerces
`operational` / `decision` to `task_kind='deterministic'` +
`always_escalates`, a real dispatch consequence), `routing_intent_guard`,
`operational_suggestion_guard`, `operational_ask_registry`, the
`task_interceptor` gate-marker set, and the task curator's decision-cache key.

It is deliberately **not** a typed field, even though `EXECUTION_CLASSES` in
`recon_self_model` looks like a closed vocabulary — a reader who assumes
otherwise will re-litigate this. Two reasons: its validity rule is
conditional on recon-stage **caller identity**, which no pydantic field
validator can express, so validation
correctly lives in the boundary guard; and the vocabulary is not closed in the
data, so a `Literal` would raise on every metadata write to the landed tasks
carrying an out-of-vocabulary value. Note also that `EXECUTION_CLASSES` is not
the write-time contract: `operational_routing_guard` and
`operational_ask_registry` each hardcode their own `{operational, decision}`
set rather than deriving it.

`merge_lane` selects the merge-queue **priority lane** a task's merge
request is drained from: `'normal'` (the default) or `'high'`. Every `'high'`
request is picked ahead of every `'normal'` one; ordering within a lane is
unaffected (oldest first). It is the only way a task can ask to be merged
ahead of the queue.

A third lane, `'docs'`, sits between them in the pick order, and only the queue
assigns it: at intake, a docs-only request submitted to the normal lane is
placed there (task 10996, `docs/narrow-merge-gate.md` §"The docs merge lane").
So `metadata.merge_lane: docs` is refused: it is logged as a WARNING and read
as `'normal'`, where intake classifies the request. The `merge_request` tool's
`lane='docs'` argument is refused with code `queue_assigned_lane`.

`merge_request` honours it: with no explicit `lane` argument the submitted
request inherits `metadata.merge_lane`, under the precedence **`lane`
argument > `metadata.merge_lane` > `'normal'`**. An unrecognised value in a
task's *metadata* is silently normalised to `'normal'` by
`orchestrator/src/orchestrator/merge_lane/intake.py::normalize_lane`, so a typo
*here* is a silent downgrade — which is exactly why the companion `lane`
parameter rejects an unknown value loudly instead (see its docstring in
`escalation/src/escalation/server.py::merge_request` for that contract). The
asymmetry is deliberate; the reason for it is stated once, in
`escalation/src/escalation/merge_lane_resolution.py`.

The lane is decided once, at enqueue. Editing `metadata.merge_lane` on a task
whose request is already queued moves nothing (task 5246). An operator moves a
request that is still waiting for the merger with the `merge_relane` MCP tool
(`escalation/src/escalation/server.py::merge_relane`). It also reaches a
coalesced member by task id and moves the member's whole train. The tool
changes the live lane at once and writes the new lane as `metadata.merge_lane`
on every task the entry carries. That write is the durable lane: a train's live
lane is lost when the train dissolves (for example at a restart drain), but its
members re-enqueue at the written lane. The tool reports each write, so a
failed one shows up and can be repeated by hand.

`'high'` remains reserved for the **rare, gated hotfix / main-health class**
(task 1689) — its three machine writers are all of that shape, and its fourth
writer, the operator's `merge_relane`, is meant for the same class. Routine work
declaring itself urgent starves the normal lane, which is the failure the
reservation exists to prevent. The key is blessed rather than typed as
`Literal['normal', 'high']`, on the `execution_class` precedent in "Promoting a
convention" below: a `Literal` would refuse every metadata write to a carrier
holding any other value, and the caller-intent typo it would catch is refused
where it is made, by `merge_request`'s `lane` argument. Its carrier census is
in commit history (see the table's preamble).

`pending_since` and `pending_since_backfilled` are the table's only
**machine-authored** entries: blessed so the schema recognises them on
**read**, but **silently stripped from any caller-supplied metadata on
write**. Do not set either one when filing or updating a task — a value you
supply is dropped, not honoured, and the strip is logged under
`task_metadata.machine_authored_key_stripped`.

`pending_since` is the durable wall-clock anchor for how long a task has been
waiting to be dispatched. It is written only by the fused-memory status
chokepoints (`sqlite_task_backend.py::stamp_pending_since`, reached from
`add_task`, `set_task_status` and `set_status_and_stamp_audit`) on a
`* -> pending` landing, and read by the orchestrator scheduler's age term
through `orchestrator/src/orchestrator/pending_age.py::read_pending_age`.
`pending_since_backfilled` is written only by the one-shot task-store
back-fills (schema v4 -> v5 and v6 -> v7), marking the rows they anchored from
`updated_at` so that population stays countable.

The strip is a write-**authority** rule, not a schema rule: the anchor is the
scheduler's input, so a caller able to write it could price its own dispatch
and jump the queue permanently. It is enforced at every caller -> store
boundary from one implementation,
`sqlite_task_backend.py::strip_machine_authored_metadata`. The rule runs both
ways: a caller can neither write nor remove a machine-authored key. So the two
whole-blob writers, `update_task(metadata_mode='replace')` and
`rewrite_audit_trail`, carry the stored `pending_since` and
`pending_since_backfilled` across, both through
`sqlite_task_backend.py::carry_machine_authored_metadata`. Pending rows a
replace left anchorless before task 13268 are re-anchored from `updated_at`
once, by the v6 -> v7 back-fill at each store's next connection-open, and
carry `pending_since_backfilled`.

#### The human-curator-gate contract

`human_curator_gate` + `human_curator_adjudicated_at` mark, and then
discharge, a deterministic pure gate that only a human's **content
judgement** can close.

**`metadata.human_curator_gate`** (truthy) on a `task_kind='deterministic'`
pure gate (`before_done` absent, `always_escalates=true`) declares that the
gate asks for per-entry human review — not merely a decision. Resolving the
born-at-L2 `milestone_gate` escalation is **not by itself sufficient** to
close such a task: closing an escalation record and performing the review
are different propositions.

The marker belongs on a **pure** gate only. A `before_done` action is a
machine step that closes the task, which contradicts "only a human's content
judgement closes this" — a task carrying both takes the act-then-ask path
with the marker unread, and `DeterministicRunner` logs a warning naming the
authoring defect on every dispatch. Do not combine them.

The combination is **rejected at `submit_task`/`update_task`** by
`shared.task_metadata`'s cross-field validator whenever `task_metadata.enforce`
is true (its production setting), so the contradiction cannot land in the first
place. In warn-mode it degrades to a single `task_metadata.schema_warning`
census line (whole-blob field `<metadata>`, code `invalid_metadata`) and the
write proceeds. Note the write boundary treats that whole-blob field as
*always* fatal regardless of which keys the delta names — so an `update_task`
supplying only `human_curator_gate` is rejected even when `before_done` is an
untouched legacy field. The `DeterministicRunner` warning above is deliberately
**retained** as a defence-in-depth backstop for records that did not pass
through that boundary: `task_metadata.enforce` is a red-tier restart-only flag,
records predate the validator, and not every writer goes through
`SqliteTaskBackend`.

**Repairing a row that already carries both.** That same always-fatal rule cuts
the other way once a contradictory row exists — written in warn-mode, or by a
writer that bypassed `SqliteTaskBackend`. Every later `metadata_mode='merge'`
`update_task` on it is rejected, including writes with nothing to do with the
contradiction (`retry_ledger` updates, `files` edits), because the merged whole
is what gets validated. To unstick such a row, clear the contradiction *in the
same write*: merge an explicitly falsy `human_curator_gate` (a cleared marker no
longer contradicts `before_done`), or pass `metadata_mode='replace'` with a blob
that omits one of the two keys. No task on the live store is in this state today
— the four rows carrying the marker all have `before_done` absent — so this is a
forward hazard of a warn→enforce flip, not a live cleanup.

**`metadata.human_curator_adjudicated_at`** (ISO-8601 string) is the required
content-adjudication signal, stamped via `update_task` (with
`metadata_mode='merge'`) by whoever actually performed the review.

`DeterministicRunner`'s pure-gate resume enforces this as the second rung of
a two-rung proof ladder — rung one being the archive-inclusive escalation
record it already required. When the marker is set and the stamp is absent
or is not a non-empty string, the runner files a born-at-L2
`curator_adjudication_missing` escalation naming the remediation and leaves
the task **blocked** rather than driving it to `done`. Both checks fail
closed: a truthy-but-not-`true` marker still trips the guard, and a
`bool`/`int`/blank stamp is not accepted as proof. A curator gate that does
close carries a `done_provenance.note` naming the adjudication stamp
(truncated if oversized — the note is memory-ingested downstream) and a
`done_provenance.escalation_id` naming the `milestone_gate` record that
proved rung one — **not** the `curator_adjudication_missing` re-ask, which
proves nothing about the gate. So a genuine closure is distinguishable from
a phantom one in the audit trail.

The originating incident is task 3181, whose gate escalation `esc-3181-1`
was resolved by the automated `escalation-watcher` — with the resolution's
own text stating the curator content work was deliberately not executed —
after which the resume path nonetheless closed the task.

### Tier-B: canonical keys, not aliases

These aliases are deliberately *not* on the Tier-A allowlist, so each still
emits `code=unknown_key` as a greppable drift signal until the caller is
fixed to use the canonical spelling — with documented exceptions noted under
the table: `origin_finding_id`, and the `x_`-prefixed aliases of
`superseded_by`.

Every key in the **Canonical** column is itself Tier-A blessed and therefore
**silent**, so the `code=unknown_key` drift signal is **alias-only** and
migrating to the canonical spelling actually clears the warning. That is the
property the preamble above rests on, and it is machine-checked by
`tests/scripts/test_task_authoring_tier_b_canonical_keys.py` (task 4303) — a
new row whose canonical is unblessed fails the suite rather than silently
re-creating that task's defect, where authors were told to migrate to
`related_tasks` and still minted a census line.

<!-- tier-b-canonical-keys:begin -->

| Canonical | Aliases to avoid |
|---|---|
| `prd_path` + `prd_task_label` | `prd`, `prd_ref`, `prd_leaf` |
| `invariants` | `inv` |
| `related_tasks` | `related_task`, `related_df_tasks`, `related_task_examples` |
| `source_finding_id` | `origin_finding_id`, `origin_finding`, `origin_stage1_finding_id`, `source_finding`, `finding_id` |
| `superseded_by` | `x_superseded_by`, `x_subsumed_by`, `subsumed_by`, `x_coalesced_into`, `x_replacement` |
| `cancel_reason` | `x_cancel_reason`, `cancellation_reason`, `cancelled_reason`, `x_cancelled_reason`, `cancellation_rationale`, `superseded_reason` |

<!-- tier-b-canonical-keys:end -->

**The finding-provenance row splits into two classes** (ruling:
`esc-3796-1`, 2026-08-17). `origin_finding_id` is the **retired** alias and
is the exception to the paragraph above: it stays Tier-A blessed and
therefore stays **silent**, because the landed tasks carrying it are mostly
terminal and so mechanically un-rewritable, and task 3796 **rejected data
migration** — so no landed task is being rewritten, and un-blessing it would
manufacture exactly the census noise this ruling removes. It is
documented-as-retired, not un-blessed; do not expect drift lines for it, and
use `source_finding_id` in new writes. The remaining near-miss family —
`origin_finding`, `origin_stage1_finding_id`, `source_finding`, `finding_id`
— is unblessed and does still emit `unknown_key` exactly as the paragraph
describes. That is not just documented: it is pinned by
`test_finding_provenance_near_miss_aliases_still_warn`
(`shared/tests/test_task_metadata.py`), so blessing one of these spellings
fails the suite instead of silently voiding this table's drift signal.

**`related_memory_ids` is the canonical plural memory-ids spelling.** Any
per-topic variant of it — `origin_memory_ids` and the other ad-hoc plural
spellings in the corpus — is drift, and a genuinely one-off annotation
belongs under the Tier-C `x_` namespace below rather than as a bespoke
top-level key. (No alias row is listed for it above: this task measured
`origin_memory_ids` and `memory_ids` only, and the table's preamble asserts
that every alias it lists still emits `unknown_key` — a claim that cannot be
made for spellings not measured.)

**`stage1_finding_id` is not an alias.** It is a distinct canonical Tier-A
key in its own right, naming the Stage-1 finding specifically, and is
deliberately **not** something to migrate to `source_finding_id` — only the
`origin_`-prefixed near-miss `origin_stage1_finding_id` is drift.

**The `superseded_by` and `cancel_reason` rows' `x_`-prefixed spellings emit
no drift line** (`esc-8142-1`). They sit in the Tier-C `x_` namespace below, which the parser
never warns on, so the row lists them only as spellings to avoid in new
writes. Only `subsumed_by` warns, pinned by
`test_superseded_by_tier_b_alias_still_warns`
(`shared/tests/test_task_metadata.py`). `x_coalesced_into` keeps its legacy
readers, and the deferral `carried_by` record stays a hold with a carrier,
not a supersession; neither is folded into `superseded_by`. The task key
deliberately does not reuse the Mem0 memory key `x_superseded_by`: one name
for a different store and shape would mislead. Contract:
`plans/cancel-with-children-prd.md` §4.8.

### Tier-C: ad-hoc keys

One-off, timestamped, or id-suffixed annotation keys (e.g.
`reconciliation_with_5123`) must never be filed as a bespoke top-level
metadata key — that just adds another `code=unknown_key` census line. Use
the `x_`-prefixed forward-compat namespace instead (e.g.
`x_reconciliation_note`) — silently allowed, no warning — or fold the
value into a single `annotations` field. An `x_` key is findable like any
other top-level key through `find_tasks_by_metadata` (§9).

`x_inv12_finding` and `x_inv12_owns` are the Tier-C keys of the INV-12
sweep (exceptions are owned or ratified; PRD
`plans/inv12-exceptions-owned-or-ratified-prd.md`, D11).
`x_inv12_finding` is the sweep's idempotence key, one per
`(scope, dead owner)` where scope is a governed `list_id` or `inline`; what
counts as already raised is `scripts/exception_owner_sweep.py::decide`.
`x_inv12_owns` is a note the sweep merges into a live owner task, saying
which exception entries cite it. A sweep-filed task asks the implementer to
re-dispose each entry whose owner is dead: fix the underlying type or code so
the suppression can go, or cite a live follow-up ticket on the marker. The
accepted marker and declaration spellings are
`shared.governed_exceptions.INLINE_MARKER_FORMS` and `DECLARATION_FORMS`;
read them there rather than from a copy here.

### Gate-enforced x_ keys: x_enumeration_scope and the liveness stamp

Three `x_` keys are not free-form annotations. A write-time gate on
`recon-stage-*` `submit_task` and `update_task` calls owns them (task
3056). They stay in the `x_` namespace, so they need no blessed-key
registration and mint no `unknown_key` census line.

- **`x_enumeration_scope`** is a structured object stating which stores
  and categories an enumeration of Mem0 ids was drawn from, and whether
  that sweep was exhaustive. Filing a gate that enumerates Mem0 ids
  without one is rejected (`EnumerationScopeMissing`), and a value of any
  other shape is rejected on every write (`EnumerationScopeMalformed`).
- **`x_liveness_reverified_at` and `x_liveness_exceptions`** are written
  only by the gate. Never author them. Each exception record's `outcome`
  is an `enumeration_guard.py::EnumeratedIdOutcome` value.

When you write an enumeration:
- List full 36-char UUIDs, never fragments. A fragment is rejected on
  filing (`EnumeratedIdTruncated`).
- Update it with an overwriting merge: `metadata_mode='merge'` (the
  default) or `'replace'`, never an additive one
  (`EnumerationUpdateNotOverwriting`). Both modes replace what you send
  wholesale. `'merge'` replaces each top-level key you supply, so read the
  task with `get_task` and send the COMPLETE list, never only the ids being
  added. `'replace'` replaces the whole blob, so send every stored key,
  `x_liveness_exceptions` included as read: the gate carries forward the
  records for ids that write did not re-check.
- Send a `memory_hints` attach as a separate update.

The rules themselves live in the module docstring of
`fused-memory/src/fused_memory/reconciliation/enumeration_guard.py`: what
counts as an enumeration and as a gate, how filing and updating differ,
and the residuals the gate leaves open. The guidance Stage 2 is shown is
rendered by `enumeration_guard.py::render_enumeration_guard_section`, and
`enumeration_guard.py::enumeration_scope_example` returns a well-formed
scope.

### `allow_mcp_markup`: a write-time flag, not a metadata key

`metadata={'allow_mcp_markup': True}` is the sanctioned move for a write
that **deliberately quotes the MCP envelope literals** — documenting the
leak, pasting a specimen, quoting a rejection's `matched_pattern`. It is
honoured at all four guarded write boundaries: `submit_task`,
`update_task`, `add_memory`, `add_episode`.

**Why it belongs in this section.** The convention that grew up instead —
paraphrase the literals, then park the evidence under a bespoke
timestamped metadata key such as `markup_tripwire_rejections_<date>` —
manufactures *both* failure classes at once: a `code=unknown_key` census
line (Tier-C, above) for every such key, and a bounced write for every
author who quotes the literals without the flag. It was self-perpetuating
because it was documented inside task 3083's own `details`, so each reader
learned the workaround rather than the flag. Task 3697 retires it.

**Scope of the gate.** The guard reads only the caller's *text* arguments,
never the metadata blob: `title` / `description` / `details` / `prompt` on
`submit_task` and `update_task`, and `content` on `add_memory` and
`add_episode`. Metadata is handed to the guard for exactly one purpose —
reading this flag. So it is a description that trips the tripwire, not a
metadata *value* that happens to contain the literals. `update_task`'s own
docstring states the same contract
(`fused-memory/src/fused_memory/server/tools.py`).

**Fail-closed: only a literal boolean `True`.** `'yes'`, `1` and `'true'`
do not enable it — `markup_override_requested` tests
`parsed.get(...) is True` (`markup_tripwire.py`). That strictness is the
containment argument, not pedantry: the failure being contained is an
accidental harness serialization leak, and an accidental leak never sets
an explicit flag. A deliberate author can.

**Write-time-only — it never persists.** `strip_markup_override`
(`markup_tripwire.py`) removes the key at every one of the four
boundaries before the metadata reaches storage, so the flag never lands in
stored metadata and never mints an `unknown_key` census line of its own.
It is non-mutating (the caller's own dict is left intact) and honours both
accepted metadata shapes — dict in / dict out, JSON string in / JSON
string out. Pinned by
`fused-memory/tests/server/test_markup_tripwire_gate.py::test_override_flag_is_stripped_before_persistence`
and `::test_override_flag_is_not_persisted_into_task_metadata`.

**This is routine, not exotic.** The 2026-08-05 decompose session that
filed the toolcall-markup-containment batch had its *first* `submit_task`
rejected by this tripwire for quoting the literals, and needed the flag on
seven of the nine tasks it filed. The guard was working as designed; the
missing piece was the convention around it.

**What it is not: an escape hatch for an accidental leak.** If you did not
mean to quote the markup, strip the fragment and resubmit — do not reword
the payload to sneak it past the guard, and report a recurrence per the
hint the rejection itself carries. Using the flag to push an accidental
leak through the boundary defeats the containment it exists to provide.

The authoritative enumeration of the literals lives in exactly one place,
`fused-memory/src/fused_memory/server/markup_tripwire.py`, and is
deliberately **not** repeated here: restating them in this file would
oblige every future task write quoting this section to set the override,
which is precisely the loop this section exists to break. For the full
picture see `docs/mcp-toolcall-xml-leak.md` §4, "The boundary rejection".

### `allow_uuid_prefix`: a write-time flag, not a metadata key

`metadata={'allow_uuid_prefix': True}` (a literal `True` only) is the
sanctioned move for a write that **deliberately quotes a bare truncated
uuid**, such as a correction record citing a bad citation verbatim: the
uuid-prefix boundary guard then forwards the call without resolving or
expanding the prefix. It is honoured only on tools that declare
`metadata`, and it is stripped before persistence exactly as
`allow_mcp_markup` is, so it never lands in stored metadata. It is
**never** the remedy for an `ambiguous_uuid_prefix` rejection: that
rejection means the prefix names more than one record, so put the full
uuid you meant into the rejection's `original_call` and resubmit that. The
guard's policy is stated once, in `plans/uuid-prefix-resolution-prd.md`
§4 C3 (**Override.**), and the strip lives in
`shared/src/shared/uuid_prefix.py::strip_uuid_prefix_override`; neither is
restated here.

### Promoting a convention

A key only stops warning once it's added to the `_BLESSED_METADATA_KEYS`
frozenset in `shared/src/shared/task_metadata.py` (the Tier-A load-bearing
allowlist — an allowlist rather than typed optional fields, so
`model_dump()` doesn't grow `None`-valued noise on every task). Bless a key
only for a genuinely load-bearing, stable convention; Tier-B/C drift
should be fixed by renaming to the canonical key or moving under `x_`, not
by blessing it. Promoting a key is three things in one commit: its entry in
the frozenset, its row in the Tier-A table, and the census that justified it
in the commit message, not in a code comment or this document.
`shared/tests/test_shared_governed_lists.py::BLESSED_TASK_METADATA_KEYS`
fails until the new key is disposed, and its message names the remedy.

**Blessing is not second-best to typing.** `execution_class` (task 3780) is
the worked example, because a closed-looking vocabulary makes typing look
obviously right and the next reader will otherwise re-litigate it. Three
facts decided it. (1) Its validity rule is conditional on recon-stage
**caller identity**, which a pydantic field validator cannot see — the note
on `operational_mode` in `shared/src/shared/task_metadata.py` records this
explicitly, contrasting `operational_mode` as the caller-*independent* rule
a typed `Literal` can carry. (2) The vocabulary is not closed in the data:
landed `done` tasks carry an out-of-vocabulary value, and a `Literal` would
raise on every metadata write to them under `direction='write',
enforce=True` — permanently, since the `done_provenance` write-authority
floor (below) makes them unrepairable. `shared/tests/test_task_metadata.py`
pins that value as *accepted* so the constraint is not silently
re-tightened. (3) `EXECUTION_CLASSES` is not the write-time contract
anyway: `operational_routing_guard` and `operational_ask_registry` each
hardcode their own `{operational, decision}` set rather than deriving from
it. Generalising: prefer blessing when validation is context-dependent, when
the live corpus already contains values a type would reject, or when the
apparent enum is not the thing writers are actually held to.

### Known gaps (re-measured 2026-11-15 — one tracked by a follow-up ticket)

All counts are a snapshot of a **growing** corpus, not an invariant: 9950
tasks carried dict metadata at the latest corpus-wide measurement
(2026-11-15, submodel registrations imported), up from 4748 on 2026-08-31
and 3553 when this section was first written. Across that corpus 1614 tasks
emit at least one `unknown_key` line, 3416 lines over 1055 distinct
spellings; most are untracked Tier-C keys, not gaps this section owns.

The largest remaining machine-written `unknown_key` source is the flake
ledger's `flake_debt_*` keys
(`orchestrator/src/orchestrator/flake_ledger.py::_deflake_metadata`, 128
carriers each for `test`, `open_count` and `opened_at`), filed as follow-up
ticket `tkt_0RX0D4E9Y4DDHGVS4J3MSYFDQP`.

**The merge-lane stamps `merge_first_enqueued_at` and
`merge_phase_liveness` are CLOSED** — task 5281 blessed both into Tier-A.
Recorded in the same shape as the rows below so a reader arriving from an
older revision does not re-open them: the fork was **decided, not
deferred**. Typing was rejected because `merge_phase_liveness` has no
reader left, and `x_`-renaming because one key has a live writer and the
other a live reader. The writers and readers are the keys' Tier-A rows; the
census is in commit history (see the Tier-A table's preamble) and is not
restated here.

**The two rows this table last carried are CLOSED**, recorded in the same
shape as the `execution_class` row below so a reader arriving from an older
revision does not re-open them:

- **Ad-hoc reify/escalation keys unmigrated corpus-wide** (task 4302) — swept
  on 2026-10-02. All 30 carriers (`origin_escalation` 20,
  `related_reify_tasks` 7, `origin_reify_task` 3, `related_reify_memories` 0)
  were renamed into `x_`, one `--apply` per task, and a re-run census finds
  zero tasks carrying any of the four bare spellings. The one code reader,
  `scripts/sitting/ownership.py::FOLLOWUP_KEYS`, was changed first (task
  6196) to read `x_origin_escalation` as well as the legacy spelling.
- **Task 3083's `unknown_key` lines** — task 3777 opened the write path
  described below and gate 6118 applied the migration; 3083's live blob now
  parses with zero `unknown_key` lines (measured 2026-10-02).

**`execution_class` was the third row here and is now CLOSED** — task 3780
blessed it into Tier-A rather than typing or retiring it. Recorded so a
reader arriving from an older revision does not re-open it: the fork was
decided, not deferred. Retiring was ruled out because `operational_mode` is
documented as *orthogonal*, not a substitute, so there was nothing to
migrate to; typing was ruled out for the reasons under "Promoting a
convention" above. The reader list is the `execution_class` paragraph under
Tier-A; the census is in commit history (see the Tier-A table's preamble).
**Semantics** (what the key actually does at submit): §4's
"`execution_class` routes to a HUMAN" subsection — blessing changed the
key's census standing, not its dispatch consequence.

**`related_tasks` was never a row here, and is now CLOSED** — task 4303
blessed it into Tier-A. Recorded in the same shape as the
`execution_class` row above so a reader arriving from an older revision
does not re-open the fork: it was **decided, not deferred**. It was the
largest single `unknown_key` contributor in the corpus and, unusually, the
*canonical* Tier-B spelling §8 tells authors to migrate toward — so
following the documentation still minted a census line. Blessing rather
than retiring, in one line: it is the documented migration target for three
live aliases, it is corpus-dominant on the `esc-3796-1` precedent, and
retirement was structurally blocked when it was decided, because ~70% of its
carriers held `done_provenance` and were unwritable under the floor described
below (task 3777 has since opened a passthrough route) —
sweeping only the writable remainder is the same "fifth of the benefit"
vocabulary fork ruled out for task 4302 just below. Blessing rather than
typing: the corpus values are a mix of lists and bare strings, so a typed
`list[str]` would refuse every metadata write to the string carriers, most of
them terminal. Its Tier-A row records the (negative) reader verdict; the
census and the value-shape split are in commit history (see the Tier-A
table's preamble) and are deliberately not restated here. **Operator
consequence:**
`fused-memory/scripts/migrate_task_metadata_to_x_namespace.py` now refuses
`related_tasks` as a Tier-A blessed key (`--force` overrides).

**`delivered_checks` is NOT a census leak.** Since task 9240, it and every
other typed slice are rows of `shared/src/shared/task_metadata.py::SLICES`,
one static table built from downward imports. Any process that imports
`shared.task_metadata` therefore validates all of them, and a census script
needs no extra import to avoid counting a slice as `unknown_key`. History:
before task 9240, `delivered_checks` was registered as a side effect of
importing `shared.capability_manifest`, so a standalone census that never
imported that module counted it as unknown (313 tasks on 2026-08-31) and
census-runners had to import the registrations first. The corpus totals
quoted above were measured with them imported.

**The `x_` sweep** was first scoped to task 3083 alone, not the corpus,
because a ~30-task metadata rewrite has a very different blast radius from
one reserved task. `x_`-prefixed precedents for these same spellings
already existed, so the target spelling was not in doubt and the corpus
sweep was a mechanical per-task re-run of
`fused-memory/scripts/migrate_task_metadata_to_x_namespace.py`. That
script's "no reader anywhere" grep argument covers only its six built-in
default keys, so when you re-run it with your own `--keys` it validates
them first and refuses an already-`x_`-prefixed key, a typed
`TaskMetadata` field or a Tier-A blessed key — its read-back proves the
rename *landed*, never that the rename was *safe*. Each run also writes
its own timestamped pre-write snapshot and never overwrites an existing
one — a path you named is refused, one the script chose steps aside — so
the re-run prescribed here cannot cost you the original row.

What gated the corpus sweep was **writability**, not effort. Of the 29
targets measured on 2026-08-16, 23 carried `done_provenance` and were
unwritable under the floor described below. Sweeping only the writable six
would have forked the vocabulary across the corpus for a fifth of the
benefit, which is the outcome the canonical-spelling convention exists to
prevent. So task 4302 (split out of task 3780, which reached this
measurement while closing the `execution_class` row; originally filed as
`tkt_0RSM2ECXBS1RPHMGYQVZ0V3QZZ`, which the curator dropped into 4302 as a
duplicate) waited on task 3777 and then ran once over all of them.

**The write-path floor** bounds any metadata repair on a `done`/merged
task: `update_task` may never add, change or remove
`metadata.done_provenance`, and `'merge'` mode cannot retire a key at all,
since `_merge_metadata` is a shallow `{**old, **new}` with no deletion
sentinel. Until task 3777 that made a whole-blob `'replace'` impossible on
most of the corpus. It is now admitted when the payload carries the stored
`done_provenance` through verbatim (the contract is
`fused-memory/src/fused_memory/backends/sqlite_task_backend.py::_assert_passthrough_only_keys`),
which is exactly what the migration script sends. Any other shape that
touches the key is still refused.

### Defect keys: `defects` and `defect_test_retirements`

Both are registered submodels with list cardinality. Their record shapes,
enums, ref grammar and transition table live in one place,
`shared/src/shared/defects.py`. This subsection names who writes each key
and deliberately restates none of that beyond the one creation call below.
The registration validates each entry alone, so it passes a list that names
one ref twice; every writer of either key must also pass the whole list
through `shared/src/shared/defects.py::require_unique_refs`.

- **`defects`**: a list of `DefectDeclaration` records, one per declared
  defect, each keyed by its ref.
  - *Who writes it:* at creation, `submit_task` accepts only fresh `open`
    entries and refuses anything else synchronously with
    `error == 'defect_creation_refused'`, whose `detail` names the allowed
    values. For a follow-up bundle, the submit boundary mints the
    `agent_followup` entry's ref
    (`shared/src/shared/followup_items.py::with_derived_bundle_keys`) as
    `followup:<spawned_from>:<suggestion_hash>` and overwrites any caller
    value, so a bundle declares at most one such entry. A `spawned_from`
    the ref grammar does not accept as a task id (`0202`, `abc`) mints
    nothing, and the creation floor refuses the unreffed entry. After creation
    `declare_defect` (`Declare`, `DeclareClosure`, `Sighting`) and
    `record_defect_outcome` (`Proof`, `Rule`) are its only tool writers.
    A curator combine is its one other writer: it carries a candidate's
    entries onto a pending target as `Declare`/`Sighting` events through
    the backend core
    (`fused-memory/src/fused_memory/middleware/combine_defects.py`), and a
    target that cannot take them makes the curator create the candidate
    as its own task, carrying them. A defect leaves `open` only through a
    recorded I2 transition (`shared/src/shared/defects.py::apply_event`).
  - *PRD:* `plans/defect-tests-prd.md` decisions 7, 13 and 15; Contract I1
    and I2.
- **`defect_test_retirements`**: a list of `Retirement` records, carried on
  the task whose diff removes a proven defect's test, not on the defect's
  own task.
  - *Who writes it:* at creation, `submit_task` accepts only unruled
    entries. After creation it is declared through `declare_defect` (a
    `DeclareRetirement` event) and ruled through `record_defect_outcome` (a
    `Rule` event).
  - *PRD:* `plans/defect-tests-prd.md` decisions 13 and 14.

**The write path** for both keys is
`fused-memory/src/fused_memory/backends/defect_records.py`, which holds the
creation floor, the per-ref event fold and the typed refusals; read the
rules there rather than here. `record_defect_outcome` is meant for the
orchestrator workflow, `scripts/prove_defect.py` and the client defect filer
(`client-feed/src/client_feed/filer.py`, calling it from
`client-feed/src/client_feed/filer_tools.py`) alone. No role in
`orchestrator.agents.roles.ROLES` grants it through `allowed_tools`, and every
one denies it through `disallowed_tools`
(`orchestrator/src/orchestrator/agents/roles.py::_NO_DEFECT_OUTCOME_WRITE`),
both pinned by `orchestrator/tests/test_role_defect_outcome_authority.py`. That
deny removes the tool on the claude backend only: the codex backend drops MCP
deny specs. A `duplicate_of` or `superseded_by` ref must already
be declared on some task, which `lookup_defect_ref` answers. `update_task`
never writes either key: it refuses one with
`error == 'defect_records_via_update_task'`, except under
`metadata_mode='replace'` when the payload carries the stored value through
verbatim, the same rule as `done_provenance` above.

**Census corollary:** like `delivered_checks` above, both keys are rows of
`shared/src/shared/task_metadata.py::SLICES`, so a census script that imports
`shared.task_metadata` never counts either as `unknown_key`.

**Filing a defect at creation.** The filer, whether a person or an
instrument, writes one `open` entry into `metadata.defects` of the
`submit_task` call. Every recipe below fills the same record, differing only
in `origin` and `ref`:

```python
submit_task(project_root=project_root, title=..., description=..., details=...,
            metadata={"defects": [{
                "ref": "<per origin, below>",
                "origin": "<per origin, below>",
                "summary": "<one line: what is wrong>",
                "declared_at": "2026-11-29T12:00:00Z",   # timezone-aware
                "declared_by": "<who filed it>",
                "status": "open",                        # the only value creation accepts
            }]})
```

Mint the `ref` with the origin's function in `shared/src/shared/defects.py`
rather than composing the string; `parse_ref` there is the grammar.

- **`human`** (`origin = "human"`): `ref = mint_human_ref(filed_at, summary)`,
  passing the same `summary` the entry carries. It names no task id, so it
  can be minted before the task exists.
- **`red_main`** (`origin = "red_main"`): `ref = mint_redmain_ref(signature)`,
  where `signature` is the fix-main task's `metadata.main_health_signature`,
  which the merge lane stamps
  (`orchestrator/src/orchestrator/main_health_fix_owner.py`). Read it with
  `get_task` from the task that owns the break; never recompute it.
- **`client`** (`origin = "client"`), interim until the client-feed revision
  lands (`plans/defect-tests-prd.md`): `ref = mint_portal_ref(project, block, n)`.
- **`review_instrument`**: filed by `/review`, `/hotspot-survey` and
  `/review-all` for correctness findings, `ref = mint_finding_ref(key)` for
  the finding's `fk-…` key
  (`docs/quality-findings-contract.md` §8).

After creation a declared defect changes only through `declare_defect` and
`record_defect_outcome`. `lookup_defect_ref` says whether a ref is already
declared on some task.

---

## 9. Practical recipes

**Wire cross-project deps via `planning_mode`, not `submit_task` +
`add_dependency` back to back.** A plain `submit_task` followed
immediately by `add_dependency` races the scheduler — the task can be
picked up for dispatch in the window between the two calls, before the
dependency is attached. Use `submit_task(planning_mode=True)` →
`add_dependency` → `commit_planning` instead: the task sits in `deferred`
(unreachable by the scheduler) until every dependency is wired, and only
then is it committed to `pending` in one atomic flip.

**Verify a batch is filed with `get_task`, not `search_tasks` /
grep-equivalents.** `search_tasks` queries the curator's semantic-search
corpus, which is only populated by tasks the curator has actually indexed
— `deferred` and still-uncommitted `planning_mode` tasks are excluded, so
a batch you just planned will not show up in `search_tasks` results even
though it exists. Confirm a specific id landed with `get_task(id=...)`
directly.

**Look a task up by a metadata key with `find_tasks_by_metadata`, not a
forensic sqlite read.** `find_tasks_by_metadata(project_root=...,
key="x_finding_key", value="fk-…")` returns every task whose top-level
`metadata[key]` matches, in every status including `deferred` and
`cancelled` (unlike `search_tasks`, above). Omit `value` to match every task
that carries the key at all. A str or int matches a scalar by equality and a
list by membership, type-strictly, so `40` does not match `"40"`. Results
are paged: follow `pagination.has_more` with `offset += returned`.
`include_value=True` adds `matched_value`, the whole stored value, under a
48,000 B page budget
(`fused-memory/src/fused_memory/server/tools.py::RESULT_BYTE_BUDGET`);
a single row over that budget comes back alone with `truncated_value: true`
and its value elided, so read that task with `get_task`.
`include_rows=True` adds each row's whole `metadata` object and its
`dependencies` (integer ids, ascending, `[]` when none), under the same
48,000 B page budget; a single row over that budget comes back alone with
`truncated_row: true` and its `metadata` elided, so read that task with
`get_task`. `description` is not returned. The response always echoes
`include_rows`, so a stdlib client can tell a server that honoured the
argument from one that dropped it. `tasks_with_key`
counts the tasks in the searched statuses that carry the key, so without a
`statuses` filter `tasks_with_key == 0` means no task carries it at all (a
misspelt key, or no producer has written it yet). An unknown status is
rejected rather than searched. An error payload means the lookup failed,
never "no match". Semantics: `plans/task-metadata-lookup-prd.md`.

**Change a filed task's kind in place with `update_task`, not
remove+refile.** If a task's `task_kind`, `before_done`, or other metadata
needs correcting after filing, update it in place via `update_task` rather
than removing and resubmitting — resubmission loses the task's id (and
anything depending on that id), history, and any escalations already
attached to it. To retire a task instead of correcting it, cancel it
(`status="cancelled"`) rather than removing it, so the record and its id
remain resolvable by anything that referenced it. A task with live children
is retired with `/cancel-with-children <id>`, which decides and passes a
disposition for every child (contract `plans/cancel-with-children-prd.md`).

**Retiring a task: every cancel says why.** Pass
`cancel_reason={'kind': ...}` on the cancel (`set_task_status`, or
`commit_planning(target_status='cancelled')`, where it applies to every id).
The kinds:

- `superseded_by`: replaced by other work. Name the replacements in the same
  call's `superseded_by` list; the reason itself carries no `target`.
- `folded_into` and `duplicate_of`: name the absorbing or original task as
  `target` (a live task, not one of the ids being cancelled).
- `wont_fix`, `false_positive`, `moot`: no `target`.
- `refiled`: moved into another project by fused-memory's `refile_task`
  (run through `/refile`, never by hand). No `target`: the destination's
  `"<pid>:<id>"` is in the source's `metadata.refiled_as`.
- Every kind takes an optional `note` (at most 500 characters).
- `legacy` is written only through the `stamp_legacy_cancel_reason` seam
  that `scripts/migrate_cancel_reasons.py` drives, on an already-cancelled
  row with no record, pointing at the old reason keys it carries
  (`legacy_keys`); a caller sending it is refused. A free-text `cancel_reason` on such a row moves to
  `x_cancel_reason` (or the next free `x_cancel_reason_<n>`), which
  `legacy_keys` then names (§8).

A malformed reason is refused `cancel_reason_invalid`, with `reason_code`,
`field` and `value`; a missing one, while required, is refused
`cancel_reason_required`. Both carry `accepted_kinds` and write nothing.
`update_task` or `submit_task` touching the stored value is refused
`cancel_reason_write_authority`. A
landed reason is stamped as `metadata.cancel_reason` (with `stamped_at` and
`stamped_by`) and echoed as `cancel_reason`: no echo means none was written.
Reopening a cancelled task clears a stamped record; a pre-gate free-text
reason stays until the next cancel moves it aside (§8). Children the cancel-with-children gate
folds or moots get a reason derived from their disposition. A missing reason
is refused `cancel_reason_required` while fused-memory's `cancel_reason.enforce`
leaf is on, and the tracked config ships it on since task 14073. It stays a
hot-reloadable kill switch until task 13129 removes it: turned off, a cancel
with no reason lands with no record. A supplied reason is checked and stamped
either way.

**Adding an escalation category.** Every filed category must be a member of
`escalation/src/escalation/categories.py::EscalationCategory`; its module
docstring states when a category is registered. `EscalationQueue.submit`,
`submit_resolved` and the category-filtered readers raise
`UnregisteredEscalationCategory` for anything else, and `escalate_blocker`,
`escalate_info` and `promote_to_l2` return `{'error': ...}`. So a task that
introduces a category adds the member IN THE SAME CHANGE, prefers passing the
member over a bare string, and lists `escalation/src/escalation/categories.py`
in its `files`, because that list is the lock.
`escalation/tests/test_category_census.py` fails verify on an unregistered
filer reached through literals, constants, imports or forwarding wrappers. It
cannot see fully dynamic values (subscripts, call results from other modules);
only the submit-time check catches those.

### Deferring a task

`deferred` parks a task where the scheduler will not dispatch it. Every
`deferred` row carries `metadata.deferral`: what ends the hold, who ends it,
and what bounds it (`shared/src/shared/task_deferral.py`; contract
`plans/deferral-flip-condition-prd.md`). This is the one prose home of that
vocabulary; other docs point here.

**Is it a deferral at all?** Three holds are not:
- only another task finishing first: keep it `pending` and `add_dependency`;
- only a time: keep it `pending` with `metadata.milestone {mode: 'dated', at: …}` (§6);
- a human judgment needed at dispatch: an escalate-on-dispatch pure gate
  (`metadata.execution_class='operational'`, §4 and §5).

**Kinds.** Enter with `set_task_status(id=…, status='deferred', deferral={…})`
from `pending`, `in-progress` or `blocked`. Every kind also takes an optional
free-text `reason` (≤ 2,000 chars) that nothing parses.

| Kind | `deferral` | Ends when |
|---|---|---|
| `carried_by` | `{'kind': 'carried_by', 'carrier_task_id': 4711}` | a human closes or re-pends the row once the carrier is terminal |
| `until_condition` | `{'kind': 'until_condition', 'condition': 'reify 812 lands', 'expires_at': '2026-11-01T00:00:00Z'}` | a human judges the condition (≤ 500 chars); an optional future `expires_at` bounds it (the sweep below) |
| `held_by_session` | `{'kind': 'held_by_session', 'holder_pid': <your $CLAUDE_PID>, 'grace_secs': 7200}` | the holding session lands or releases it (the lease rule below) |
| `until_escalation` | `{'kind': 'until_escalation', 'escalation_id': 'esc-4681-3'}` | the human or L2 watcher who rules that escalation releases it while carrying out the ruling; listed closable once the escalation leaves `pending`, orphaned if it is missing, never released automatically |

The server checks that a `carried_by` carrier exists and is not the task
itself, that `holder_pid` is a live `claude` process on its own host, and
that an `until_escalation` escalation exists in this project's queue and is
`pending` (`escalation_not_found` / `escalation_not_pending`); it may belong
to another task, since one question can hold several.
`planning` is stamped only by the server, on every `planning_mode` birth;
`legacy_unknown` is written only by the migration, as a guarded re-stamp of
an unrecorded row. Either from a caller is refused `server_only_kind`.

**Echo check.** Every successful `set_task_status` or `commit_planning`
write echoes the stored record as `deferral` (entry, re-stamp) or the
removed one as `deferral_cleared` (any exit). Confirm it, or confirm
`get_task` shows `metadata.deferral`. No echo means the fused-memory server
predates the gate and dropped the argument: treat the hold as unrecorded and
re-stamp it once fused-memory restarts. A `planning_mode` birth echoes no
record; read its `planning` record with `get_task`.

**Refusals** carry what is needed to self-correct: `deferral_required`
(no record), `deferral_invalid` (`reason_code`, `field`, `value`),
`deferral_changed` (a guarded write lost a race) and
`deferral_write_authority` (`update_task`/`submit_task` touched the record).

**Re-stamp.** `set_task_status(status='deferred', deferral={…})` on a row
already `deferred` replaces its record without a status change: `deferred_at`
is kept, `stamped_at` and `stamped_by` are new, and only a
`deferral_restamped` event is emitted. This is how a hold changes kind, moves
to a new session, or gives a planning birth a real reason. A `deferred` write
without `deferral` on a deferred row stays a no-op.

**Guarded writes** (single id only). `expected_stamped_at=<the stamped_at
you read>` makes any status write a compare-and-set: it is refused
`deferral_changed` if the record moved or the row left `deferred`. Add
`restamp_only=True` to a re-stamp to refuse it unless the row is still
deferred with the record you read; there, an omitted `expected_stamped_at`
means "expects no record".

**Release.** `set_task_status(status='pending')` releases any hold.
`commit_planning(target_status='pending'|'cancelled')` releases only
`planning` holds and unrecorded rows; any other hold in the batch is refused
`not_planning_hold` and stays parked. `commit_planning(target_status='deferred',
deferral={…})` re-stamps a batch held out of the commit.

**Hand-carry.** A session carrying a task's merge itself holds the task
`held_by_session` with `holder_pid=$CLAUDE_PID`. When the merge moves to a
separate carrier task, re-stamp the task `carried_by(<carrier>)`.

**The lease rule.** A live holder is never released or notified, however
long it waits. Once the holder dies, the deferral sweep files one
informational notice, and after `grace_secs` (600 to 86,400, default 7,200)
of observed death it releases the row to `pending`. It releases an
`until_condition` row the same way once its `expires_at` passes. A
`/resume`d session is a new process: re-stamp the hold with its new pid
within the grace window.

**Where the sweep runs.** The deferral sweep runs inside each project's
running orchestrator, once that orchestrator has restarted onto it. A
project with no running orchestrator gets no sweep: its holds are surfaced
by the deferral census, never released. A session that ends without landing
its hold releases it first.

### Amending a planned task's text

When a task is planned, the orchestrator stamps a fingerprint of its
description and details into `metadata.plan_text_fp`, with the plan's time
in `metadata.plan_authored_at`. An `update_task` that supplies `title`,
`description`, `details` or `prompt` is compared against that stamp. So is
a reconciliation write whose audit-trail rotation (§10) rewrote the
description. If the fingerprint of the post-write description and details
no longer matches, the result carries `amendment_advisory`:

| Field | Meaning |
|---|---|
| `task_id` | the amended task |
| `plan_authored_at` | when the current plan was written |
| `fields_changed` | the text fields this write supplied, plus `description` when the rotation rewrote it |
| `will_replan` | False for a `done` or `cancelled` task, whose amendment reaches no work |
| `plan_text_fp_before` | the stamped plan fingerprint |
| `task_text_fp_after` | the fingerprint of the text now stored |

A task with no stamp, a metadata-only write that rotates nothing, and a
whitespace-only reflow get no advisory. The running agent of an
`in-progress` task still does not see the amendment. But when that run
reaches merge, the orchestrator re-reads the task text, declines to merge
and requeues the task
(`orchestrator/src/orchestrator/workflow.py::TaskWorkflow._requeue_if_task_text_moved`).
Its next dispatch then takes the revalidation path (task 4031) and re-plans
against the new text (task 7119; kill switch `plan_text_merge_gate_enabled`).
A crash-recovered plan whose stamp no longer matches is revalidated the same
way instead of being resumed as-is.

`will_replan` True is a prediction, not an observation. It assumes the
orchestrator's defaults `plan_text_fp_gate_enabled: true` and
`plan_text_merge_gate_enabled: true`, which fused-memory cannot read, and a
later dispatch. An `in-progress` task that reaches done without a merge
submission never gets one: an agent-reported done, or a done found on main.

Every such amendment also journals a `task_text_amended` reconciliation
event carrying the advisory plus `writer_source` (`update_task` or
`curator_combine`) and `agent_id`. That includes a curator combine
rewriting a planned task's text, which no caller is told about. Contract:
`plans/task-amendment-delivery-prd.md` §9 C7.

### Correcting a refuted premise

An architect that refutes a premise of the task text while still planning
the real remedy records it with the `record_premise_correction` plan tool.
After planning, the orchestrator prepends a correction block to the task's
description, and replaces the title when the architect gave a corrected one.
The write is a compare-and-swap `update_task` against the text the architect
read, and it records what it applied in `metadata.premise_correction`
(`{corrections: [...], title_before}`). The plan's text fingerprint is
re-stamped from the corrected text when the pass confirmed the plan, or when
the plan was already current against the text the correction was composed on;
then the correction does not itself force a re-plan. A pass that did not
confirm otherwise keeps the plan's old stamp, and its base commit, so the next
dispatch still revalidates drift no architect confirmed against. On a task
already planned once, whose `metadata.plan_text_fp` is stamped, the write draws
one `amendment_advisory` and one `task_text_amended` event as above; its
`will_replan` prediction is false only when that re-stamp happened, and true
otherwise. If the text changed concurrently, the write is skipped and the next
architect pass retries it. The swap guards only the description and details, so
the stored title is re-read just before the write: a retitle that landed since
dispatch stands, and the correction block is still written. The composition and idempotency rules are in
`orchestrator/src/orchestrator/premise_correction.py`, the stamp rule in
`orchestrator/src/orchestrator/workflow.py::TaskWorkflow._stamp_architect_plan`
(task 4560).

### Declared files follow moved code

When a landing on main moves top-level definitions out of a `.py` file, or
deletes or renames it, every open task declaring that file has its
`metadata.files` re-mapped with no human step, on the next tick of the
ten-minute timer (`OPERATIONS.md` §12, "Declared-files remap"). The task's own
title, description and details decide it: its `path::symbol` citations of the
old file, plus bare names that only that file defines among the task's
declared `.py` files (a plain lowercase word such as `run` never counts, so
cite `path::symbol` when it matters). If every cited symbol moved, the old
file is replaced by their new homes; if some stayed, the new homes are added
after it; if none moved, or none is cited, the files are left unchanged. A
deleted or renamed file is always replaced, by the cited symbols' new homes,
or by every file its code went to when none is cited. Only the `files` key is
written (`update_task` with `metadata_mode='merge'`), so the task's text and
fingerprint are untouched and no `amendment_advisory` fires. A running or
lock-holding task is skipped, and every re-map and skip is recorded in
`data/orchestrator/declared_files_remap.jsonl` in the main checkout. A task
skipped as running or lock-holding is not retried automatically: to re-map it
later, re-run the `landing` of its `skipped` record as the range
`<landing>~1..<landing>`. For a commit range by hand, such as landings from
before the timer was armed, run this from the main checkout, adding
`--dry-run` to preview:

```bash
uv run --no-sync --project shared python scripts/remap_declared_files_after_move.py --range BASE..HEAD
```

### Where a run event or merge outcome is declared

An orchestrator event type is declared in `shared/src/shared/run_events.py`, and
a merge outcome in `shared/src/shared/merge_outcomes.py` (task 9766). A task
that adds a member declares that file, not
`orchestrator/src/orchestrator/event_store.py` or
`orchestrator/src/orchestrator/merge_lane/types.py`.

### Superseding another task's plan

A frozen `plan.json` is not inert:
`orchestrator/src/orchestrator/workflow.py::TaskWorkflow._plan` picks its
branch from the plan file. A plan with steps, a `_session_id` and a
resolvable revalidation base (`TaskWorkflow._revalidation_base`) is
revalidated. A description or details amendment declines the Lever-B skip
(previous subsection), but the revalidating architect is still handed the
old plan to confirm, update or recreate. A metadata-only correction changes
no fingerprint. So with `revalidation_skip_enabled`, no overlap with main's
changes and `TaskWorkflow._can_skip_revalidation` passing, the orchestrator
stamps `_revalidated_at` and proceeds without invoking the architect at all.
Moving `plan.json` out of the way is the reliable way to force fresh
planning.

No task lane can remove or rewrite another task's plan. The OS sandbox
grants only `orchestrator/src/orchestrator/agents/write_set.py::WriteSet.writable_paths`,
whose only `.task-meta` entries are the dispatch's own lane and task dirs.
A resolution's `granted_files` folds into plan files and locks, never into
the sandbox. A plan step that writes another task's `.task-meta/` is
therefore unimplementable (task 4822's step 5d; task 4825).

plan-tools flags such a step when it is authored. The `add_plan_step`,
`add_prerequisite`, `replace_plan_step` and `confirm_plan` responses carry
`foreign_task_meta` (`{paths: {<step id>: [<path>]}, note}`) for any
absolute, `~/` or worktree-relative `../` path inside another lane's or
task's `.task-meta` dir
(`WriteSet.is_foreign_task_meta`). The flag is advisory: prose cannot tell a
read from a write, and reads are fine.

The route: to make another task plan fresh, resolve an escalation whose
`task_id` is THAT task's with `resolve_issue(action='restart', recut=True)`
(task 5516; `escalation/src/escalation/server.py::resolve_issue`). Its next
dispatch parks the branch, quarantines the worktree and moves `.task-meta`
aside, deleting nothing, then cuts fresh from main and plans fresh.
`resolve_issue` acts on the task its escalation names, so restart+recut on
the requesting task's own escalation recuts the requesting task, not the
target. A task that needs this files `escalate_blocker` for itself instead
of scheduling the write as a step, with a `suggested_action` naming the
target task id. The handler then resolves a pending escalation for the
target, filing one with `escalate_blocker(task_id=<target id>)` first if
there is none.

## 10. Rotating a long-running audit-trail task

A task that stays open across many reconciliation cycles accretes. Each
cycle appends a narrative block to `description` and mints a fresh dated
top-level key in `metadata`, and nothing ever removes either. The task
becomes its own audit trail — which is the point — but an audit trail
that cannot be read is not an audit trail.

**The failure is measured, not hypothetical.** Three independent tasks
have grown past the MCP tool-result ceiling:

| Task | Size at failure | Symptom |
|------|-----------------|---------|
| `autopilot_video` 452 | 56,565 B whole-task payload | `get_task`/`update_task` responses errored client-side; writes frozen 2026-08-06 → 2026-08-24 (18 days) |
| `solar_challenge_platform` 165 | 54,314 chars description | `get_task` hard-failed outright on max tool-result size |
| `dark_factory` 3524 | 59,116 chars description | same hard failure; the task parking the whole consolidation backlog became unreadable |

Task 452's remediation (`autopilot_video` 648) left it at ~22,800 B,
which transports cleanly. That is the only post-remediation size anyone
has actually measured working.

### The threshold

**Rotate when the whole-task payload — `title` + `description` +
`details` + `metadata` — exceeds 20,000 bytes. Rotate down to ≤10,000
bytes.**

20,000 B is 37% of the lowest observed failure (54,314) and sits just
under the one size measured to work (~22,800), so the rule keeps a task
below the size known to be fine rather than merely below the size known
to break. The headroom is deliberate: the largest single-cycle append
measured on these tasks is 2,753 B, so 34,000 B of slack is about eleven
worst-case cycles — enough that a task cannot cross the ceiling between
one rotation check and the next.

**Rotate pre-emptively, regardless of size, once the accrual PATTERN
appears** — one new dated top-level metadata key per cycle, or one new
appended description block per cycle. The pattern is the defect; the
byte count only says how long you have left.

### The shape

Nothing is deleted. The TASK is bounded; the CONTENT is retained.

1. **Write the archive first.** Put the full text being rotated out into
   a mem0 `observations_and_summaries` entry — verbatim, not summarized —
   and re-read it (`get_memory_by_id`) to confirm it landed byte-identical
   before removing anything from the task. `add_memory` returning an id
   does not mean it landed.
2. **`description` becomes a rolling summary plus counts and candidate
   lists**: what the task is, its scope as an enumerated item list with
   each item's current state, and the open questions. Not the narrative of
   how it got there.
3. **Per-cycle `metadata` keys become ONE bounded array, newest-first**,
   with an explicit cap. A value repeated identically across entries
   (a boilerplate result string, a list of index names) is factored out to
   a single sibling key rather than restated per entry.
4. **Record the loss legibly.** A rollup key naming the archive memory id,
   the before/after byte counts, how many entries were kept and how many
   shed, and which ones. A reader must be able to tell what left and where
   it went.
5. **Link the archive from `memory_hints.queries`**, so the detail is
   reachable from the task.
6. **Leave a standing instruction on the task**: future cycles append to
   the bounded array and drop the oldest past the cap; they do not mint a
   new top-level key.

What you shed must be the oldest and most redundant material — entries
that record only that nothing changed. Content-bearing entries
(a correction that reverses an earlier claim, a disposition the eventual
execution still needs) stay on the task, restructured as data if they
were prose.

### Mechanics

- **Every `update_task` write states its axes.** `metadata_mode` is
  required whenever `metadata` is sent and refused when it is not:
  `'merge'` (a shallow merge: each top-level key you send replaces the
  stored one), `'additive'` (a union that only grows the blob: it unions
  lists and dicts, keeps the stored value on any scalar collision, and
  never removes a key) or `'replace'` (the complete new blob). `text_mode`
  is `'replace'` (the default) or `'append'`: `'append'` concatenates
  `details` or `prompt` onto the stored column, and is refused when neither
  is sent. There is no `append` argument; one is refused as
  `append_retired`. The refusal carries a `repaired_call` when resending is
  safe; when it does not, follow its `hint`. The contract's one home is
  `shared/src/shared/task_metadata_wire.py` (`MetadataMode`, `TextMode`,
  `write_modes`).
- `metadata_mode='replace'` is the only way to REMOVE a metadata key;
  `merge` and `additive` can add, overwrite or grow but never delete.
  Send the complete new blob — a `replace` drops every key you omit,
  including the gate markers (`task_kind`, `operational_mode`,
  `always_escalates`, `execution_class`). It keeps the stored
  `pending_since` and `pending_since_backfilled` whatever the blob carries,
  since no caller may write or remove them (§8).
- Five keys are the exception: a `replace` must carry `done_provenance`,
  `defects` and `defect_test_retirements` (§8), `deferral` (§9
  "Deferring a task") and `cancel_reason` (§9 "Retiring a task") exactly
  as stored, present if stored and absent if not; a stored blob that is
  corrupt or not a JSON object counts as storing none of them. Otherwise
  the call is refused and nothing is written. Send those keys back exactly
  as you read them (`sqlite_task_backend.py::_assert_passthrough_only_keys`,
  `sqlite_task_backend.py::_assert_status_owned_keys_unchanged`).
- `title`, `description` and `priority` are replace-only. Combining any of
  them with `text_mode='append'` is refused (`text_append_to_replace_only`)
  and nothing is written. So append to `details` in one call, and rotate
  `description` and `metadata` in a separate call with `text_mode` omitted
  and `metadata_mode='replace'`.
- A call that supplies none of `prompt`, `metadata`, `title`, `description`,
  `details`, `priority` or `dependencies` is refused with
  `NoFieldsToUpdateError` (task 4867), and nothing is written.
- No column has a length cap of its own. The only size guidance is the
  whole-task threshold above, and no write is refused for exceeding it.
- Re-read the task from the store afterwards and confirm the status, the
  gate markers and the untouched columns survived.

**Rotation is not adjudication.** Rotating a parked gate touches its
`description` and `metadata` only. Its status, its ruling in `details`,
and its substantive question are out of scope.

### Enforcement

`fused-memory/src/fused_memory/recon_state/audit_trail_rotation.py` is
the harness side of this rule. It runs after every reconciliation-stage
`update_task` lands, touches only `description` and `metadata`, and
reports its outcome in the response's `audit_trail_rotation` field:

- **On the pattern, at any size:** a family of dated `<stem>_YYYY_MM_DD`
  metadata keys is folded verbatim into one newest-first `<stem>_history`
  array. An array the harness owns (listed in the rollup's
  `history_keys`, or made only of its own entries) is trimmed to
  `HISTORY_KEEP` entries once it passes `HISTORY_MAX`. So is
  `memory_hints.queries`: the queries the context assembler executes are
  never shed, and of near-duplicate queries only the newest stays.
- **On the size:** above `ROTATE_THRESHOLD_BYTES` it sheds toward
  `ROTATE_TARGET_BYTES`. Description rotation keeps the first block and
  the newest blocks, archives the middle verbatim, and leaves a pointer
  block listing the first line of each block it moved.
- Whatever leaves is archived and read back byte-identical first, and the
  `audit_trail_rotation` rollup records where it went. An archive that
  no committed rewrite points at is deleted again. A task whose bulk is
  `details`, or an array the harness did not create, is reported
  `unrotatable` rather than trimmed.

It leaves two things to the Stage 2 prompt, because code cannot judge
them: writing the description as a rolling summary, and the
description-append pattern trigger.

Worked precedents: `autopilot_video` 648 (mem0
`971d0b38-426d-41f8-be8f-9515ec01cae5`) for the bounded-array trim;
`solar_challenge_platform` 166/167 for the retain-and-tag shape;
`autopilot_video` 654 and 655 (2026-09-22) for both applied together.

---

## 11. In-place memory amendments are not task-agent work

**A plan step — or a task description — that amends an EXISTING memory in
place must be routed to a curator sitting or a reconciliation stage, never
assigned to an orchestrator-dispatched task agent.** In-place amendment
means `update_memory`'s `content_amend` arm, which rewrites a record's text
and re-embeds it under the same point id. Architect, implementer, debugger,
`simple_task` and steward are all dispatched roles; none of them may be told
to make that call.

**This is certain, not merely discouraged.** The arm is gated on an
`agent_id`-prefix allowlist that ships as `['recon-stage-', 'curator-']`,
and every dispatched `agent_id` is `claude-task-<id>-<role>`
(`orchestrator/src/orchestrator/agents/briefing.py::BriefingAssembler._agent_identity`),
which matches neither prefix. The refusal — `Mem0UpdateNotAuthorized` — is
deterministic, not a race or a flake. The tool is not even reachable: no
dispatched role is granted `update_memory` at all
(`orchestrator/src/orchestrator/agents/roles.py::_MEMORY_TOOLS`). A plan
step naming that call is unexecutable twice over.

**Write this instead.** Either write a NEW memory recording the correction
— `add_memory` *is* granted to dispatched roles, and a superseding record is
the sanctioned way for a task agent to correct the store — or file a
follow-up task for a curator sitting to perform the amendment. Adopting a
`curator-` `agent_id` to get past the refusal is explicitly forbidden: that
is self-authorization for a silent-rewrite primitive.

**Filing the curator-sitting follow-up.** File it as human-only curation
(§4, "Human-only work is a `decision`, never a normal task"): metadata
`execution_class='decision'` plus `human_curator_gate=true`
(`shared/src/shared/curation_gate_filing.py::CURATION_GATE_METADATA`),
`files` empty, and no `followup_items`, since a follow-up item must name a file
(`shared/src/shared/followup_items.py::FollowupItem`). `submit_task` converts
it into a deterministic pure gate, so no architect ever runs it (§4, and §8
"The human-curator-gate contract"). A low one is not held behind the
follow-up holder either (§3.4), which holds only normal tasks. An agent
follow-up is born depending on its unfinished `spawned_from` task (§3.5), so
the gate fires only after that task closes. A filing that carries no
`spawned_from` gets no such edge: name the task the amendment waits on in
`dependencies` then, and whenever it waits on a different task. Its
description says it is curator-sitting work, says it edits no repository
file, and names every memory to amend. Those are the three things the curator-sitting exception in
`skills/escalation-watcher/SKILL.md` checks before the L2 watcher curates it
under self-execute line 14. The prompt half of this rule, which every role
carrying the `## Memory` block reads, is
`orchestrator/src/orchestrator/agents/roles.py::MEMORY_AMEND_ROUTING_RULE`
(the incident: reify task 11258, filed as a normal task).

**Widening the allowlist is not the remedy.** The narrow bar on
`mem0_update.content_amend_allowed_agent_prefixes` is ratified as
working-as-designed; the suggestion to widen it was retracted in esc-3891-6.

**The cost is measured, not theoretical.** Task 3891's plan step-6
instructed an implementer to call the arm, pre-specifying a fallback only
for a metadata rejection. It produced five escalations (esc-3891-4, -5, -6,
-7, -8) and left residual task 4478 — a curator sitting — outstanding, all
for a single memory edit.

For the mechanics, read these rather than re-deriving them:

- **`skills/curate-fused-memories/SKILL.md`** — the sanctioned curator
  route, and the passage separating legitimate adoption of `curator-` from
  adopting it because you hit `Mem0UpdateNotAuthorized`.
- **`plans/mem0-in-place-update-decision.md`** §4 — the ratified
  authorization model, and why the two arms carry different bars.
- **`OPERATIONS.md`** — the two `mem0_update.*` allowlist keys and the
  `mem0_update.enabled` kill switch.

---

## Cross-references

- **`README.md`** — repo orientation and top-level entry points.
- **`OPERATIONS.md`** — day-to-day operator workflows: running the
  orchestrator, resolving escalations, config reload, fleet redeploy.
- **`ARCHITECTURE.md`** — the full task status state machine, the
  scheduler's per-tick phase pipeline, agent roles, the merge lane, and
  model routing's layered precedence.
- **`skills/prd/SKILL.md`** — the PRD authoring and decomposition pipeline;
  the primary producer of `planning_mode` batch submissions (§1, §9) and
  of `metadata.delivered_checks`-bearing capability tasks (§3.3).
- **`docs/legibility/design-invariants.md`** — the design invariants gating
  `/prd` decompose and `/review` phase 2.
- **`skills/curate-fused-memories/SKILL.md`** — the sanctioned curator
  sitting: the only dispatched-agent-adjacent route that may amend a memory
  in place (§11).
- **`plans/mem0-in-place-update-decision.md`** — the ratified `update_memory`
  design: tool shape, and the two-arm authorization model behind §11.
