# PRD — Verify-result cache: per-unit green replay, audited by the offline lane

**Status:** author-complete — 2026-09-19 (Leo + claude-interactive). Scope: DF
implementation plus the project-agnostic tree tier for every hosted project; the
Reify per-step tier is a separate reify PRD triggered by milestone ι against the
seam contract fixed here. **Type:** extension of shipped verify /
merge-lane machinery. **Approach:** B+H — the merge gate is the single path through
which code reaches `main`, and this PRD lets that gate replay evidence instead of
regenerating it.
**Code anchors** verified against main `6cb5f4a2b6` (2026-09-19). Main moves fast —
cite-by-symbol; re-locate at implementation time. Measurements below are dated
provenance of the studies they cite, not live counts.

> **Amended 2026-10-12** by plans/offline-lane-red-path-prd.md: the lane now exposes the red-handler hook `on_pass_outcome` (§5.7); 'blocker after three confirmed-red advances' and 'lane engine untouched' no longer describe the lane.

> **Amended 2026-11-10** (A5, Leo): a remote runner replays through a view the dispatcher ships; 'a remote runner without a registry always misses' no longer describes the design. See § Amendment — 2026-11-10.

> **Amended 2026-12-06** (task 9027, Leo ruling 2026-12-06): module keys do not cover every path a member module's tests read, and the audit cannot charge per-test replays; see § Pre-conditions for activating.

> **Amended 2026-12-07** (task 13049): the audit now charges per-test replays, and § Per-test tier (DF)'s claim that keys "self-heal on every miss" is corrected there.

> **Amended 2026-12-08** (A7, Leo): the per-test level is being redesigned in two stages. Stage 1, `plans/verify-result-cache-prd-a7-per-test.md`, observes tests inside the audit pass and reports on them; observing changes nothing at a verify. It also changes two things about every test run: the working directory and the home directory. The enforcement mode of § "Per-test tier (DF)", boundary row 17 and open question 4 are superseded there; the recording lane command of A3 stays switched off. Everything else in this plan stands until stage 2, whose starting point is `plans/verify-result-cache-prd-a7-stage2-design-record.md`.

> **Amended 2026-12-14** (task 13936, Leo ruling 2026-12-13 on reify esc-7700-1): § Reify seam contract restates Reify's side against reify main as landed.

> **Amended 2026-12-14** (task 11446): the tree tier of a project whose test leg is not pytest needs a test-count attestation from that leg; see § Admission and § Reify seam contract.

## Goal

A verify replays a recorded green verdict for every **unit** whose inputs are
byte-identical to a run that already proved it green, and runs everything else.
Operator-observable when the batch lands:

- A merge gate on a tree whose nine modules all match earlier greens finishes in
  the time of the un-cacheable floor (git, plan, lint, one pyright per changed
  module, collection), and its `merge_verify` event lists every unit as
  `cache_hit` with the evidence it replayed.
- Merge-gate wall on DF falls by 5 to 6 h/day at the per-module tier and by a
  further 0.5 to 2 h/day at the per-test tier (against 13.0 h/day measured 08-11 to
  09-11); task-leg post-rebase re-verify demand (5.1 h/day, `rebase_verify_cost`)
  falls by 3 to 5 h/day at the per-test tier.
- Every landing records which cached entries it consumed; an offline-lane audit of
  each landed head runs the same command set uncached, and an audit red on a unit
  that was served from cache evicts the entries, files the fix-forward task through
  the lane's existing red path, and after two attributable leaks in seven days
  disables caching hot and raises an L2 blocker.
- Three days of log mode precede `on`: every would-hit is recorded and the unit is
  run anyway, so the first enable is made against a measured leak count.

## Amendments — 2026-09-29, from the landing-latency study

Leo ratified four amendments on 2026-09-29. They came out of the landing-latency study of
2026-09-25..28, which found the task-role verify admission flock to be the binding
constraint on landing. About a third of DF task-lane verify runs re-checked code that had
already reached the merge phase. They are carried into decisions 13–16 below and into the
affected leaves' `details`. Measurements are dated provenance, not live counts.

**A1 — The pre-merge re-verify emits a verify event (α).**
- `workflow.py::TaskWorkflow._run_merge_phase` Phase 1 re-runs `run_scoped_verification(role='task')`
  after `rebase_onto_main`.
- It emits nothing on a pass or a timeout; a fail emits only `waste_detected`.
- `workflow_verify` is emitted only on the VERIFY→REVIEW transition (`TaskWorkflow._enter_phase`).

So as written, the pre-merge re-verify cannot record a green (`Registry.record_green` needs an
evidence event), its replays are invisible, and ζ2's signal cannot be observed at the site ζ2's
item 3 wires. α emits a verify event for every pre-merge re-verify, pass or fail, with
`plan_hash`, `cache_mode`, `units`, `duration_ms`, the post-rebase `tip_sha` and `base_sha`, and a
site discriminator distinguishing it from the implement-phase verify.

α chooses the shape (a site field on `workflow_verify`, or a sibling event type) against every
existing `workflow_verify` reader and states each reader's change:
- `merge_disposition.py::_branch_pre_merge_verify_green`
- `merge_completion.py::merge_completion_eligible`
- `stranded_verified_green.py::last_verified_green_tip`
- `verify_checkpoint.py::green_checkpoint_at_tip`

A pass stamped at the post-rebase tip also lets the 2752 checkpoint hit on a re-dispatch when
main has not moved since. Coordinate the constructor with 5409.

**A2 — ζ2's signal and projection count the pre-merge re-verify.**
- `rebase_verify_cost` is emitted only in the verify phase (`TaskWorkflow._emit_rebase_verify_cost`;
  all 347 events 09-14..09-28 carry `phase='verify'`). So the 5.1 h/day in § Goal excludes the
  pre-merge re-verify.
- The pre-merge re-verify was 66 of 339 DF task-lane verify runs from 09-14 to 09-25, counted
  from the verify plan files under `data/verify-logs/` by the phase they ran in. That is a
  count, not a duration.
- ζ2's signal gains a pre-merge row: a pre-merge re-verify whose main delta touches no recorded
  input replays every test, and its A1 event lists them as `cache_hit`.
- The projection for that population is stated once A1's `duration_ms` has measured it, not
  before.

**A3 — The cache mode is per role; the task role may go `on` ahead of the merge role.**

`verify_cache.mode` becomes `{task: off|log|on, merge: off|log|on}`. A task-role replay cannot
land a red on main: DF's gate runs `merge_verify_breadth: "full"` — every registered module's
full suite on the merged tree — so a task-role false hit still meets a gate that runs
everything. The audit and its kill switch bound the MERGE role's risk.

Each role keeps its own three-day log window. The task role may flip `on` without waiting for ε
(5655), whose prerequisite chain is 4226 → 5036 → 5034 → 5024..5033. The merge role's `on` stays
behind ε as written. `disabled_until` still forces a miss in both roles (row 19).

Consequence for ζ1: its recordings come from "the offline lane's audit run (ε)". So for the
task-role per-test tier to go `on` before ε, recording runs as its own lane command. Recording
consumes green runs' coverage only, not the lane's confirmed-red set that 4226 repairs, so it
needs neither 4226 nor ε's attribution. The module tier needs no recordings and is unaffected.

**A4 — A recording is valid only for the test content it was recorded against.**

Recordings are made from landed heads. When a branch edits a test file or a conftest in its
chain, main's recording of that node id may list an incomplete input set for the branch's
version. A test that now reads `c.py` would replay green through a change to `c.py`.

Each recording therefore carries the object ids of the test file and the conftest chain it was
recorded against, and `keys.py::test_unit_key` returns `None` (no recording, so the test runs)
when either differs in the dispatched tree. Tests a branch edits always run, at both roles,
until the new version has been recorded after landing. Boundary row 20 pins this.

## Amendment — 2026-11-10: remote runners replay through the dispatcher's registry (A5)

Leo instructed this amendment on 2026-11-10. Code anchors in this section were verified against
main `38a200d213` (2026-11-10); they are cited by symbol, so re-locate them at implementation
time. Measurements are dated provenance, not live counts.

**Why.** As written, a remote runner never hits. The decision runs where the verify runs
(`verify_runner.py::run_merge_verify_on_worktree`, on the runner), and the runner has no registry
(`verify_cache/policy.py::consult` returns `Unavailable`). Under `verify_host_policy:
prefer_remote` the laptop ran 41 of the 81 DF merge verifies between 2026-11-09T14:13Z and
2026-11-10T21:00Z, so half the gate population sat outside the cache.

Measured on those 81 verifies (session scratch `cache_hits2.py`, 2026-11-10). Rule: each
`merge_verify` row's `merge_sha` is keyed per module as the module's tree OID, the tree OIDs of
its workspace dependency closure and the blob OIDs of this PRD's root inputs; `scripts` and
`tests/scripts` are keyed on the whole tree; greens only, recorded in event order from
2026-11-07; a hit is weighted by that module's median local pytest seconds (n=34 local verifies
in the same window). It simulates this PRD's module tier, not `verify_cache/keys.py`, and it
leaves out the lint and type legs.

| Who may replay what | Local verifies (n=40) | Laptop verifies (n=41) | All (n=81) |
|---|---|---|---|
| As written: only the dispatcher host replays | 36.2% | 0% | 17.9% |
| A5: each host replays its own greens | 36.2% | 40.9% | 38.6% |
| A5 with R-cache-2: greens also serve across hosts | 47.0% | 50.0% | 48.5% |

The figures are the replayable share of module pytest seconds: a projection, not a signal.
`shared` contributes about ten of the local points and is sound only after δ.

**A5 — One registry, on the dispatcher; the runner decides against a shipped view.**
- The registry stays where it is: one sqlite file on the dispatching host (decision 12, INV-9).
  A runner keeps no copy between dispatches.
- Before a remote dispatch (`verify_runner.py::RemoteRunner.run_merge_verify`,
  `verify_runner.py::RemoteRunner.run_task_verify`) the dispatcher reads, for the plan's unit
  ids, the most recent recorded greens, from any host (A6), at most
  `verify_cache.remote_candidates_per_unit` per unit. It ships them with the dispatch, together
  with the effective mode for the role and the kill-switch state. A shipped candidate is
  `(unit_id, key, entry_id, evidence_event_id)`, not the entry's input list.
- On the runner the same decision code runs. `verify_cache/policy.py::consult` is handed the
  shipped view where a local verify hands it the registry, and `verify_cache/policy.py::decide`
  is unchanged. The runner computes its own unit keys from its own worktree and toolchain
  (INV-3), so the dispatcher never predicts a key whose inputs it cannot see.
- The runner returns every unit with its key and outcome on the wire result it already returns
  (`verify_evidence.py::VerifyUnit`, through `verify_runner.py::result_to_dict`). It evaluates
  `verify_cache/policy.py::admissible` where the leg ran and returns that verdict with the unit.
- On the dispatcher, before the verdict reaches its caller, every `cache_hit` unit must match a
  live entry `(unit_id, key)`, recorded on any host (A6). A hit the registry does not
  back makes the whole result a no-verdict (`verify_runner.py::RunnerUnavailable`), which takes
  the existing re-dispatch path. The re-dispatch ships a fresh view, so the same unbacked hit
  cannot recur. Backed hits are written to `consumed` (I6). Admitted greens are recorded through
  the recorder γ builds for local results, with the verify event as evidence.
- The mode and the kill switch ride the dispatch, as the merge-deciding profile already does
  (`verify_runner.py::MergeVerifySpec`, task 2822). A runner's own config cannot turn replay on.

**A5.1 — Superseded by A6 (2026-11-14).** As first written, the runner's name was to become a
keyed input, `toolchain.runner`, keeping one pool per host until R-cache-2 was ruled. Leo ruled
it on 2026-11-14: greens serve across hosts. The input is not added; see A6.

**A5.2 — Remote replay has its own mode and its own log window.** `verify_cache.remote_task_mode`
and `verify_cache.remote_merge_mode` take `off | log | on`, default `off`, green-tier. A remote
dispatch runs under the more conservative of the role's mode and the remote mode, so a runner
never replays while the role itself is still in `log`. Each remote mode has its own three days in
`log` before `on` (decision 8 applies unchanged). `remote_merge_mode: on` stays behind ε exactly
as `merge_mode: on` does (A3).

**A5.3 — Out of A5.** The per-test tier on a remote runner. Its recordings are one input set per
test and do not fit a dispatch. ζ1 and ζ2 stay dispatcher-host-only; Open question 7 revisits it.

**Work.** One new leaf, γ2, after γ. γ changes in one respect: its remote arm still returns
`UNAVAILABLE`, but through the `consult` seam, so γ2 swaps the view source and adds no second
decision path (INV-5). η gains boundary rows 21 to 24. θ documents the remote modes and the R-cache-2 ruling (A6).

## Amendment — 2026-11-14: greens serve across hosts (A6)

Leo ruled R-cache-2 on 2026-11-14: a green recorded on one host may serve a verify dispatched
to another. This replaces A5.1. The rest of A5 stands.

- **No runner input.** `toolchain.runner` is not added to the keyed inputs. No key changes, and
  the registry keeps its entries.
- **What still keeps unequal hosts apart.** Each runner computes its own unit keys from its own
  worktree and toolchain (INV-3). A host whose interpreter, lockfile, pyright, ruff or
  `verify_env` overlay differs computes a different key and misses.
- **The view and the backing check lose their runner filter.** The dispatcher ships the most
  recent recorded greens for the plan's unit ids from any host, and backs a returned hit with a
  live entry `(unit_id, key)`.
- **Why this does not weaken the gate.** One merge verify already runs on one host, chosen by
  the allocator, so the gate has never promised a green on both. A replayed unit carries the
  evidence event it replays (R-cache-1, unchanged), and that event names the host that ran it,
  so a cross-host replay is traceable.
- **What is not measured.** Whether the two hosts' toolchain fingerprints are equal today. The
  realised share lies between the per-host figure (38.6%) and the cross-host figure (48.5%).
  γ2's `log` window shows it: a remote `would_hit` unit whose evidence event ran on another host.

**Work.** γ2 (task 9123) drops its keyed-input step and its runner filters. Boundary row 22 is
rewritten. η and θ follow. No new leaf.

**Gates.** G1: the consumer is unchanged (remote merge-gate and task-leg verifies). G2: under
`remote_merge_mode: log`, a laptop `merge_verify` event lists a `would_hit` unit whose evidence
event ran on the workstation. G3: no new substrate; the amendment removes one planned input.
G4: the multihost PRD's scope guard is answered by R-cache-1 and R-cache-2 together. G6: the ten
points are a projection (above). G7 `corroborate-before-acting`: the runner keys its own tree,
and the dispatcher re-reads the registry before it uses a hit.

## Amendment — 2026-12-08: the per-test level, stage 1 (A7)

The amendment is `plans/verify-result-cache-prd-a7-per-test.md`. It continues this plan's numbering: invariants I11 to I21, boundary rows 26 to 51, open questions 9 to 16. Its decisions are in its section A7.11 and take numbers in the plan's list only with stage 2.

## Background

- The 09-10 verify-speed study (`plans/verify-speed-study-df-2026-09-10.md` §B8,
  ratified 09-11 as do-not-build) priced a tree-hash verify cache at 0.31 h/day and
  rejected it on a 38% identical-tree disagreement. The 09-14 re-examination
  (memory `project_verify_cache_determinism_study_2026_09_14`) found: the 38% is a
  rate over re-runs conditioned on a red first run (12 of 15 pairs); all seven
  disagreements were spurious REDS, none a false green; a cache that stores greens is
  not exposed to any of them; the coarse ceiling counted repeats the cache could not
  serve (0.09 h/day realisable); and the per-module form was never computed. The
  gate runs its modules serially (`merge_verify_max_concurrent_modules: 1`,
  `verify.py::run_full_verification`), so skipped module seconds come off the wall.
- Measured per-module hit fractions against an earlier PASSED gate (641 gates):
  orchestrator 0.46, shared 0.75, sampler 0.75, escalation 0.46, cockpit 0.45,
  dashboard 0.41, tests_scripts 0.39, scripts 0.32, fused-memory 0.21.
- Measured false-skip of that key against every red gate in the window (session
  scratchpad `falseskip.py`, 09-16): 22 real escapes in 684 gates. 18 are tests that
  read outside their module (14 = one incident: `shared/tests/test_capability_manifest.py`
  reads `plans/*.capability-manifest.yaml`); 4 are known load flakes. Shared would
  escape 16 of its 22 reds — its key is unsound until the repo-wide guards leave it.
- Same tree ≠ same verification: the 26 sub-minute gate greens in that window were
  task 5063 (restart-rehydrated requests verified file-scoped; done 09-10). The
  `merge_verify` payload carries no plan, so a verdict's coverage is not recoverable
  from the event today.
- Existing special cases of this cache, each a separate mechanism: the task-leg tip
  checkpoint (`verify_checkpoint.py::green_checkpoint_at_tip`, 2752), the gate's
  disjoint-delta re-verify skip (`merge_gates.py::_reverify_rebased_tree`, ruled
  keep), the task-leg disjoint-rebase skip (task 5410, pending, log mode 14 d),
  Reify's `tree_oid` retry-narrowing sidecar (reify 5287) and infra content-skip.
- Task 1724 removed a tree-equality skip cascade (commit `5811bed48b`) after reify
  4502 landed red through it. Its adjudicated ground is scope-SUBSET substitution: a
  narrower task-leg plan standing in for the full gate. This PRD never narrows a
  plan; it replays a verdict recorded under an identical plan for identical inputs.
  That distinction needs Leo's explicit ruling (R-cache-1) because the multihost PRD's
  scope guard reads "never from narrowing or skipping a gate".

## Sketch of approach

### Units, keys, tiers

A **unit** is the smallest thing that gets its own verdict and its own key. Tiers
differ only in unit granularity; the registry, policy, audit and event shape are
shared.

| Tier | Unit | Key inputs | Unit source |
|---|---|---|---|
| tree | the whole verify | merge tree OID + spec hash + toolchain fp | orchestrator (project-agnostic) |
| module | one `ModuleConfig` × tool leg (test / lint / type) | own subtree OIDs + declared dep-closure subtree OIDs + root inputs + spec hash + toolchain fp | `VerifyPlan.runs` (DF) |
| test | one pytest node id | test file + conftest chain + root plugin + covered source files + observed repo reads + module tool spec + toolchain fp | coverage contexts + observer plugin (DF) |

- **Root inputs** (every DF key): `pyproject.toml`, `uv.lock`, `conftest.py`,
  `df_pytest_isolation.py`, `dark-factory-orchestrator.yaml`,
  `fused-memory/scripts/check_bare_magicmock_config.py`, the module's own
  `orchestrator.yaml` / `pyproject.toml`. Derived, not hand-listed: dep closures come
  from each workspace member's `pyproject.toml` (`dependencies` + `dependency-groups.dev`),
  root inputs from what the verify commands actually read (the lint helper is named
  in `lint_command`; the plugin is imported by every conftest).
- **Spec hash** = hash of the rendered `PlannedRun` (tool, uv_project, cwd_rel,
  base_flags, targets, env). A task-role FILE_SCOPED run and a merge-role FULL_SUITE
  run of the same module have different spec hashes and never serve each other —
  this is the machine-checked form of 1724's ground (INV-1).
- **Toolchain fingerprint** = interpreter version, `uv.lock` blob, pyright version
  (from `node_modules/.package-lock.json` or `package-lock.json`), ruff version,
  `verify_env` overlay. The runner's name is not keyed (A6). A remote runner
  holds no registry; it misses unless the dispatch ships a view (A5).
- Keys are git object ids (content hashes) computed from the tree at dispatch, never
  from a snapshot (INV-3).

### Registry (`orchestrator/src/orchestrator/verify_cache/`)

- `keys.py` — unit key derivation for the three tiers from a tree OID + plan; pure.
- `registry.py` — sqlite `data/orchestrator/verify_cache.db`: `entries(unit_id,
  key, tier, spec_hash, evidence_event_id, run_id, sha, recorded_at)`; `consumed(
  landing_sha, entry_id)`; `policy_state(disabled_until, reason, streak…)`. Greens
  only. Rebuildable from events + junit archives; deleting the file is a cold start,
  never an error.
- `policy.py` — mode `off | log | on` (config, green-tier), never-cache classes,
  admission rules, the streak kill switch. A degraded registry (locked, corrupt,
  missing) is a **miss with a named reason on the result**, never a silent run
  (INV-11).
- `audit.py` — consumes the offline lane's confirmed-red set for a head, joins it
  against `consumed` for that head's landing, and decides attributable / not.

### Admission — when a green may be recorded

Only a unit whose run finished `rc=0`, not timed out, not TRIVIAL, not produced under
`flake_suppression`, whose reported test count equals its selected count (the truncation
hole 5492 closes at the gate; the recorder checks the same property), under mode
`log` or `on`. A pytest leg's counts are its junit `tests=` and pytest's collected
tally; a test leg that is not pytest has counts only when it attests them
(`orchestrator/src/orchestrator/verify_cache/attested_counts.py`, task 11446). Units of a module flagged `verify_cache: never` (the repo-wide guard
module, § δ) are never recorded and never hit. Tests marked `repo_state` are never
recorded (§ per-test).

### Decision point

Both roles reach `verify.py::run_full_verification` / `run_scoped_verification`,
which iterate `VerifyPlan.runs` per module under the fan-out semaphore. Before a
module's runs execute, the policy is asked once per unit with the freshly computed
key: `hit` → synthesise the leg result from the registry entry (passed, with
`cache_hit` provenance: entry id, evidence event, recorded_at); `miss` → run and,
on green, record; `log` → run, record, and stamp `would_hit`. The unscoped
typecheck leg (`merge_queue.py::_run_unscoped_typechecks`, moving under 5036)
consults the executed-or-replayed plan and does not re-run pyright for a module the
scoped leg replayed or ran — this closes task 5294 (absorbed, § Decomposition θ).

### Events (INV-2)

`merge_verify` and `workflow_verify` gain: `plan_hash`, `cache_mode`, `units:
[{unit, tier, key, outcome: ran_green | ran_red | cache_hit | would_hit |
unavailable, evidence_event_id?}]`, and `workflow_verify` gains `duration_ms`
(today it carries none — the same gap that made the task-leg population
unmeasurable). The registry's `consumed` table is written from the merge-role
result at verdict time, not at landing, so nothing in 5036's Appendix A is touched.

### Per-test tier (DF)

- **Recording runs on the audit lane only**, never on the gate or the task leg.
  The audit executes every landed head uncached at idle nice, so it is the free
  place to pay the tracer: pytest-cov 7.1 / coverage 7.13 with `--cov-context=test`
  on the C tracer (verified 2026-09-19: the `sysmon` core leaves
  `should_start_context` / `switch_context` unimplemented, so dynamic contexts need
  `ctrace`, whose overhead the 09-10 study measured at roughly a third of suite
  wall) yields test → source-file sets; a small observer plugin (new module beside
  `df_pytest_isolation.py`, not inside it — that file is 2,414 lines) records
  repo-relative paths opened via `open` / `Path` / `os.open` during each test, and
  classifies `subprocess` calls: cwd under the test's tmp → ignored; cwd under the
  repo → the test is **unkeyable**. A test whose recording has not yet been
  produced by an audit run simply runs; recordings follow landings by one lane cycle.
- **Unkeyable inputs must be declared**: a test that reads outside the repo tree
  (home, `~/.config/systemd`, `data/`, the network) or runs a subprocess in the
  repo carries `@pytest.mark.repo_state`; the observer is meant to fail the test
  under `role='task'` when it observes such a read without the marker, once task
  11957 enables that enforcement (see below).
  *Corrected 2026-12-07 (task 13049).* This bullet said keyable inputs "are observed,
  so keys self-heal on every miss" and unkeyable ones "are enforced, so they cannot
  leak". As built, neither holds:
  - *Keyable inputs* are observed only where recording runs, on the record lane. A
    verify keys each test from its module's last recording
    (`verify_cache/per_test.py::key_module_tests`; `verify_cache/keys.py::test_unit_key`
    hashes the recorded read list at the current tree), and a green that verify earns
    is stored under that same key (`verify_cache/per_test.py::_settled_by_verdict`). So
    a read a landing adds is in no key until the record lane re-records the module: at
    the next record pass, or, while the module's recorded session keeps ending red
    (`verify_cache/record_run.py::_record_module` records nothing then), not until the
    recording dies at `verify_cache/recording.py::RECORDING_MAX_AGE` (30 days). A
    change to a read already recorded misses at once, and a changed test file or
    conftest voids the recording (A4). A replay that goes stale in that window is the
    audit's to catch (§ Audit).
  - *Unkeyable accesses* seen at recording refuse the recording
    (`verify_cache/recording.py::_refusal`, `RefusalKind.UNKEYABLE`), so that test is
    never keyed. The task-role enforcement that fails such a test at verify time is
    built (`df_verify_cache_plugin.py::ENFORCE_ENV`), but no `verify_env` sets it until
    task 11957 marks the flagged tests. An unkeyable access a landing adds after
    recording therefore has the same window as a new keyable read.
- **Replay**: at collection, the plugin computes each item's key from the recorded
  input set, deselects hits, and writes a per-test verdict file that the verify
  layer merges with the fresh junit into the module verdict. A test with no
  recorded input set (new, renamed, or its recording expired) always runs.
- Task role and merge role share the plugin and the registry; spec hash keeps their
  entries apart.

### Audit (the slow lane)

- A `LaneCommand` entry `verify-cache-audit` on `git.offline_lane_commands` runs
  the merge-role command set uncached (`DF_VERIFY_CACHE=off` in its env) against
  every landed head; the lane already coalesces to the latest head and runs at idle
  nice (`OfflineLaneWorker._run_once`). Its red path is unchanged: confirm re-run →
  fix task → blocker after three confirmed-red advances.
- `audit.py` is called from the lane's red handler with the confirmed failing set
  and the head. Attributable = a failing unit (module or test) that appears in
  `consumed` for that head's landing with outcome `cache_hit`. Attributable leak →
  evict every entry with that unit's key, attach the leak record to the fix task,
  bump the streak. Streak ≥ 2 in 7 days → `policy_state.disabled_until` set (14 d,
  reason, evidence), every decision is a miss, and an L2 blocker is filed through
  the lane's `_file_blocker_escalation` pattern naming the two leaks. Re-enable is an
  operator action (config or `resolve_issue`), recorded.
- Non-attributable audit reds (main was red anyway) take the existing path, untouched.
- *Amendment — 2026-12-04 (Leo ruling 2 on gate 10458, task 12491).* The audit's
  confirm reruns only the detect's failing tests, as `audit-run <module>::<node id> ...`
  (`LaneCommand.confirm_appends_ids`), each module in the merge gate's serial
  isolated-rerun form (`verify.py::_node_id_test_config`). The detect still audits
  every landed head in full. For a failure in a fully measured session, leak coverage
  is unchanged: a test that fails in the full audit but passes in isolation is cleared
  and becomes flake debt, which is what the merge gate's own isolated-rerun suppression
  does with such a failure uncached. So a `cache_hit` on that unit did not change the
  merge outcome, and no attributable leak is hidden. A session that an xdist worker
  death truncated is the exception. The gate reruns nothing there and holds the merge
  red (`verify.py::_unmeasured_session_reason`, `session_truncated`). The audit's
  detect names the crashed test as failed, and the narrowed confirm can clear it
  serially, so such a hit goes unattributed. The whole-audit confirm this replaces
  cleared it the same way whenever its rerun's workers survived. Ticket
  tkt_0RXTHJB01XSP3W54C2VN0QC9VR decides whether the audit should print it as
  inconclusive. BEFORE, from `scripts/offline_lane_soak_report.py`'s `sub_run_hours`
  figure over 2026-11-24T00:00Z..2026-12-04T23:03Z (263 h): 98 detects, 140.3 h
  (mean 1.43 h); 43 intersected confirms, 68.6 h (mean 1.60 h); duty 79.4%, of which
  the confirms are 26.1%. A narrowed confirm of four real failing ids across three
  modules took 139 s at load average ~150, 99 s of it the tree's provision; at that
  cost the duty projects to about 54%. The AFTER figure is appended here by the
  follow-up of ticket tkt_0RXP05XRWPKTDJCBES7F47S4YD, from the same figure, starting
  at the first pass whose `outcome.mode` is `narrowed`.
- *Amendment — 2026-12-06 (task 9094).* The audit command also runs each module's
  lint and type leg verbatim, serially after every test leg, with the test leg's env
  and timeout. A red leg names no test, so it prints as one node,
  `<module>::__leg__.py::<leg>` (`verify_cache/audit_nodes.py::LegNode`). The node
  carries `.py::` because the lane reads a detect's failures through
  `verify.py::parse_pytest_failures`, whose FAILED surface needs it; a bare
  `<module>::<leg>` would read as a red naming no test. `audit.py` attributes that
  node to `module:<prefix>:<leg>`, so a leak evicts only that leg's entries. The
  narrowed confirm reruns the whole named leg, which has no per-test narrowing; a
  module declaring no command for that leg is unrunnable (`no_such_leg`). A leg that
  times out or is killed names no failure and withholds the summary, as a test module
  does. So does a leg exiting anything but 0 or 1
  (`verify_cache/audit_run.py::LEG_VIOLATIONS_FOUND`), although the merge gate reads
  every non-zero exit as red: ruff, pyright and the lint helper scripts exit 1 for
  violations found and 2 or more when they checked nothing, as does uv's failed spawn.
  A leak is an accusation that can trip the kill switch, and a lane-tree toolchain
  fault reproduces deterministically in the confirm, so without this one fault hitting
  two replayed legs would disable the cache. Residual: an uncaught exception in a
  Python helper script also exits 1, and still reads as a red leg. Why the legs are
  audited at all: `merge_lane/gates.py::_type_covered_modules` counts a replayed type unit
  as coverage, and 117 of 183 replayable units in merge verifies from 2026-12-03 to
  2026-12-06 were lint or type units (measured while planning task 9094), so an
  unaudited leg leak would go unseen.
- *Amendment — 2026-12-07 (task 13049).* A per-test leak is charged to the test's
  `test:<repo nodeid>` unit and, like any leak, evicts by key. A per-test key hashes
  no input that names the test (`verify_cache/keys.py::test_unit_key`), so tests of
  one file whose recordings read the same paths share a key, and the eviction removes
  their greens too. That is sound: a shared key means a shared recorded read set, so
  a read missing from one test's key is missing from the others' too. Only the
  charged entry counts as a leak. Each charged per-test unit counts as its own leak
  toward decision 7's streak; whether it should is open question 8.

### Modes and rollout

Per role (A3), each of `task` and `merge` goes `off` (default in code) → `log` for
three days on DF (Leo's ruling) → `on`. The task role may flip before ε lands; the
merge role may not. A role's flip to `on` is made unless its log mode recorded a
`would_hit` unit that ran red for a cause the branch's own diff explains (a leak that
would have landed). Spurious reds (infra kill, worker crash, deploy clock, known load
flake) do not block the flip; they are the classes the 09-14 study measured at ~4% of
runs. After the merge role is `on`, the audit is the net; for the task role the net is
the full-breadth gate itself.

*Amendment — 2026-12-06 (task 9027).* The merge role's flip also weighs the member-module
key-input gap recorded in § Pre-conditions for activating.

## Resolved design decisions

1. **Greens only.** The registry never stores or serves a red. Every measured
   disagreement mechanism manufactures reds, so a green-only cache is not exposed
   to them; a red always runs.
2. **Replay, never narrow.** The plan is computed exactly as today; the cache only
   decides whether a planned unit executes or replays. Spec hash in every key.
3. **Per-module first, as the module leg of the per-test system.** Registry, policy,
   events, audit and kill switch are tier-agnostic and land once; the per-test
   plugin adds the fine key for the pytest leg only. Lint and type legs stay
   module-keyed permanently.
4. **Repo-wide guards leave their host modules** (δ) rather than widening
   `shared`'s key to the whole tree, which would forfeit its 0.75 hit fraction.
5. **Observed keyable inputs, declared unkeyable inputs.** Coverage + open
   observation for what can be hashed; a mandatory marker for what cannot.
   Observation runs on the audit lane, so the gate and the task leg never pay the
   tracer.
6. **Audit every landed head** (Leo, 09-19). CPU is idle-nice and off the critical
   path; detection latency is one lane cycle.
7. **Leak response** (Leo, 09-19): evict + fix task, hot-disable on a streak of two
   attributable leaks in seven days, and raise an L2 blocker whenever disabling.
8. **Log mode three days, then rely on the audit** (Leo, 09-19). 5410's 14-day log
   mode is its own; this PRD does not change it.
9. **Keep 5410; absorb 5294** (Leo, 09-19). 5410 lands sooner and is retired when
   the per-test tier makes its predicate a special case; 5294's dedupe is the
   unscoped-typecheck consult in γ, and 5294 closes as superseded.
10. **Consumption is recorded at verdict time on the verify result**, not at
    landing, so this PRD touches nothing in the merge-lane quality PRD's Appendix A
    and does not gate behind 5036 except through 4226 (audit red-path).
11. **Never cache** flake-suppressed greens, truncated sessions, TRIVIAL runs,
    `repo_state` tests, or the guard module; a remote dispatch that carries no view
    misses (A5).
12. **Registry is derived state** in its own sqlite file; deleting it is a cold
    start. Verdict provenance on the event points at the entry (INV-9: one home).
13. **The pre-merge re-verify emits a verify event** (A1, Leo 2026-09-29), so its
    greens are admissible, its replays are visible, and ζ2's signal is observable there.
14. **ζ2 counts the pre-merge re-verify** in its signal and, once A1 measures it, its
    projection (A2, Leo 2026-09-29).
15. **Mode is per role**; the task role may go `on` before ε, because the full-breadth
    gate still runs every unit a task-role replay skipped. Recording runs as its own lane
    command so the per-test tier is not held behind 4226 (A3, Leo 2026-09-29).
16. **A recording is bound to the test file and conftest chain it was recorded
    against**; a mismatch is no recording and the test runs (A4, Leo 2026-09-29).
17. **A remote runner decides against a view the dispatcher ships; the registry has one
    home.** The dispatcher re-reads the registry before it uses a returned hit, and is the
    only writer of entries and `consumed` (A5, Leo 2026-11-10).
18. **One pool for all hosts.** A green recorded on any host serves any host whose own
    computed key is equal; the runner's name is not a keyed input (A6, Leo 2026-11-14;
    replaces the per-host pools of A5.1).
19. **Remote replay has its own per-role mode and its own three-day log window**, and is
    never less conservative than the role's mode (A5.2).

## Pre-conditions for activating

- **R-cache-1 (RULED, Leo, 2026-09-19):** a per-unit green replay under an
  identical spec hash and identical keyed inputs is evidence, not a skipped gate,
  and does not fall under 1724's scope-subset ground or the multihost PRD's "never
  from narrowing or skipping a gate". The plan is never narrowed; a replayed
  verdict carries the evidence event it replays; an entry under a different spec
  hash never serves. θ adds a dated pointer to this ruling beside the multihost
  PRD's scope guard and in `OPERATIONS.md`.
- **R-cache-2 (RULED, Leo, 2026-11-14): yes.** A green recorded on one host serves a verify
  dispatched to another when every keyed input is equal (A6, decision 18). The 2026-11-10
  simulation prices this at about ten points of replayable share (38.6% to 48.5%), reached
  only where the two hosts' toolchain fingerprints are in fact equal, which this PRD has not
  measured. γ2's `log` window shows the realised share (A6).
- Task **4226** (offline-lane red path misclassifies timeouts/crashes as failing
  tests; pending, depends on 5036) — the audit's attribution consumes the lane's
  confirmed failing set and must not inherit that misclassification. Blocks ε only;
  `log` mode and the per-module tier do not depend on it.
- Task **5492** (crash-truncated suppression) is not a dependency: admission rule
  (§ Admission) refuses truncated sessions independently, and 5492 closes the same
  hole on the un-cached path.
- Coverage tooling present in the workspace venv (verified: coverage 7.13.5,
  pytest-cov 7.1.0, xdist 3.8.0, CPython 3.13.9). No novel substrate otherwise.
- *Amendment — 2026-12-06 (task 9027; Leo ruling 2026-12-06 on the verify-cache per-test
  investigation).* Open at activation; recorded before `merge_mode` goes `on`.
  - **Key-input gap: member-module keys miss paths their tests read (task 5652).**
    - *What the key holds.* A module inside a uv workspace member is keyed on its subtree and
      the dirs its clauses run in, its workspace dependency closure, every root-level blob, the
      paths its command names, the spec and the toolchain (`verify_cache/keys.py::unit_input_paths`,
      `verify_cache/keys.py::module_unit_keys`). These are derived from the plan, the tree and
      the workspace graph, not traced from what the run reads, so a test that reads a tracked
      path outside them (`docs/`, `skills/`, `hooks/`, `plans/`) can replay stale. A module in
      no workspace member keys the whole tree, so `scripts`, `tests/scripts` and
      `tests/repo_guards` cannot have the gap.
    - *(a) Size* at HEAD `5d003056b2` (2026-12-06), in test files reading outside their key. By
      static scan: orchestrator ≥24 of 1,370, fused-memory ≥34 of 906, dashboard ≥4 of 166,
      shared 1–2 of 245. Observed by the record-mode observer on a scratch copy: escalation 10
      of 95, client-feed 2 of 43, cockpit 0 of 30. From its recordings: sampler 1 test of 385.
      Static counts are floors: where calibrated against the observer, the scan found about half.
    - *(b) Impact so far:* 0 stale replays in 404 log-mode module test would-replays,
      2026-11-24 to 12-06, a 95% upper bound of about 0.7% per replayed unit; the 4
      `ran_red`-with-evidence units were flake-suppressed reds. Compare 18 such escapes in 684
      gates on 09-16 (§ Background), before δ (task 5654) moved the whole-tree guards into
      `tests/repo_guards`.
    - *(c) What closes it.* δ narrowed the gap but did not close it. The per-test recordings
      (ζ1/ζ2) do not close it: per-test keys are consulted only when the module test unit
      decides MISS or WOULD_HIT (`verify_cache/replay.py::_tests_decided_one_by_one`), and the
      stale case is a module HIT, which replays the whole leg. Nothing checks a hit before
      landing beyond integrity (`verify_cache/recorder.py::consume_replayed`: a live entry
      backs the replay and cites the same evidence event).
    - *(d) Detection after landing*, one of two ways. A later landing that touches the module's
      keyed inputs runs the test red, and the main-health probe files a blocking
      `preexisting_main_break` (`merge_lane/main_health_probe.py::file_main_health_escalation`).
      Or the verify-cache-audit lane catches it: since the record leg joined the offline-lane
      pass on 2026-12-05, audit passes start every 7–10 h, detect takes about 2–2.7 h and
      confirm about 2.2–2.8 h. A stale replay is therefore confirmed from about 4 h after
      landing (a landing just before a pass starts) to about 15.5 h (one just after), about
      9 h on average; the ruling's 9–15 h is the average-to-worst span.
    - *Role scope.* The gap reaches main only through the merge role; while `merge_mode` is not
      `on`, a task-role replay still meets the full-breadth gate (A3). Whether the merge role
      may go `on` with this residual open is decided at the flip, against (a) and (b); no leaf
      of this PRD closes it before landing.
  - **Orchestrator code identity in every key (task 5652; chosen by γ, task 5653).**
    - *Why it is keyed.* `verify_cache/toolchain.py::ToolchainFingerprint` requires
      `orchestrator_code`, the identity of the code that rewrites, runs and judges the legs.
      That code is not in a non-DF target's tree, and for DF the running copy is not the tree
      under verify.
    - *What γ passes.* The dispatcher: its deployed sha (`verify_cache/replay.py::_deployed_code`
      over `deployed_sha.py::DeployedSha`); no captured sha, an indeterminate sha, or dirty
      wire-path edits at import makes the decision Unavailable, so the unit runs. A runner: the
      HEAD of its gate checkout (`verify_cache/replay.py::_gate_checkout_code`), the code the
      dispatcher's handshake pins.
    - *What the record lane passes* (ζ1, A3, task 5656): the recorded head's sha
      (`verify_cache/record_run.py::_recorded_tree`). Of the toolchain, a recording's liveness
      compares only the interpreter and the `uv.lock` blob, besides its 30-day age limit
      (`verify_cache/recording.py::_dead_reason`), so it survives a redeploy, but every
      per-test key carries the current toolchain (`verify_cache/keys.py::test_unit_key`), so
      per-test entries start over with each new identity, as module entries do.
    - *Rejected alternative:* a hash of the verify-layer modules. It would invalidate keys less
      often, but it is unsound if a relevant module is left out.
    - *Hit-rate cost*, measured on the registry at 2026-12-06T21:16Z: 6 code identities in 12.7
      days; of the 8,835 module entries, 24 (0.3%) re-earned a green whose every other key
      input equalled a green under an earlier identity.
    - *Why the cost is small.* Every module key also carries every root-level blob
      (`verify_cache/tree_objects.py::root_blobs`: `CLAUDE.md`, `OPERATIONS.md`, `CHANGELOG.md`
      and the rest), which changes keys far more often than a redeploy does. The redeploy
      cadence is 72 h by design (`OPERATIONS.md` §8), not the ~8 h assumed when task 5652
      raised this.
  - **Audit attribution holes (Leo ruling 2026-12-06).**
    - An audit head that is a direct-to-main commit (19 of 104 heads, 2026-11-24 to 12-06) has
      no consumed rows, so nothing is charged or evicted.
    - *Closed 2026-12-07 by task 13049.* `verify_cache/audit.py::attribute` mapped every
      failure to a module unit, so per-test replays consumed as `test:<nodeid>` were never
      charged, evicted or counted toward the kill switch, contradicting decision 3's
      tier-agnostic audit. It now charges a pytest node to its module test unit and to its
      per-test unit under either rooting of its id
      (`verify_cache/audit_nodes.py::PytestNode.unit_ids`). Each per-test unit counts as its
      own leak toward the kill switch, so two per-test units failing in one pass trip it, as
      two module units already do. Whether decision 7 should count leaks that way is open
      question 8.
    - Task-role replays write no consumed row
      (`verify_runner.py::RemoteRunner.run_task_verify` settles with `landing_sha=None`; a
      local task verify consumes nothing). This is by design, not a hole: a task verify lands
      nothing, and the merge verify before landing decides every unit again (A3, decision
      15), consuming its own replays for its landing (decision 10).
    - Owner: follow-up ticket `tkt_0RXVB0NAC6DS7H3K8Q6MSEW1W3` (filed by task 13049) owns the
      direct-to-main head hole, and the hypothesis that coalesced landings which are not pass
      heads are never read either. § Per-test tier's self-heal claim is corrected there
      (task 13049).

## Cross-PRD relationship (G4)

| Other PRD / task | Direction | Seam mechanism | Owner | Status |
|---|---|---|---|---|
| `plans/merge-lane-quality-prd.md` (5036 ζ2 relocation) | consumes | `_run_unscoped_typechecks` consult (γ); cite by symbol, land on the package if 5036 has landed | this PRD (γ) | queued |
| `plans/integration-test-lane-prd.md` (offline lane) | consumes | `LaneCommand` entry + red-handler hook into `audit.py` | this PRD (ε); lane engine untouched | queued |
| Task 4226 | consumes | confirmed-red set parse | 4226 | pending (blocks ε) |
| Task 5410 (task-leg disjoint-rebase skip) | parallel | both read `rebase_verify_cost`; per-test tier subsumes 5410's predicate | 5410 cancelled as superseded (task 6580 removed its site; predicate never fired); ζ2 owns green reuse | cancelled 2026-10-09 |
| Task 5294 (duplicate pyright leg) | absorbed | executed-or-replayed plan consult | this PRD (γ) | close as superseded at γ landing |
| Task 5409 (NULL tip_sha) / 2752 checkpoint | parallel | tip checkpoint remains for task-leg redispatch; registry is a superset | 5409 stays | wired |
| `plans/flake-ledger-prd.md` / 5492 | consumes | `flake_suppression` on `VerifyResult` read by admission | flake ledger owns; this PRD reads | wired |
| `plans/verify-scope-inversion-prd.md` | consumes | `VerifyPlan.runs`, `merge_verify_breadth` unchanged | verify-plan owns | wired |
| `plans/merge-throughput-multihost-verify-prd.md` | constrained by | scope guard; a remote runner replays only through a shipped view (A5) | R-cache-1; R-cache-2 across hosts | both ruled (R-cache-2: yes, 2026-11-14) |
| `plans/remote-task-leg-verify-prd.md` (remote task legs; gate 6673 parity window) | constrained by | remote modes default `off`; in `log` a runner still runs every unit, so the window's population is unchanged | this PRD (γ2); the flip to `on` is an operator action after the window | queued |
| `plans/merge-lane-policy-prd.md` δ (task 8526) | parallel | same file, `verify_runner.py`; γ2 depends on 8526 by a real edge, so the policy chain is never the one waiting | this PRD (γ2) | wired at decompose |
| Reify per-step tier (`scripts/verify.py` plan steps; reify 7424's `scripts/verify-ledger.py` sidecar, schema `reify.verify-run/1`, landed without `skipped` or a stable step id) | produces seam | § Reify seam contract: skip-set env + per-step verdict sidecar | **reify PRD**, triggered by milestone ι; this PRD owns the contract only | queued (ι) |

## Contract section (B+H)

Signatures are the seam an architect implements against; names may move, shapes do not.

```python
# verify_cache/keys.py
@dataclass(frozen=True)
class UnitKey:
    unit_id: str          # 'module:orchestrator:test' | 'test:<nodeid>' | 'tree'
    tier: Literal['tree', 'module', 'test']
    key: str              # sha256 over sorted (input_name, object_id) pairs + spec_hash + toolchain_fp
    inputs: tuple[tuple[str, str], ...]   # (path-or-name, git object id) — recorded for audit
def module_unit_keys(tree_oid: str, plan: VerifyPlan, toolchain: ToolchainFingerprint) -> list[UnitKey]
def test_unit_key(tree_oid: str, nodeid: str, recorded_inputs: RecordedInputs, run: PlannedRun, toolchain) -> UnitKey | None  # None = no recording → must run

# verify_cache/registry.py
class Registry:
    def lookup(self, key: UnitKey) -> Entry | None                 # greens only
    def record_green(self, key: UnitKey, evidence_event_id: int, run_id: str, sha: str) -> Entry
    def consume(self, landing_sha: str, entries: Iterable[Entry]) -> None
    def consumed_for(self, landing_sha: str) -> list[Entry]
    def evict_key(self, key: str, reason: str) -> int
    def policy_state(self) -> PolicyState                          # disabled_until, reason, streak

# verify_cache/policy.py
class Decision(StrEnum): HIT, MISS, WOULD_HIT, UNAVAILABLE, DISABLED
def decide(mode: Mode, key: UnitKey, registry: Registry | None, never_cache: bool) -> tuple[Decision, Entry | None, str]  # reason always set
def admissible(result: LegResult) -> tuple[bool, str]             # rc, timeout, trivial, suppression, truncation

# verify_cache/audit.py
def attribute(head: str, confirmed_failures: list[str], registry: Registry) -> AuditVerdict  # attributable entries, unattributable failures
def apply(verdict: AuditVerdict, registry: Registry, now: datetime) -> LeakResponse   # evictions, streak, disabled?, l2_required

# verify_cache — the view a remote dispatch carries (A5). Shapes, not names.
@dataclass(frozen=True)
class ShippedCandidate:
    unit_id: str
    key: str
    entry_id: int
    evidence_event_id: int
@dataclass(frozen=True)
class ShippedView:                       # rides MergeVerifySpec / TaskVerifySpec as `verify_cache`
    mode: CacheMode                      # the more conservative of role mode and remote mode
    disabled_until: datetime | None
    disabled_reason: str | None
    candidates: tuple[ShippedCandidate, ...]
    truncated: bool                      # the per-unit cap or the size bound dropped candidates
class Registry:
    async def candidates(self, unit_ids: Sequence[str], *, per_unit: int) -> tuple[ShippedCandidate, ...]
```

Invariants:
- I1 A `HIT` carries `evidence_event_id`; the synthesised leg result is
  `passed=True`, `category='cache_hit'`, `cause_hint` names the entry. Nothing
  downstream can mistake it for a run (INV-11).
- I2 `decide` never raises; registry failure → `UNAVAILABLE` with reason; the unit
  runs.
- I3 `record_green` is idempotent on `(unit_id, key)`; a later green refreshes
  evidence, never duplicates.
- I4 Spec hash inequality ⇒ different key. Task-role and merge-role entries never
  serve each other.
- I5 `apply` is the only writer of `policy_state`; `disabled_until` always carries a
  reason and the two leak records; re-enable is an explicit operator write.
- I6 Ordering: consumption is written before the verdict is returned to the caller,
  so an audit can never find a landing without its consumption record.
- I7 Registry I/O never runs unbounded on the event-loop thread: lookups are one
  indexed read per unit, batched per verify, and executed via the same
  thread-offload the verify layer uses for git (INV-8).
- I8 The dispatcher is the only writer of entries and `consumed`. A runner writes nothing that
  outlives its dispatch (A5).
- I9 A returned `cache_hit` that the live registry does not back never yields a verdict. The
  result is a no-verdict that names the unit and the key.
- I10 A view that cannot be shipped whole is shipped smaller with `truncated` set. It is never
  dropped silently and never a crash; an unshipped candidate is a miss with that reason on the
  unit (INV-11).

## Gates walked (author mode, 2026-09-19)

- **G1** every mechanism has a consumer on main or in this batch: registry →
  γ's decision point → `merge_verify`/`workflow_verify` events (operator-visible,
  dashboard-readable); `audit.py` → offline-lane red handler → fix task and L2
  blocker (escalation queue); plugin → both pytest legs; ι → a reify escalation.
- **G3** no novel substrate: `VerifyPlan.runs` / `PlannedRun` and
  `VerifyResult.plan`, `VerifyResult.flake_suppression`, merge-role junit under
  `.df-verify-junit/`, the fan-out semaphore in `run_full_verification`,
  `LaneCommand` + `OfflineLaneWorker._handle_red_run` / `_file_blocker_escalation`,
  `metadata.milestone` (`delayed`) + cross-project external deps
  (`docs/task-authoring.md` §3.2, §6), pytest's `pytest_collection_modifyitems`,
  coverage 7.13.5 / pytest-cov 7.1.0 / xdist 3.8.0 in the workspace venv (CPython
  3.13.9) — all verified present. Per-test dynamic contexts require the C tracer
  (the `sysmon` core does not implement them), which is why recording lives on the
  audit lane.
- **G4** table above; no reciprocal ownership. The only contested seam (Reify
  per-step) is resolved: contract here, implementation in the reify PRD ι triggers.
- **G5** B+H (merge gate = load-bearing seam; blast radius: orchestrator verify
  layer, root pytest plugin, offline lane, config, escalation events).
- **G2/G6** every leaf names a mechanism-observable signal; h/day figures are
  projections and are labelled so; the one rejection assertion (row 17) is bound
  by η executing it.
- **G7** (advisory walk): `contracts-machine-checked` — mode and never-cache live
  in the config schema and the registry, spec hash in the key;
  `structured-facts-at-failure` — units and reasons on the events;
  `corroborate-before-acting` — keys computed from the dispatched tree;
  `storm-escape-required` — fix-task filing inherits the lane's dedup fingerprint
  and 3-red rule, eviction is idempotent, the streak cap ends in `DISABLED`;
  `no-lockstep-duplication` — one key derivation for both roles, 5294 closed by
  consult not by a second module set; `status-matches-liveness` /
  `holds-owned-and-bounded` — `disabled_until` carries owner, reason, deadline;
  `loop-thread-occupancy-bounded` — I7; `one-fact-one-home` — verdict home is the
  registry, events carry pointers, R-cache-1 is pointed to not restated;
  `guards-exercise-behaviour` — η and the observer execute; `no-silent-fail-soft`
  — `UNAVAILABLE` / `DISABLED` are result values. No waivers.
- **META** — no open design questions remain; tactical ones are listed below.

### Gates walked — Amendment A5 (author + decompose, 2026-11-10)

- **G1** the shipped view → the runner's decision → units on `merge_verify` / `workflow_verify`
  → `consumed` → ε's attribution. Each already has its consumer on main or in this batch.
- **G2/G6** γ2's signal is a laptop verify event listing `would_hit`, then `cache_hit` with an
  evidence id the dispatcher's registry holds. The 38.6% and 48.5% figures are projections and
  are labelled so; no signal asserts them.
- **G3** verified present on main `38a200d213`: `verify_cache/policy.py::consult` and `::decide`
  (the view seam), `verify_cache/registry.py::RegistryView`, `verify_runner.py::MergeVerifySpec`,
  `task_verify_spec.py::TaskVerifySpec`, the `verify-merge` and `verify-task` commands in
  `cli.py`, `verify_evidence.py::VerifyUnit` on the wire result, `verify_runner.py::RunnerUnavailable`,
  and the census `orchestrator/tests/test_merge_verify_config_fidelity.py::MERGE_PATH_CONFIG_READS`.
  The local decision, recorder and `consumed` write are γ's (5653), upstream by a real edge.
- **G4** no reciprocal ownership. The multihost PRD's scope guard is answered by R-cache-1 for
  one host and by R-cache-2 (ruled yes, 2026-11-14) across hosts.
- **G5** B+H unchanged; η proves the remote seam with rows 21 to 24.
- **G7** `contracts-machine-checked`: the view is a typed wire object and the modes and cap are
  config schema. `corroborate-before-acting`: the runner keys its own tree and the dispatcher
  re-reads the registry before using a hit. `storm-escape-required`: an unbacked hit re-dispatches
  with a fresh view inside the existing no-verdict budget. `no-lockstep-duplication`: one `decide`,
  one recorder, both hosts. `one-fact-one-home`: the registry. `no-silent-fail-soft`: `truncated`
  and the per-unit reason. `loop-thread-occupancy-bounded`: the candidate read is one indexed
  query under I7. No waivers.

### Reify seam contract (owned here; implemented by the reify PRD that ι triggers)

The tree tier needs one thing from Reify: its test leg writing the test-count
attestation (`orchestrator/src/orchestrator/verify_cache/attested_counts.py`), filed
as reify task 11975 (from dark-factory task 11446). Without it the test leg is never admitted, so no tree
green is recorded. Otherwise the orchestrator keys the whole verify on the merge tree
OID, the rendered spec and the toolchain fingerprint, and replays or runs. The per-step tier is Reify code and is out of scope here; what this PRD
fixes is the seam, so neither side can drift (Leo, 2026-09-19, option 2).

**Reify's side as landed** (measured against reify main `5e6222540b`, 2026-12-14):

- **Entry point.** `scripts/verify.sh` is a two-line `exec` shim over
  `scripts/verify.py` (reify 9112). The plan is built in
  `scripts/reify_verify/build.py`; `--print-plan=json` projects it
  (`scripts/reify_verify/render.py::_step_data`).
- **Ledger.** Reify 7424's sidecar is `scripts/verify-ledger.py`, schema
  `reify.verify-run/1` (reify `docs/notes/verify-instrumentation-ledger.md`). It
  writes one record per top-level executed run, pass or fail, to
  `<main checkout>/data/verify-logs/verify-runs.jsonl`. Each record's `steps[]`
  holds `{index, cmd, phase, began_at, ended_at, wall_secs, rc}`. The start
  timestamp is `began_at`. There is no `step` field and no
  `skipped` field. The timing fields and `rc` are null for a step that never ran.
- **Steps have no stable id.** There is no fixed-size, fixed-name set of plan steps. Each
  step carries a `phase` from reify's `Phase` enum (`scripts/reify_verify/phase.py`,
  21 values), and a phase is not unique within a plan: the 2026-12-14 local merge
  record had 23 steps, with `preflight` x5, `gui_node` x3, `bookkeeping` x3 and
  `release_prebuild` x2. `index` shifts with plan shape, and the `--print-plan=json`
  projection carries no stable id either. Neither `phase` nor `index` is a unit
  id, so the orchestrator cannot key a step by a name string today.
- **Ledger is per host.** The workstation ledger's 773 merge-role records
  (2026-11-09..12-14) all name local warm-lane lanes, while reify merges mostly
  verify remotely (`verify_host_policy: prefer_remote`). A remote verify leaves no
  record in the workstation's ledger.
- **Nothing on either side consumes the skip set.** dark-factory has no
  `DF_VERIFY_SKIP_STEPS` in `orchestrator/src` or `shared/src` and no reader of the
  reify per-step sidecar. Reify's `verify.py` does not read `DF_VERIFY_SKIP_STEPS`.

**What a per-step tier still needs** (each item is a precondition for the rules
below; none exists today):

1. Reify: a unique, stable step id in the plan and in its `--print-plan=json`
   projection, stable across plan-shape changes (unlike `index`, and unlike
   `phase`, which repeats).
2. Reify: a `skipped` flag in the `steps[]` record of `reify.verify-run/1`.
3. Reify: `verify.py` honouring `DF_VERIFY_SKIP_STEPS` under `DF_VERIFY_ROLE=merge`.
4. Reify: one machine-readable step-to-inputs table.
5. DF: env injection of the skip set, and a sidecar reader that also works for
   remote runs (the ledger a remote verify writes is on the remote host, not the
   workstation's `verify-runs.jsonl`).

Items 1-4 are the reify PRD's; item 5 is γ's generic side. γ (task 5653) has
landed without item 5, so no task owns it yet: a DF task must be filed for it, for
example when the reify PRD decomposes.

**The contract** (target state; it holds once the items above exist):

- **Step verdict sidecar.** Reify reports, per plan step, `{step_id, began_at,
  ended_at, rc, skipped: bool}` in the `reify.verify-run/1` `steps[]` record
  (existing fields `index`, `cmd`, `phase`, `wall_secs` stay), archived on pass as
  well as fail. `step_id` is the stable id of need 1; the orchestrator treats it as
  the unit id and stores nothing it did not see reported.
- **Step inputs declaration.** One machine-readable table in Reify (the reify PRD
  decides its file) mapping each step id to the repo paths it reads; the
  orchestrator derives each step's key from those subtree OIDs plus the tree-tier
  inputs. A step absent from the table is unkeyable and never cached.
- **Skip set.** The orchestrator passes `DF_VERIFY_SKIP_STEPS=<comma-separated step
  ids>` in the verify environment; `verify.py` honours it only when
  `DF_VERIFY_ROLE=merge` and marks each honoured step `skipped: true` in the
  sidecar with the entry id it was given. Any step not honoured runs, and the
  orchestrator records the run's verdict, not its own expectation.
- **Rule.** The orchestrator never emits a skip for a step whose verdict the
  sidecar did not report on the recording run, and never records a green for a
  step reported `skipped`. Log mode on Reify = the skip set is computed and
  recorded on the event but not passed.
- **Ownership.** This PRD's γ implements the generic side (env injection; sidecar
  read for local and remote runs, the remote transport being open question 1 below;
  per-step units for any project that reports steps); the reify PRD owns the step
  id, the `skipped` flag, the table, the `verify.py` change, and the infra tests
  that execute both.

**Open questions for Leo (not decided here; left for the reify PRD authoring
session).**

1. **Remote transport.** The ledger is per host and a remote verify writes no
   workstation record, so the sidecar read cannot be a plain read of the
   workstation's `verify-runs.jsonl`. Whether remote runs return their per-step
   record through the verify result channel, or the reader fetches the remote
   ledger, is a transport choice that touches the ownership split (γ's reader vs
   reify's emission).
2. **Entry id on a skipped step.** The skip set rule has `verify.py` record the
   entry id it was given for each honoured step, but `DF_VERIFY_SKIP_STEPS` carries
   step ids only and the sidecar's `steps[]` shape has no entry-id field. How an
   entry id reaches `verify.py`, and which `steps[]` field records it, is open.

## Boundary-test sketch (B+H — task η's signal)

Fixture: a two-module workspace repo (`alpha`, `beta`; `beta` depends on `alpha`),
a root plugin, a repo-wide guard test, and a driver that runs the real verify entry
points with an injected registry path.

| # | Scenario | Preconditions | Postconditions |
|---|---|---|---|
| 1 | first gate records | empty registry, mode `on`, green tree | all units `ran_green`; registry holds one entry per unit; event lists units |
| 2 | disjoint change replays | entry for `alpha`; change only `beta/` | `alpha` legs `cache_hit` with evidence id; `beta` `ran_green`; run 2's leg executions are a strict sub-multiset of run 1's: no `alpha` leg runs and none re-runs (amended task 13396: measured as leg executions, not time) |
| 3 | dep change misses | change `alpha/src` | `beta` misses (closure), `alpha` misses |
| 4 | root input change misses all | edit `uv.lock` | every unit misses |
| 5 | toolchain change misses all | pyright version bump in lockfile | every unit misses |
| 6 | spec hash separates roles | task-role FILE_SCOPED green for `alpha` | merge-role `alpha` misses |
| 7 | flake-suppressed green not recorded | green produced via `flake_suppression` | no entry |
| 8 | truncated session not recorded | junit `tests=` < collected | no entry; result carries reason |
| 9 | log mode runs anyway | mode `log`, entry present | unit `would_hit`, still executed, verdict from the run |
| 10 | registry unavailable | registry file locked | `UNAVAILABLE` reason on the unit, unit runs |
| 11 | guard module never hits | `verify_cache: never` | runs every time, never recorded |
| 12 | audit leak → evict + fix task | landing consumed entry E; audit red on E's unit | E evicted; fix task carries leak record; streak 1 |
| 13 | streak disables + L2 | second attributable leak within 7 d | `disabled_until` set; every decision `DISABLED`; blocker escalation filed |
| 14 | non-attributable audit red | audit red on a unit that `ran_green` | no eviction, existing red path only |
| 15 | per-test: covered-file change reruns only dependents | recordings for t1 (reads a.py), t2 (reads b.py); change b.py | t1 `cache_hit`, t2 runs |
| 16 | per-test: observed repo read keyed | t3 reads `plans/x.yaml`; change it | t3 runs |
| 17 | per-test: unkeyable read without marker fails | t4 runs `git` with cwd in repo, no marker, role task | t4 fails with the marker instruction |
| 18 | per-test: new test always runs | no recording for t5 | t5 runs, recording created |
| 19 | kill switch honoured everywhere | `disabled_until` in future | task and merge roles both miss |
| 20 | per-test: a branch-edited test ignores main's recording (A4) | recording of t1 from main (reads a.py); the branch edits t1 so it now also reads c.py; change c.py | t1 runs at both roles; no replay |
| 21 | remote runner replays its own green (A5) | entry for `alpha` recorded from runner R's earlier result; role and remote modes `on`; change only `beta/`; dispatch to R | R's result lists `alpha` legs `cache_hit` with the entry's evidence id; the dispatcher wrote `consumed`; `beta` ran and is recorded, its evidence event naming R |
| 22 | a green serves across hosts (A6) | entry for `alpha` recorded on the dispatcher host only; first R's keyed inputs are equal, then R's interpreter version differs | equal inputs: R's result lists `alpha` legs `cache_hit` with that entry's evidence id and the dispatcher wrote `consumed`; differing toolchain: R misses `alpha` and its green becomes a second entry |
| 23 | the dispatcher's mode wins (A5.2) | role mode `log`, remote mode `on`, R's own config says `on` | R runs every unit; units read `would_hit`; nothing is consumed |
| 24 | an unbacked hit is no verdict (I9) | entry shipped to R, then evicted before R answers | R's result is refused as a no-verdict naming the unit and key; the re-dispatch ships a view without the entry and the unit runs |
| 25 | audit leak on a lint or type leg → evict + fix task | landing consumed alpha's lint (or type) entry E, its leg reading an input E's key misses; audit red on that leg | E evicted, alpha's test entry kept; fix task names `alpha::__leg__.py::<leg>` and carries the leak record; streak 1 |

## Decomposition plan

Labels are PRD-local; task ids are assigned at decompose. Sizing per the overlay's
bands (300 to 1,500 LOC, ≤ 12 files); the B+H integration gate η is the leaf that
proves the seam.

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| α | Verify spec hash + per-unit outcomes on `merge_verify` / `workflow_verify`; `duration_ms` on `workflow_verify` | orchestrator: `verify.py`, `verify_runner.py`, `workflow.py`, `event_store.py`, tests | intermediate → unlocks β, γ, ε; observable now: every verify event carries `plan_hash` and `units` with `ran_green/ran_red` | — |
| β | `verify_cache/` registry, keys, policy (modes, never-cache, kill state), toolchain fingerprint | orchestrator: new package + `config.py` keys + tests on a fixture repo | intermediate → unlocks γ, ε, ζ; observable: `orchestrator verify-cache status` CLI prints mode, entry count, policy state | α |
| γ | Per-module decision at the fan-out seam, both roles; hit synthesis with provenance; log mode; unscoped-typecheck consult (absorbs 5294) | orchestrator: `verify.py`, `merge_queue.py`/`merge_lane` (by symbol), tests | leaf: after 3 days of `log`, `merge_verify` events carry `would_hit` units; after `on`, a gate whose modules all hit completes under 10 min with units listed as `cache_hit` | α, β |
| γ2 | Remote runners decide against a dispatcher-shipped view (A5): candidate query, `verify_cache` block on both verify specs, one pool for all hosts (A6), dispatcher-side validation, consumption and recording for remote results, remote modes and candidate cap | orchestrator: `verify_runner.py`, `task_verify_spec.py`, `verify.py`, `verify_cache/` (registry, policy, toolchain), `config.py`, root yaml, tests | leaf: with `remote_merge_mode: log`, a `merge_verify` event whose `runner` is the laptop lists `would_hit` units with keys; with `on`, a laptop gate whose module units all hit completes at the un-cacheable floor, every unit `cache_hit` with an `evidence_event_id` the dispatcher's registry holds | γ, merge-lane-policy δ (8526, same file) |
| δ | Repo-wide guard module: relocate whole-tree tests out of `shared`, `scripts`, `tests/scripts` into a `repo_guards` module flagged `verify_cache: never`; keep `TestWholeTreeGate`, manifest corpus, drift guards, whole-tree greps there | shared/, scripts/, tests/scripts/, root yaml, `orchestrator.yaml` per module | leaf: the 08-20 shape — a `plans/*.capability-manifest.yaml` change with `shared/` untouched — runs the manifest guard at the gate while `shared`'s pytest leg replays | β (flag) |
| ε | Audit: `verify-cache-audit` lane command, `audit.py` attribution, eviction, streak kill switch, L2 blocker | orchestrator: `offline_lane.py` hook, `verify_cache/audit.py`, yaml, tests | leaf: a seeded leak on the fixture yields eviction + a fix task carrying the leak record; a second within 7 d sets `disabled_until` and files the blocker | α, β, 4226 |
| ζ1 | Per-test recorder: coverage contexts + observer plugin + `repo_state` marker enforcement; per-test keys recorded in log mode | new plugin module beside `df_pytest_isolation.py`, `verify_cache/keys.py`, conftests, tests | intermediate → unlocks ζ2; observable: recordings exist for every executed test after one gate; an unmarked repo-state read fails at task role with the instruction | β, γ |
| ζ2 | Per-test replay: collection-time deselection of hits, per-test verdict merge into the module verdict, task-role wiring | plugin, `verify.py`, tests | leaf: a task-leg post-rebase re-verify whose main delta touches files no recorded test of the module reads replays every test and runs none, with the `workflow_verify` event listing them as `cache_hit`; expected effect (projection, not the signal): `rebase_verify_cost` wall/day falls by 3 to 5 h of 5.1 | ζ1 |
| η | Integration gate: the boundary-test sketch rows 1–24 executed end-to-end on the fixture repo | orchestrator/tests/ | leaf: all 24 rows green on main | γ, γ2, δ, ε, ζ2 |
| θ | Companion: `OPERATIONS.md` config reference (modes, audit, kill switch, re-enable), close 5294 as superseded, retirement note on 5410, memory | docs | leaf: docs-only commit; 5294 status | γ |
| ι | **Milestone (human gate, filed in reify):** author the Reify per-step verify-cache PRD against § Reify seam contract. `task_kind='deterministic'`, `always_escalates=True`, no `before_done`; `metadata.milestone = {mode: delayed, after_secs: 604800}` so it fires seven days after its deps are done, once the tree tier has audit data on Reify | reify task store only | leaf: a born-at-L2 escalation on reify naming this PRD's seam section and the Reify tree-tier audit figures to date; Leo authors the reify PRD via `/prd` | γ (external dep `dark_factory:<γ>`), reify 7424 |

Phase 1 = α, β. Phase 2 (vertical slice, user-observable) = γ, γ2, δ, ε, θ. Phase 3 =
ζ1, ζ2, η. ι is filed with the batch but lives in reify and fires on its own clock.

## Out of scope for this PRD

- Reify per-step tier implementation — a reify PRD, triggered by milestone ι,
  built against § Reify seam contract. (Reify tree-level replay is IN scope: it is
  the tree tier of γ and needs no Reify code.)
- Per-test caching for Rust (needs instrumented builds; capped by the 91% closure).
- Changing the plan: breadth, module set, `-n`, speculation, chains, trains.
- Moving the repo-wide guards' content or fixing their reds; δ moves files only.
- Dashboard surfaces for cache stats (events suffice; a later dashboard task reads them).
- WIP, admission slots, restart cadence (other programmes).

## Open questions (surfaced but not decided in this session)

1. **Registry file vs a table in `runs.db`.** Suggested: own file (derived,
   evictable, cold-start safe). Decide in β.
2. **Recording expiry.** Suggested: a test recording older than 30 days or older
   than the last toolchain change is treated as absent. Decide in ζ1.
3. **Deselect mechanism.** `pytest_collection_modifyitems` deselect vs an `-k`
   expression; the former is the only one that scales to thousands of ids. Decide
   in ζ2.
4. **Audit lane wall with the tracer on.** Recording adds roughly a third to the
   audit's own wall; measure in ζ1 and, if the lane falls behind landings, record
   on every second head rather than every head.
5. **Audit CPU budget.** Every landed head was chosen; if the lane's own queue
   starves the qdrant/warm-lane buckets, add a per-command min-interval in a
   follow-up (config schema change).
6. **How the view travels and how large it may be.** Today the spec is one ssh command-line
   argument (`verify_runner.py::RemoteRunner._run_gate_verify`), and Linux caps a single argument
   at 131,072 bytes. Suggested: keep the view in the spec with
   `remote_candidates_per_unit: 16` (about 120 bytes a candidate), assert the serialized size in
   γ2's test, and set `truncated` when the bound bites. In `log` mode the dispatcher can count how
   often a returned key had an entry that was not shipped; if that is not rare, raise the cap or
   ship the view as a file. Decide in γ2.
   *Settled 2026-12-31 (task 15705): the view stays in the spec, the spec goes over the verify
   ssh's stdin, and `truncated` now means only that `remote_candidates_per_unit` bit.*
7. **Per-test tier on remote runners** (A5.3). Revisit once ζ2 has landed and its recordings'
   size is known.
8. **What one leak is, for the kill switch's streak** (decision 7; raised 2026-12-07 in task
   13049's review). Decision 7 was ruled when every leak was a whole module. Since task 13049,
   each charged per-test unit counts as its own leak (`verify_cache/audit.py::_next_state`
   counts leak identities). So one cause that fails two replayed tests of a module at one
   landing, such as a read neither recording captured, trips the 14-day disable in a single
   pass, where the same cause on a module-tier replay only starts the streak. That errs
   toward disabling, which costs throughput and an L2 blocker but never a false green. The
   alternative is one leak per (landing, module), or per root cause. Needs Leo's ruling
   before the per-test tier replays in merge mode: ticket `tkt_0RXVH85F5FCJCH4FHGFMJG33VG`
   (filed by task 13049).
