# The narrow merge gate: docs-only and comments-only merges

Ruled by Leo as R4 on 2026-09-11, with no shadow since 2026-11-19. Implemented by
task 5411. This file is the rationale home that the `narrow_gate_*` modules and
the `narrow_merge_gate` block of `dark-factory-orchestrator.yaml` point at.

## The ruling

Before this gate, a merge whose diff held no source file reached the INV-1
sites in `orchestrator/src/orchestrator/verify.py::_run_scoped_verification_body`.
Those sites emit `trivial_pass_escalated(resolution='full_gate')` and run the
whole gate, about 35 to 40 minutes on dark-factory. A comment-only `.py` diff
ran the whole gate as well. Because a comment fix cost a full gate, policy left
stale pins and drifted docstrings alone until a code change touched their
file.

- **R4, 2026-09-11.** The merge gate may take a narrow command set for two diff
  classes, `docs_gate` and `comments_gate`, provided that:
  - the classifier is positive;
  - the command set is non-empty;
  - evidence absence stays on the full gate;
  - the task 2823 red-main precheck and the task 2838 config-diff escalation
    are kept.
- **Amended 2026-10-09.** The docs allowlist is `plans/*.md`, not `plans/**`,
  because `shared/tests/test_capability_manifest.py` reads the `plans/*.yaml`
  manifests. This amendment also kept FIFO order; 2026-11-20 replaced that
  part.
- **Amended 2026-11-02.** The allowlist admits the stamped sidecar
  `plans/*.capability-manifest.yaml` and `skills/**/*.md`. A PRD family (PRD
  `.md`, capability manifest and sidecar) is the unit this gate exists for.
- **No shadow, 2026-11-19.** Dark-factory adopts the gate when this task lands.
  There is no narrow-vs-full comparison run. A red main caused by a docs or
  comments merge is debugged directly from the main-tip sweep's finding and
  the merge's `merge_gate_resolution` event. Since the sweep's retirement
  (Leo, 2026-11-29, esc-10458-1; code removed by task 12492) the finding comes
  from the reactive main-health probe
  (`orchestrator/src/orchestrator/merge_lane/main_health_probe.py`) on the
  next failing merge verify.
- **Amended 2026-11-20.** Three changes:
  - Queue order belongs to the docs lane, task 10996 (see
    [The docs merge lane](#the-docs-merge-lane-task-10996)). This gate adds no
    order bypass of its own.
  - The gate-delta re-verify, task 6661, reuses this gate's command set on a
    rebased tree (see
    [The re-verify gate's docs-class main delta](#the-re-verify-gates-docs-class-main-delta-task-6661)).
  - Direct-to-main docs commits ended when migration task 8260 landed: docs
    reach main through the merge queue, and a direct commit is for a red-main
    fix only (CLAUDE.md §"Working in the main checkout").
- **Amended 2026-12-21 (task 14035; Leo's ruling 2026-12-14).** A docs-lane
  request rides the code pipeline while it is busy: a chain link or batch
  member, verified by the full gate on any leased host. Only a docs request
  picked while the lane is idle lands inline on the docs gate (see
  [The docs merge lane](#the-docs-merge-lane-task-10996)).
- **Amended 2026-12-14/landed (task 14033; Leo's ruling 2026-12-14).** A narrow
  decision runs on the host its verify leased, remote included. The plan rides
  the wire spec, and a remote verdict counts only with per-command evidence of
  the plan it was sent. That evidence replaces the local-only rule that guarded
  incident 966f23a6 (see
  [Where it sits in the merge lane](#where-it-sits-in-the-merge-lane)). The
  idle docs landing takes the fastest free host instead of waiting for local,
  and the task-6661 docs-delta check runs on the host the parked head holds.

## The two classes

The classifier reads the real tree delta `base..merge_sha` from git:
`orchestrator/src/orchestrator/narrow_gate_delta.py::classify_tree_delta`
runs `git diff --raw --no-renames` and reads blobs with `git cat-file`. It never
reads `MergeRequest.task_files`, because that list is the plan's declared files,
not the change. A task that declares only docs but changes code must not be
narrowed.

The rules are in `orchestrator/src/orchestrator/narrow_gate_class.py`:

- **`docs_gate`**: every changed path matches a `narrow_merge_gate.docs_paths`
  glob (`::is_docs_path`). The match is a full match on the repo-relative path
  (`::matches_path_glob`). `*` and `?` stay within one path segment, and a `**`
  segment spans any depth. So `*.md` matches only root-level Markdown and never
  `fused-memory/.../prompts/stage1.md`. `::classify_docs_change` applies this
  class on its own.
- **`comments_gate`**: every changed path is either a docs path or an existing
  source file whose suffix has a comments-only predicate that accepts it.
  `::classify_change` decides both classes. There are two predicates:
  - `.py`, `::python_comments_only`. Both sides parse, their `ast.dump`
    matches once the leading string statement of every module, class and
    function body is dropped, and the shebang and coding cookie are unchanged.
    Comments never reach the AST, so they are stripped by parsing.
  - `.rs`, `orchestrator/src/orchestrator/rust_tokens.py::rust_comments_only`.
    Both sides are lexed into a token stream (words, literals, punctuation)
    in which every run of whitespace and comments (line, nested block and doc
    comments) collapses to one separator, and the streams must be equal. The
    amount of whitespace is ignored, but whether two tokens are separated is
    not: `a/*c*/b` equals `a b`, while `ab`, `a :: b` for `a::b` and `1 . 0`
    for `1.0` are code changes. Attributes whose whole path is `doc`
    (`#[doc = …]`, `#![doc(…)]`, bare `#[doc]`) are stripped like doc
    comments; `#[cfg_attr(…, doc = …)]`, `#[docs]`, `#[doc_cfg]` and the raw
    identifier `r#doc` stay code. Any lexing doubt, such as an unterminated
    comment, string, raw string or char literal, or a shebang line, keeps the
    full gate.
- **`full_gate`** is everything else. The first miss is recorded as a
  structured `::MissReason`:
  - a deletion, or a rename (which `--no-renames` splits into a deletion and an
    addition);
  - a mode change, or a path that is not a regular file;
  - an unnormalised path;
  - a non-docs path whose suffix has no comment predicate. Only `.py` and `.rs`
    have one, so `.yaml`, `.toml`, `.json` and `.sh` all miss;
  - a new `.py` or `.rs` file, or one that is not UTF-8 on either side;
  - an empty or unreadable delta.

YAML, TOML, JSON, shell scripts and prompt files are not docs, wherever they
sit. They take the full gate because tests read them. `docs/` holds
machine-read yaml and json too (`docs/legibility/legibility.yaml`,
`docs/legibility/census-state.json`), so dark-factory's allowlist admits only
`docs/**/*.md` there, and `tests/scripts/test_narrow_merge_gate_policy.py`
pins that boundary.

## What the narrow gate runs

`orchestrator/src/orchestrator/narrow_gate_plan.py::narrow_gate_plan` builds
the command set in one of two forms, chosen by whether any module is
registered. Each form vouches for exactly one comment language: the module form
for `.py`, the global form for `.rs`. A changed path that a comment predicate
checked in any other language gives `EMPTY_COMMAND_SET`, so dark-factory's few
tracked `.rs` files never narrow to a plan with no Rust check, and a
comments-only `.py` in a Rust project never narrows to clippy alone.

### The module form

For each registered module it runs one FILE_SCOPED pytest run, over two sets of
tests:

- the module's whole-tree guard family: every test module carrying the
  module-level `pytest.mark.whole_tree_guard` marker. Its single home is
  `shared/src/shared/whole_tree_guard_family.py`. The census in
  `shared/src/shared/testing_repo_wide_tests.py` fails any test module that
  reads the repository beyond its imports but is not a member, and any that
  walks a tree without a registered sweep ceiling. The census is a
  floor, not a proof of completeness: it sees only the reads a module spells
  itself (see Accepted residual risk);
- the consumer tests of every touched behavioural artifact, from
  `orchestrator/src/orchestrator/verify_artifact_consumers.py::BEHAVIOURAL_ARTIFACTS`.
  An artifact whose consumer is a whole suite gives that module its full suite.

Each FILE_SCOPED pytest run is the module's own `test_command` with its targets
replaced and every flag kept, `-n auto --dist loadgroup` included (task 14032).
`orchestrator/src/orchestrator/verify_plan.py::scope_prefix_to_keyword` says
when it falls back to truncating the command at `pytest` instead.

The family already holds the document-reading guards the ruling named, such as
the design-invariants consistency suite, the capability-manifest suite, the
codebook guards, cited-test-class drift, the line-pin policy and the source
measures. No suite list is kept in yaml, where it would drift.

`comments_gate` also runs the module's `lint_command` (ruff) and
`type_check_command` (pyright), scoped to that module's changed `.py` files.
Both tools read comments (`# noqa`, `# type: ignore`).

The command set is never empty. If a changed `.py` belongs to no module, or
nothing would run, `narrow_gate_plan` returns None and the merge takes the full
gate with `EMPTY_COMMAND_SET`.

`docs_gate` runs no ruff. ruff 0.15.9 given a `.md` path warns "No Python files
found under the given path(s)" and exits 0, so running it would only make the
set look non-empty.

### The global form

A project with no `module_configs`, such as Reify, declares its narrow commands
in `narrow_merge_gate.global_commands`
(`orchestrator/src/orchestrator/narrow_gate_config.py::NarrowGlobalCommands`):
a `docs` set and a `comments` set, each a test, lint and type-check slot. The
project is their single home. Dark-factory hard-codes no project script or cargo
invocation, and `global_commands` is ignored while any module is registered.

- **`docs_gate`** runs the docs set verbatim, each slot FULL_SUITE.
- **`comments_gate`** runs, per slot, the docs command `&&` the comments
  command, so it is the docs gate plus the comments checks by construction. A
  comments command carrying `--workspace` is rewritten to `-p <crate>` for the
  crates owning the changed `.rs` files
  (`orchestrator/src/orchestrator/verify_cmd.py::cargo_scope`); any other
  command runs verbatim. A slot whose comments command was rewritten to
  crates is FILE_SCOPED to those `.rs` files. Every other slot, whether it
  holds only the docs command or a verbatim comments command, runs project-wide
  and is FULL_SUITE.
- The crate map is read from the merge worktree on every `comments_gate`
  decision, uncached
  (`orchestrator/src/orchestrator/cargo_scope.py::read_workspace_crates`). A
  merge worktree is re-decided in place after a rebase, and a stale map could
  scope clippy to the wrong crate.
- An empty slot is SKIPPED. A `.rs` file outside every crate, an empty
  comments set under `comments_gate`, or a plan in which nothing would run
  gives `EMPTY_COMMAND_SET`.
- The runs carry the empty module prefix, the existing sentinel for global
  commands, and execute as one `ModuleConfig(prefix='')` built by
  `narrow_gate_plan.py::global_form_module_config`. They keep the `pytest:`,
  `lint:` and `pyright:` reason prefixes that map a run to its executor slot,
  whatever tool the slot runs.

Some checks read comments, so a project's comments set must run them: Reify's
PTODO, nan-safe and trampoline checks read `// ptodo:allow`-style escapes, as
ruff and pyright read `# noqa`.

## Where it sits in the merge lane

- **Decision.** `orchestrator/src/orchestrator/verify.py::narrow_merge_gate_decision`
  decides on the dispatcher, once per in-flight verify
  (`orchestrator/src/orchestrator/merge_lane/post_merge_verify.py::_PostMergeVerify._merge_gate_decision`).
  Only the lane's in-flight verify offers it a base:
  `orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._launch`
  passes `narrow_gate_base=item.base_sha`. It offers none to a docs-lane
  request (`inflight_verify.py::_narrow_gate_base`, task 14035): a docs
  request in the pipeline rides the full gate. A history-leg re-verify, and
  any caller whose tree is not one merge onto a base, keeps the full gate.
- **Execution.** A narrow decision runs on the host its verify leased (task
  14033). On the local host it runs through
  `verify.py::run_scoped_verification(narrow_gate=...)`, the same
  plan-to-execution bridge, verify-result cache and archive as any merge
  verify. A remote runs the same bridge on its own checkout:
  - **The wire.** `orchestrator/src/orchestrator/narrow_gate_wire.py::NarrowGateWire`
    rides `verify_runner.py::MergeVerifySpec.narrow_gate`. It carries the
    resolution, the structured plan (a lossless codec of its own, because
    `VerifyPlan.to_dict` drops a command's `tool_version`), the changed paths,
    and the dispatcher's registry entries that the plan executes. A docs-only
    task's spec carries no module commands of its own, so without those entries
    the remote would find no command and silently run the full gate.
  - **The remote's own check.** `verify_runner.py::run_merge_verify_on_worktree`
    installs the wire's entries as the host's registry. Before running, it
    checks with `orchestrator/src/orchestrator/narrow_gate_evidence.py::worktree_miss`
    that its checkout's HEAD is the merge sha and that every planned target is
    on disk. This is incident 83336a32's check, applied by the host that runs
    the plan. On a miss it answers a verdict that carries no narrow gate.
  - **The dispatcher's refusal.** `narrow_gate_evidence.py::remote_verdict_miss`
    accepts the returned verdict only when it ran the resolution and plan it was
    sent (plan identity, either colour). A pass must also carry a green unit per
    planned command, and junit rows showing an executed case for each pytest
    test leg that ran rather than replayed. A miss makes
    `verify_runner.py::RemoteRunner.run_merge_verify` raise
    `RunnerUnavailable(kind='no_verdict')` before any cache settlement. The
    caller benches the host, then re-dispatches the verify or re-runs it on
    local. An unevidenced verdict is never landed. Known residual: not every
    miss is a host fault (a pytest leg that wrote no junit, a red produced
    before the narrow gate attached its plan), yet every miss benches the host
    under the same `no_verdict` kind as a host that answered nothing. A
    systematic miss therefore benches each healthy remote in turn, and the
    reprobe re-admits it only for the next miss to bench it again.
  - **The size limit.** The spec travels as one shell-quoted argument of the
    remote command, capped at `MAX_ARG_STRLEN`. Only the shipped cache view is
    trimmed to fit. A narrow decision whose spec does not leave room for the
    command wrapper and a minimal view
    (`verify_runner.py::merge_spec_fits_one_remote_argument`) verifies on the
    local host instead, with a warning; its `merge_gate_resolution` row names
    `runner: local`. A dark_factory docs-only spec measured about 86 KB of the
    128 KiB argument on 2026-12-23.
  - **No remote cross-check.** The task-2822 cross-check re-runs a remote green
    full gate on local. A narrow pass is not whole-tree evidence (see
    [below](#a-narrow-pass-is-not-whole-tree-evidence)), so there is no full
    suite to compare against. The per-command evidence above is what makes a
    remote narrow verdict trustworthy.
  - **The runner.** On either host,
    `orchestrator/src/orchestrator/verify_runner.py::LocalRunner` skips its
    unscoped typecheck on a narrow verdict.
  - **The workspace override.** At the merge role a narrow plan runs
    ahead of the `merge_verify_workspace` override in
    `verify.py::_run_scoped_verification_body`: that override guards against a
    heuristic file-scoping, while a narrow decision is an explicit,
    evidence-checked ruling. A full or absent decision leaves the override as
    it was.
- **The screen.** The merge pre-verify screen (task 7919,
  `orchestrator/src/orchestrator/merge_lane/screen.py`, manifest
  `scripts/merge_screen.yaml`) still runs at the merger site before the
  in-flight verify, for narrow items too. The narrow gate replaces only the
  in-flight verify's command set, never the screen.
- **The event.** Every decision taken while the gate is on whose verify
  reaches a final verdict emits `EventType.merge_gate_resolution`. A verify
  that raises instead (a remote's `RunnerUnavailable`, a cancellation) lands
  nothing and emits none. The event carries:
  - `resolution`, the gate the verdict actually ran;
  - `decided`, the gate the decision chose. The two differ when the narrow
    plan never reached execution, for example when
    `verify.py::_run_narrow_gate` refuses a plan with no command to run and the
    full gate runs instead;
  - the miss reason and path;
  - the changed paths;
  - `commands`, the narrow verdict's commands
    (`narrow_gate_plan.py::planned_commands`), or null on the full gate. The
    verify-result cache may replay a unit rather than run its command;
  - whether it passed;
  - `base_sha` and `merge_sha`;
  - `runner`, the host whose verdict it is: a remote's name, or `local`.

## What stays on the full gate by construction

- **Evidence absence.** Both incidents behind task 2883 are on the full gate
  by construction:
  - 966f23a6: a remote trivial pass was the sole verdict. A remote narrow
    verdict now counts only with `narrow_gate_evidence.py::remote_verdict_miss`'s
    evidence: the plan it was sent, a green unit per planned command, and
    executed junit cases for each pytest test leg that ran. Anything less is
    `RunnerUnavailable(kind='no_verdict')`, never a pass (task 14033).
  - 83336a32: a 0 ms local pass after a worktree was clobbered (ENOENT).
    `narrow_merge_gate_decision` requires the worktree's HEAD to be
    `merge_sha`, and every present changed path and every registered module's
    test file to be on disk. Otherwise it gives `EVIDENCE_ABSENT`.
- **The 2838 globs and reify's guard.**
  `verify.py::_merge_config_only_diff_forces_full_gate` and
  `verify.py::_verify_pipeline_guard_requires_full_gate` still force the full
  gate, with `FORCED_FULL_GATE`.
- **Any classifier miss**, and **an empty command set**.
- **Any fault.** `narrow_merge_gate_decision` never raises. An unexpected
  error degrades to the full gate with `DECISION_FAULT`.

## A narrow pass is not whole-tree evidence

`verify.py::VerifyResult.is_whole_tree_evidence` is false for a trivial pass and
for a narrow one. Every pass-tail consumer reads that one predicate:

- **The 2823 red-main withholding**
  (`post_merge_verify.py::_PostMergeVerify._withheld_partial_pass`). A narrow
  pass over a known-red main is withheld. Its reason keeps
  `TRIVIAL_PASS_MAIN_RED_REASON_PREFIX` and names the resolution, from
  `verify.py::VerifyResult.partial_evidence_label`.
- **The remote cross-check** (`::_PostMergeVerify._cross_check_remote`). There
  is no full suite to cross-check. This is unchanged now that a narrow verdict
  can come from a remote (task 14033): per-command evidence, not a cross-check,
  is what such a verdict must carry.
- **Baseline seeding** (`::_PostMergeVerify._seed_main_baseline`). A partial run
  never records `merge_sha` as green.
- **The shadow's warm map** (`on_result`). A narrow land stays map-less, so it
  remains in the population whose cold leg
  (`orchestrator/src/orchestrator/merge_lane/shadow.py`) runs the complete suite.
- **Amended 2026-12-23 (task 12439).** A pass over a known-red main is not
  withheld for a red the known-red book owns, and a pass over a known red or a
  subset pass is never withheld. `verify.py::VerifyResult.ran_a_suite` is what
  `on_result` and the cross-check read; `is_whole_tree_evidence` now gates only
  baseline seeding.

## Trains and queue order

Docs and comments items never join a train, which would make them pay the full
gate they were routed away from. `narrow_gate_delta.py::train_exclusions` is
the rule's one home, and it reads no git while the gate is off. Both train
formers take their ids from it:

- **The workflow's train former.** Its anchor is the forming task itself, so it
  passes the ids to
  `orchestrator/src/orchestrator/merge_lane/train_selection.py::select_train_members`
  as `excluded=`. An excluded anchor forms no train, and an excluded candidate
  is skipped.
- **The worker's coalesce pass.** Its anchor is only the head of its buffer.
  The pass drops narrow items in its audited exclusion split, with reason
  `merge_lane/worker.py::COALESCE_EXCLUDED_NARROW_MERGE_GATE`, before it picks
  an anchor. A docs-only head therefore still lets the code singles behind it
  form a train.

Queue order is the docs lane's, described next.

## The docs merge lane (task 10996)

The queue, not the submitter, puts a docs-only request in the docs lane. That
lane is picked after the high lane and before the normal lane:
`orchestrator/src/orchestrator/merge_lane/types.py::MergeLaneName` declares the
lanes in pick order, high, docs, normal.

- **Assignment at intake.** Every request passes
  `orchestrator/src/orchestrator/merge_lane/intake.py::enqueue_merge_request`.
  There `orchestrator/src/orchestrator/merge_lane/lane_assignment.py::assign_queue_lane`
  classifies the branch's own change, `merge-base(main, tip)..tip`, with
  `narrow_gate_delta.py::classify_branch_docs_change`. That function applies
  only `narrow_gate_class.py::classify_docs_change` and reads no blobs.
  - A docs-only request submitted to the normal lane is placed in the docs lane.
  - A high request stays high.
  - A comments-only or code request stays where it was submitted.
  - A classifier miss or a git fault reads as not docs-only.

  `merge_queued` records `lane_assigned_by` (`queue` or `submitter`) and
  `submitted_lane`.
- **No submitter names it.**
  - `merge_request(lane='docs')` is refused with code `queue_assigned_lane`.
  - `metadata.merge_lane: docs` is refused with a WARNING and read as `normal`,
    where intake classifies the request.
  - `merge_relane` moves a docs-lane request to high or normal. It moves a
    request into the docs lane only when intake found it docs-only and the lane
    has not returned it; any other move into docs is refused as
    `not_docs_only`.
- **The landing: two routes.** The busy/idle rule,
  `orchestrator/src/orchestrator/merge_lane/docs_landing.py::docs_route`, is
  checked once, when the merger picks the request. Another request in flight,
  or a high or normal request waiting in an unhalted lane, means PIPELINE;
  otherwise INLINE.
  - **PIPELINE (the pipeline is busy, task 14035).** The request takes the
    ordinary speculative path: it is merged onto the speculative tip or main,
    and it is a chain link or batch member like any code request
    (`worker.py::SpeculativeMergeWorker.chain_snapshot` takes it as a
    candidate). Its chain is verified by the full gate on whatever host it
    leased: the in-flight verify offers a docs-lane request no narrow base.
    It lands in pipeline order. A batch treats a docs member as a normal
    member, with no docs defect rate of its own, and a red batch's culprit
    scan or its no-scan fallback treats it like any member.
  - **INLINE (the lane is idle).** The request never joins the speculative
    chain: nothing is stacked on it, and it is stacked on nothing.
    `orchestrator/src/orchestrator/merge_lane/docs_landing.py::land_docs_request`
    does four things:
    - it leases the fastest free host by `verify_host_policy`
      (`orchestrator/src/orchestrator/verify_runner.py::HostAllocator.acquire`),
      and waits for the local host only when no host is free
      (`HostAllocator.acquire_local_when_free`). Its docs checks run on the
      host it holds, a remote included (task 14033). While it waits,
      `get_merge_queue` shows the request as `awaiting_host`. A remote that
      gives no usable verdict (`RunnerUnavailable`) is quarantine-released and
      benched, and the landing re-runs the checks on local once, as a train
      falls back, though the landing waits for the local slot rather than
      running unleased
      (`orchestrator/src/orchestrator/merge_lane/docs_landing.py::_LandingHost`);
    - it merges onto the main tip;
    - it decides the gate on that real merge with
      `orchestrator/src/orchestrator/verify.py::narrow_merge_gate_decision`; a
      docs decision runs the docs command set, recorded on the
      `merge_gate_resolution` row with `decided_by='docs_lane'`;
    - it lands through its own CAS loop. When main moves under it, the docs
      gate is decided again on the rebased tree against the new main tip, as a
      fresh docs-lane merge onto that tip would be, and a docs decision re-runs
      the docs checks there.

    A raise or a cancel after the merge still removes the merge worktree. An
    inline landing that has started finishes even if code arrives meanwhile.
- **The cost to the merger.** Only an inline landing holds the merger: the
  host lease, the merge, the docs checks and the CAS run on the merger
  coroutine, as a train's do. Since task 14033 the lease waits only when every
  host is busy, which is rare because the route starts only on an idle lane. It is taken only when nothing is in
  flight and no high or normal request waits in an unhalted lane, so no code
  waits behind it at the pick. Other docs-lane requests may wait behind it, and
  so may code held in a halted lane; code submitted during it waits until it
  ends. A rider costs the merger no more than a code request. Task 12601
  measured this on 2026-12-24 and found it not material: since task 14035, a
  docs request picked with work waiting rides the pipeline, so an inline
  landing delays only code submitted while it runs (the measurement is in that
  task's commit). So the inline landing stays on the merger coroutine, which
  the "Halts" and "Overtaking" bullets rely on.
- **Overtaking.** Neither route overtakes lane code. A rider lands in
  pipeline order. An inline landing starts only when no lane request is in
  flight, and the merger runs it itself, so no lane code is built or dispatched
  while it runs. Main moves under an in-flight code request only from outside
  the lane, for example a red-main commit; its re-verify gate meets that move
  as it meets any other, and where that gate would run the full gate on a
  docs-only move, its docs-class arm below (task 6661) runs only the docs
  checks.
- **Failing closed.** A decision other than docs on the request's own change,
  at the merge or on the rebased tree against the new main tip, returns the
  request to the normal lane at its original age. A main moved by code does not
  return it: the request is re-decided and re-verified with the docs checks on
  the new tip. One
  `merge_docs_lane_returned` event names its `request_id`, `branch`, the miss
  `reason` and `path`. `merge_relane` will not move a returned request back
  into the docs lane. This applies to the inline route. A rider is not
  re-classified: the full gate is its safety.
- **Gate off.** While `narrow_merge_gate.enabled` is false, intake reads no git
  and the docs lane stays empty. A journal-restored docs-lane request is placed
  in the normal lane.
- **Halts.** The operator halt and the restart drain's admission halt hold an
  inline docs landing at three points: once its host slot is granted, before each
  docs verify, and before each advance of main. A held request goes back to
  the docs lane and main does not move. A docs verify already running is not
  killed: its result is discarded at the next point. One window stays open.
  In-process advances of main take turns
  (`orchestrator/src/orchestrator/git_ops.py::GitOps.advance_main`), so the
  last halt check can pass while the docs advance waits for another advance
  to finish. A halt that arrives in that wait does not stop the docs advance.
  Since task 14035 the inline route starts only with no lane request in
  flight, and the merger builds nothing while it runs, so no lane code
  request's advance can be the one it waits for: the window stays open only
  for an in-process advance from outside the pipeline. It is one advance of
  main long. A rider follows the pipeline's halts like any code request.
- **Where the lane shows.** The lane is on `merge_queued`, `merge_finalized`,
  the `merge_heartbeat` head of line, `get_merge_queue` entries and
  `merge_status`'s live answer. `merge_dequeued` records the route as
  `docs_route` (`inline` or `pipeline`; null off the docs lane).

The re-verify gate's use of this command set is described in
[The re-verify gate's docs-class main delta](#the-re-verify-gates-docs-class-main-delta-task-6661).

## The re-verify gate's docs-class main delta (task 6661)

When main moves under a verified request, the CAS rebases the request's tree,
and `orchestrator/src/orchestrator/merge_lane/gates.py::_reverify_rebased_tree`
decides whether the rebased tree needs a fresh verify. Without this arm, every
move the gate cannot skip runs the full gate. In the single-branch lane that
full re-verify is a dispatch of the rebased head, which tears down every verify
stacked on it.

- **Where the arm sits.** It is consulted only on the two arms that would
  otherwise run the full gate: an overlap, and untrusted disjointness
  (`disjoint_untrusted`). The same-tree arm, the trusted disjoint skip and an
  unknown overlap (`overlap_unknown`, where git could not answer) are
  unchanged. `gates.py::_docs_class_or_full_gate` makes the choice.
- **The two deltas.** `orchestrator/src/orchestrator/verify.py::rebase_docs_gate_decision`
  gives the docs gate only when `narrow_gate_class.py::classify_docs_change`
  admits both:
  - the intervening main delta, `rebased_from..rebased_onto`;
  - the realized delta, from the verified tree to the rebased tree. This checks
    that the rebased tree is the verified tree plus a docs-class delta, rather
    than trusting the rebase.

  Both deltas are classified first, before anything is read from disk, since
  most moves of main are code and miss there. A docs-class pair then goes
  through the narrow merge gate's own evidence checks and command set
  (`verify.py::_narrow_gate_decision_over_delta`), so it runs the docs command
  set of `narrow_gate_plan.py::narrow_gate_plan`. Its never-raise wrapper is
  its own, with the same contract: a fault degrades to the full gate.
- **Fail-closed cases.** The arm keeps the full gate, and the gate row records
  the miss as `docs_miss`, when:
  - `narrow_merge_gate.reverify_docs_delta` or `enabled` is off (`disabled`);
  - either delta has a non-docs path, or a deleted or mode-changed one;
  - the delta is a comments-only change, because class B is not admitted;
  - the range is empty or unreadable;
  - the evidence is absent: the merge worktree's HEAD is not the rebased tree,
    or a changed path or a registered module's test file is missing from disk;
  - a 2838 glob or reify's guard forces the full gate;
  - the command set is empty, or the decision faults.
- **Inline, on the head's held host.** The docs checks run inside the parked
  gate, through `orchestrator/src/orchestrator/merge_lane/verify_dispatch.py::VerifyDispatcher.gate_inline_verify`
  and `post_merge_verify.py::run_post_merge_verify(decided_gate=...)`, never as
  a `ReverifyDispatch`, so no successor is torn down. The parked head keeps its
  lease through the gate, and the check runs on that host, a remote included
  (dispatch facts `gate_on_head_host`, task 14033). A remote that gives no
  usable verdict is benched by name and the check re-runs on local, unleased;
  finalize still releases the head's lease. A history leg runs on local, as
  before. A pass clears as `GateClearance.docs_delta`. A red check is an ordinary failed re-verify.
  Trains run the same arm inline.
- **The records.** The `merge_reverify_gate` row is written before the check
  runs. A docs-class row carries `reason: docs_delta`, `reverify: true`,
  `full_gate: false`, `docs_paths` and `docs_paths_total` (the classified
  paths, bounded like `overlap`), and `docs_commands`, the command set the
  check runs. It also names the full-gate arm it replaced, `docs_replaced`
  (`overlap` or `disjoint_untrusted`), and keeps that arm's `overlap` paths or
  `blockers`, so the row still shows that the branch and main edited the same
  docs file. Every row carries `full_gate`, `docs_miss` and `docs_replaced`.
  The check's own `merge_gate_resolution` event carries its changed paths,
  commands, verdict and `duration_ms`, the wall time of its dispatch attempts.
  Its `base_sha` is the verified tree, where the classified delta starts, and
  its `decided_by` is `reverify_gate`. Every `merge_gate_resolution` event now
  carries `duration_ms` and `decided_by`; a gate the merge verify decided
  itself is `merge_verify`, with `base_sha` the main it was built on.
- **Stacked verifies are kept.** The pre-rebase commit is recorded dead
  (`DeadBaseSite.GATE_REBASED`) before the gate runs. Once the head lands on a
  `docs_delta` clearance,
  `orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._land_advanced_candidate`
  releases the commits it superseded (`LandingCandidate.docs_superseded`)
  through
  `orchestrator/src/orchestrator/merge_lane/dead_base_ledger.py::DeadBaseLedger.release_landed_modulo_docs`.
  A successor built on one keeps a passing verdict at adoption, and its own
  CAS rebase re-gates the same docs-class delta, so a code move in between
  still sends it to the full gate.
  - A red verdict on a released commit is still voided and re-merged, as
    before the release
    (`worker.py::SpeculativeMergeWorker._adoption_void_link`). Nothing
    re-checks a red, and the docs move may be what cures it: docs-reading
    detector suites are exactly the checks a docs delta can turn from red to
    green. The ledger keeps a released commit's killer for that reason, and
    for the `verdict_voided` row.
  - The release waits for the head's landing. If the head never lands, a
    successor's rebase would carry the head's commits onto main, which is the
    phantom INV-3 guards against.
  - The commit leaves the ledger itself, so every INV-3 reader agrees, rather
    than one reader being special-cased.
  - Consecutive `docs_delta` clearances accumulate. Any other clearance resets
    the list, and the successors of that head keep INV-3's void.
  - While the docs check runs, the successor's base is still dead, so the
    INV-3 report in `two_layer_invariants` lists it. The report then says the
    base is released if the head lands through a docs-class gate
    (`worker.py::SpeculativeMergeWorker._dead_link_break`); it clears once the
    head lands.
- **Backstops.** The landed tree, the verified tree plus the docs delta, was
  checked after the fact only by the main-tip sweep. The sweep was retired
  (Leo, 2026-11-29, esc-10458-1; code removed by task 12492), so a red landed
  tree now surfaces at the next merge verify that fails on it, which spawns
  the main-health probe
  (`orchestrator/src/orchestrator/merge_lane/main_health_probe.py`). The both-hosts drift
  check (`orchestrator/src/orchestrator/merge_lane/drift.py`) and the shadow
  compare run on the candidate's verified commit, which for any rebased
  landing is the pre-rebase tree: it already passed the full gate and never
  reached main.

## Accepted residual risk

Docstrings count as comments, although `__doc__` is visible at runtime: MCP tool
descriptions and argparse help are built from it. The modules each MCP server
serves its tool descriptions and instructions from are registered in
`orchestrator/src/orchestrator/verify_artifact_consumers.py::BEHAVIOURAL_ARTIFACTS`,
with that server's description-budget test as consumer. A comments-only change
to one therefore runs that test, both in the narrow set and at the task leg
(task 14408). What stays residual is argparse help, and any other test that
pins a docstring's wording: a comments-only merge can change that text without
the test that reads it in the narrow set. The backstops are:

- the task-role verify the branch already passed. It runs only the touched
  tests, the guard family and the registered consumers, not the importers:
  task 10001's docstring-only change to fused-memory `tools.py` passed both
  its task-role verify and `comments_gate` while overrunning its description
  budget, and main stayed red until task 14405 shortened it;
- the whole-tree guard family in the narrow set;
- the main-tip sweep, until its retirement (Leo, 2026-11-29, esc-10458-1;
  code removed by task 12492). The main-health probe on the next failing merge
  verify (`orchestrator/src/orchestrator/merge_lane/main_health_probe.py`) now
  takes this place;
- the shadow's cold leg over map-less lands.

A Rust doc comment is likewise visible beyond rustdoc. Doctests run only if the
project's comments set runs `cargo test --doc`, which scopes them to the touched
crates, and derive macros such as clap or schemars turn doc comments into
runtime help text and schema descriptions, which no narrow check sees. The same
backstops apply.

The global form has no counterpart of the module form's whole-tree guard
family: it runs only the commands the project declares. Some Rust tests read
`.rs` source as data, and a change `rust_comments_only` accepts can turn them
red while the narrow set never runs them. Reify has three kinds:

- trybuild snapshots (`crates/reify-eval-core/tests/must_not_compile/*.stderr`)
  pin line and column positions such as `async_closure_section.rs:4:13`, and
  quote `crates/reify-eval-core/src/cx.rs` lines verbatim. An added comment
  line shifts the positions, and a trailing comment changes a quoted line;
- `crates/reify-kernel-fidget/src/kernel.rs` tests read
  `include_str!("kernel.rs")`;
- `crates/reify-audit/tests/git_ops_shape.rs` reads `../src/git_ops.rs`.

Unlike `python_comments_only`, which parses the head, the Rust predicate does
not prove that the head still compiles. A doc comment or `#[doc]` attribute can
break the build:

- a dangling `///` with no item after it (E0585);
- a `//!` or `#![doc]` where an inner attribute is not permitted (E0753);
- `unused_doc_comments` under `-D warnings`;
- a changed `#[doc = include_str!(path)]` path.

So a project's global comments set must compile the touched crates, as
clippy does. Self-reading sources and trybuild directories must be forced to
the full gate, either by `git.merge_config_only_full_gate_globs`, which the
narrow decision matches against every changed path, or by the project's
`scripts/verify-pipeline-guard.sh`. Whatever a project leaves unforced, only
the main-tip sweep caught. Since the sweep's retirement (Leo, 2026-11-29,
esc-10458-1; code removed by task 12492) it surfaces only when a later merge
verify fails on it and the main-health probe
(`orchestrator/src/orchestrator/merge_lane/main_health_probe.py`) confirms main
is red. Reify's heavy debug-profile tests are reify task 10837.

The guard family itself is only as complete as its census. A repo-reading test
that reaches the tree through a helper imported from elsewhere is invisible to
`shared/src/shared/testing_repo_wide_tests.py`, so it can stay out of the
family and out of the narrow set. The same backstops apply.

## Kill switch

`narrow_merge_gate` is a green-tier, hot-reloadable section
(`orchestrator/src/orchestrator/narrow_gate_config.py::NarrowMergeGateConfig`).
To roll back, set `narrow_merge_gate.enabled: false` in
`dark-factory-orchestrator.yaml` and apply it with
`mcp__escalation__reload_config`. No restart is needed. The code default is off.
`narrow_merge_gate.reverify_docs_delta: false` rolls back only the re-verify
gate's docs-class arm, and it too defaults off.

## Reify adoption

Reify adopts the gate through its own yaml, as reify task 11729, which depends
on task 11763. A dark-factory branch cannot commit to the reify repo.

- **The sweep backstop held.** The main-tip sweep was this class's post-merge
  backstop. Reify task 7423 observed it complete and is done (merged
  `a37863385e`), so that condition was met. The sweep has since been retired
  for every project (Leo, 2026-11-29, esc-10458-1; code removed by task 12492):
  the reactive main-health probe
  (`orchestrator/src/orchestrator/merge_lane/main_health_probe.py`) now catches
  a red main on the next failing merge verify, and reify's heavy debug-profile
  tests are reify task 10837. The ticket still asks for one re-run of
  reify's sweep-observation check before enabling, and that re-run can no
  longer happen: with the sweep's code removed there is nothing to observe.
  The reify ticket's owner must replace that precondition, for example with
  an observed main-health probe run or with reify task 10837's heavy-test
  coverage, before enabling.
- **Its commands are project-declared.** Reify has no `module_configs`, so it
  uses the global form. Its `scripts/verify.sh` forces `--scope all` under
  `DF_VERIFY_ROLE=merge` (contract C2), and `hooks/project-checks` runs
  `--scope staged`, which reads an index that is empty in a merge worktree, so
  it would pass vacuously. Neither transfers as a narrow command, so Reify
  chooses non-vacuous ones in `global_commands`, including its comment-escape
  checks in the comments set.
- **`.claude/**/*.md` stays out of Reify's allowlist.** Rust test sources read
  it (`crates/reify-audit/tests/skill_registration_parity.rs` and more than
  fifteen others), and the docs set cannot run those cargo suites cheaply.
- **Its comments set compiles, and source-reading tests are forced to the full
  gate.** The comments set must include clippy over the touched crates, which
  catches a doc comment that breaks the build. These must go to the full gate
  through `git.merge_config_only_full_gate_globs` or reify's verify-pipeline
  guard (see [Accepted residual risk](#accepted-residual-risk)):
  - the trybuild directory `crates/reify-eval-core/tests/must_not_compile/`,
    and `crates/reify-eval-core/src/cx.rs`, which its snapshots quote;
  - the sources tests read as data, such as
    `crates/reify-kernel-fidget/src/kernel.rs` and
    `crates/reify-audit/src/git_ops.rs`.

  The census of such tests is Reify's, made before it enables the gate.
- **`merge_verify_workspace: true` no longer hides the decision.** Reify keeps
  that setting; the narrow plan now runs ahead of it (see
  [Where it sits in the merge lane](#where-it-sits-in-the-merge-lane)).

## The harness gate's log mode (task 5417)

Ruling R13-D10 asks whether reify merges that change only its test harness
could take a cheaper "harness gate". Before any such gate exists, the lane
records evidence in log mode only. Milestone 5418 reads that evidence and
decides whether to deploy. Nothing here changes a verdict, a gate or a config
flag: the full gate runs as before, and its verdict is written on the row.

`orchestrator/src/orchestrator/merge_lane/harness_gate_would_take.py::record_would_take`
reads the merge's real tree delta, `narrow_gate_base..merge_sha`, the one the
docs gate classifies, and emits a row only when `classify_harness_delta` finds
every one of its checks holds. Those checks run cheapest first and stop at the
first that fails:

1. The delta is not empty.
2. No path is one `narrow_gate_class.py::shape_miss` rejects (deleted,
   mode-changed, unnormalised), and every path is admitted by the manifest.
   The manifest is reify's own `scripts/harness-lane-paths.txt` (reify:9057):
   fnmatch globs, `#` comments, `!` exclusions. With no manifest, nothing is
   recorded.
3. Every path is a file on disk.
4. `scripts/verify-pipeline-guard.sh --list` runs cleanly and names none of
   the paths.

Check 4 reads "the guard says no" as "no changed path is in `--list`". The
literal `requires-full-gate` answer also applies #5256's `tests/infra/*`
glob, and that would exclude every harness test change, which is the rule
this lane exists to override. The literal answer and the path it matched are
still recorded on every row (`classifier.guard_requires_full_gate`,
`guard_match`), so 5418 can apply the strict reading.

The row is recorded on the dispatcher, beside `merge_gate_resolution`, by
`merge_lane/post_merge_verify.py::_PostMergeVerify._record_harness_would_take`.
Remote verdicts therefore count. Only verifies that carry a `narrow_gate_base`
and no history leg are recorded: the set whose gate the docs gate decides, read
from the one property `_PostMergeVerify._own_gate_base`. Any failure is logged and the row dropped,
because it must never cost a merge.

`full_gate.red_class` is `green`, `skipped_class` (any nextest or libtest
failure), `run_class` or `undetermined`. `run_class` means `run_all` members
are named, no nextest or libtest test failed, the gate did not time out, and
every failing leg recorded a test failure. Any other red is `undetermined`: a
timeout, a lint or infra leg, unrecorded leg categories, `(partial)`. The
adoption bar is zero skipped-class reds, so attribution errs toward
`skipped_class` and `undetermined`, never toward `run_class`. Read-out: `event_type='merge_gate_would_take' AND
data.would_take='harness_gate'`, deduped by `merge_sha`.
