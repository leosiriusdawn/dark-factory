# confusion census 2026-12-15

Project: dark_factory

## Method

```yaml
run_id: census-dark_factory-20261215
as_of_sha: 14382f460bb00d9eb323bb9f5e746d101b2095bb
since: d9c692d93d5927c4ab741b543508db81f6c66125
evidence:
  window:
  - '2026-11-15T00:00:00+00:00'
  - '2026-12-15T00:00:00+00:00'
  sessions_enumerated: 25244
  skipped_coded: 1080
  skipped_zero_signal: 18240
  mined: 40
  ledger_rows: 1236
verification:
  confirmed: 1
  weakened: 0
  refuted: 11
  unverified: 0
cost:
  miner_calls: 40
  verify_calls: 16
  synthesis_calls: 1
  probe_calls: 3
  embedding_calls: 1
  wall_clock_secs: 902.608
inputs_consumed:
- review-dark_factory-20261009
- hotspot-survey-dark_factory-20261009
- review-all-dark_factory-20261008
extra:
  inputs_consumed_note: null
  screened:
    title: 0
    session: 0
    key: 0
    cross_instrument: 0
  attached: 0
  adjudicated: 10
  ledger_created_this_run: false
  ledger_state: ok
  ledger_pruned: 170
  ledger_error: null
  verify_normalisations:
    anchor_rewritten: 0
    anchor_from_remediation: 0
    anchor_from_title: 0
    tag_dropped: 0
    severity_missing: 0
    severity_substituted: 0
    severity_reason_missing: 0
    route_defaulted: 0
    remediation_rejected: 0
    reason_missing: 0
  reverify:
    due: 4
    offered: 4
    gone: 2
    present: 2
    inconclusive: 0
    deferred: 0
  slug_rejections:
    count: 0
    values: []
    values_omitted: 0
```

## Saturation

- batches: 2
- stop reason: saturated
- operator batch cap: 50 batch(es) (not reached -- mining stopped by: saturated)
  - batch 0: dup_rate=0.90 (total=20, succeeded=20, failed=0, saturated=True)
  - batch 1: dup_rate=1.00 (total=20, succeeded=20, failed=0, saturated=True)

## Screened

- per rule: title 0, session 0, key 0, cross_instrument 0
- inputs consumed: review-dark_factory-20261009, hotspot-survey-dark_factory-20261009, review-all-dark_factory-20261008

## Adjudication

- model text-embedding-3-small; attach at cosine >= 0.9, cluster at >= 0.85; at most 10 queue cluster(s) per run
- embeddings: 1 request(s), 21 embedded, 1112 cached, 15 pruned
- queue depth: 1015 pending candidate(s) in 1015 cluster(s)
- processed this run: 10 cluster(s), 10 candidate(s)
- verified: "Offline-lane pass detector files a missing-dependency import failure as an unconfirmable test verdict" (cand-20261214-4) for 1 candidate(s) across 1 session(s)
- rejected: "Agent passes sub-agent task IDs to t3_background_wait, which only accepts background commands or Monitors, returning task_not_found" (cand-20261214-3) for 1 candidate(s) across 1 session(s)
- rejected: "Glob search scoped to the main checkout root instead of the task worktree times out, after a worktree-relative Grep path already missed" (cand-20261214-2) for 1 candidate(s) across 1 session(s)
- rejected: "Repo instructions (CLAUDE.md) point to a nonexistent docs path, burning single-turn judge sessions" (cand-20261214-1) for 1 candidate(s) across 1 session(s)
- rejected: "Docstring misstates in_process_lock lifetime: held but unreferenced locks are dropped, so a second acquirer gets an unlocked lock" (cand-20261213-4) for 1 candidate(s) across 1 session(s)
- rejected: "Interpreter run with -S (no site-packages) imports a module that requires pydantic, producing ModuleNotFoundError rediscovered by failure" (cand-20261213-3) for 1 candidate(s) across 1 session(s)
- rejected: "Warm-lane GC reclaim runs concurrently with verify and deletes binaries mid-run, producing false 'No such file or directory' failures" (cand-20261213-2) for 1 candidate(s) across 1 session(s)
- rejected: "Background-wait tool's parameter name and thread-scoped ID rules are not discoverable, so waits are guessed and rejected" (cand-20261213-1) for 1 candidate(s) across 1 session(s)
- rejected: "Repo documentation asserts test-config scoping that the code contradicts, sending new test-package authors to the wrong conftest.py" (cand-20261210-2) for 1 candidate(s) across 1 session(s)
- rejected: "Scripted heredoc file edit asserts exact-match old text that the agent did not read, so the edit fails on zero matches" (cand-20261210-1) for 1 candidate(s) across 1 session(s)

## Verification

- handed all 2 novel cluster(s) to the verifier; operator verify cap: 150 (not reached).

## Origin x Manifestation Matrix

| origin \ manifested | recon |
| --- | --- |
| verify | 1 |

## Synthesis

- applied: 0 phase refinement(s) to 0 cluster(s) and 0 new entr(ies); 0 correction(s) applied, 0 skipped
- standing, no new evidence: 99
- invariant violations this run: none
- unkeyed entries re-observed: 3

### New

- fk-a1fdb3bf95d4 "Offline-lane pass detector files a missing-dependency import failure as an unconfirmable test verdict": In orchestrator/src/orchestrator/offline_lane_confirm.py::confirm, a red detect with a non-numeric outcome and no parsed failures returns Unconfirmable(DETECT_RED_NAMED_NO_TEST, str(detect.returncode)). A qdrant-integration pass that exits rc=4 on a ModuleNotFoundError in fused-memory's conftest has no failing test nodes, so it takes that branch. Against heuristic 1, informative names, the reason name says a red run named no test while the observed run never got past collection. Against heuristic 12, structured data instead of meaningful strings, the only detail carried is the return code as the string '4', and the import-error line stays in detect.log. Against heuristic 3, carefully factored orthogonal dimensions of variability, an environment or collection failure and a test-level outcome share one reason value, with no separate reason for the former. The observed cost is contained: the verdict is mislabelled and the next agent has to open detect.log, but nothing lands wrongly. The parser that fills RunRecord.failures was not checked. This was seen in one session.

### Re-observed

- fk-8dabfa972cc0 "Orchestrated-task sub-agent denied read-only Bash inspection in don't-ask mode, forcing blind guesses while diagnosing a verify failure" (gained 69c643c0-52a2-4b70-9d6b-eafda6978d30): no change stated
- fk-f1449a2f494f "Recon agent repeatedly calls count_memories_by_metadata with undeclared 'metadata' argument instead of declared 'filters'" (gained bfd0f73e-c440-4c23-bc9f-0c4efca97f47): no change stated
- fk-d3c1fe2ee2c0 "Landed-outbox entries carry non-integer task ids such as 'main-sweep-<hash>', but ad-hoc forensic probes cast ids to int" (gained 21b15586-acba-42dd-8a36-a7378adb43c9/subagents/agent-a559f4512ec9274ac): no change stated
- fk-96c0ff94a356 "Digest not_found signal fires on command-not-found text quoted from documentation prose rather than an actual failed command" (gained f9408935-2a71-48f9-b7d4-b1174d1d34a0, c05201cb-be0e-4afc-8b38-c2e1fa494c8e/subagents/agent-a49e40f451976d320, c62a2707-5be7-48f3-adb1-f02c38f61ce1/subagents/agent-a94d9fbaf10fe4599): no change stated

### Notes

- unverified: fk-d3c1fe2ee2c0 gained a session this run while its standing status is fixed. Either the fix does not cover the path this subagent took, or the session predates the fix. (evidence: The brief lists standing status 'fixed' and one gained subagent session for this key. It gives no session date and no content from that session, so the two readings cannot be told apart here.)
- unverified: The verdict on fk-a1fdb3bf95d4 rests on the branch in confirm alone. Whether a collection-time ModuleNotFoundError really leaves RunRecord.failures empty depends on a parser the verifier did not read. (evidence: The verdict reason states: 'I did not check the parser that fills RunRecord.failures.')
- unverified: The brief carries no per-session evidence for any of the four re_observed findings, so no severity, verdict or phase change is proposed for them. The unknown origin and manifested phases on fk-96c0ff94a356, and the unknown origin on fk-f1449a2f494f and fk-d3c1fe2ee2c0, stay unplaced. (evidence: Each re_observed entry has verdict null and lists only gained session ids alongside its standing title and cause.)
- unverified: fk-96c0ff94a356 concerns the digest's own not_found signal, and it gained three sessions this run. Not_found-derived candidates in this run's mining may therefore include non-failures. (evidence: The brief shows three gained sessions for this key. Its counts are 40 mined, 11 refuted and 1 confirmed, but it does not say which signal produced each refuted candidate.)

## Findings

- area map: briefing review/briefing.yaml; areas dashboard, escalation, fused-memory, orchestrator, repo, sampler, shared; overlay .claude/skills/review-all/project.md; rules `scripts/legibility/**` → `shared`, `scripts/**` → `repo`
- 4 re-observed finding(s) are unverified: the census does not re-verify a catalogued finding, so a sighting this run only appends to its last_seen.

| id | key | area | sub_area | anchor | tags | severity | evidence_source | statement | proposal | verdict | disposition | first_seen | last_seen | supersedes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| entry-cand-20261214-4 | fk-a1fdb3bf95d4 | orchestrator |  | orchestrator/src/orchestrator/offline_lane_confirm.py::confirm | h1, h12, h3, kind:confusion | low | agent-transcripts, present-tree | When a qdrant-integration pass exits rc=4 from a ModuleNotFoundError in fused-memory's conftest, the detector files it as unconfirmable/detect_red_named_no_test. The environment-level import failure is hidden behind a test-level category, so the next agent has to open detect.log to learn the real cause. Verifier: In orchestrator/src/orchestrator/offline_lane_confirm.py::confirm, any non-numeric red detect with no parsed failures (`not detect.failures`) returns Unconfirmable(DETECT_RED_NAMED_NO_TEST, str(detect.returncode)). A collection-time ModuleNotFoundError that exits rc=4 has no failing test nodes, so it lands in that branch. The only detail recorded is the return code ('4'). There is no separate reason for an environment or import failure, so the real cause is only in detect.log. I did not check the parser that fills RunRecord.failures. | In `confirm`, when detect is red with no parsed failures, return a distinct UnconfirmableReason (for example DETECT_COLLECTION_ERROR) that carries the return code and the first import-error line from the detect output, instead of DETECT_RED_NAMED_NO_TEST. | confirmed | filed:14066 | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261214-5 | fk-fa82dc66f026 | orchestrator |  | orchestrator/tests/test_eval_bootstrap_smoke.py | h10, kind:confusion | low | agent-transcripts | A dependency is missing from the orchestrator package's own dependencies, so `cd orchestrator && uv sync` never installs it and verify fails with ModuleNotFoundError. The smoke check (called BUG2) only exercises the interpreter, so it passes without importing the module. An agent reading the green smoke result cannot tell the environment is incomplete, and a later change fails only at verify. Verifier: The cluster describes a defect that task 2876 has already fixed. `orchestrator/tests/test_eval_bootstrap_smoke.py` now has `test_bug2_aiosqlite_missing_fails`. It requires the smoke check to fail naming BUG 2 and aiosqlite when the venv is Python 3.13 but `import aiosqlite` fails. It also has `test_implementer_no_tests_pass_fails` and `test_implementer_cancelled_outcome_fails`, which require at least one implementer cell with outcome done and tests_pass true. So the smoke gate is no longer interpreter-only. `orchestrator/pyproject.toml` depends on `dark-factory-shared[vllm]` and `escalation`, so the shared package supplies the transitive dependency. I did not check which package declares aiosqlite. The smoke gate script itself and `shared/pyproject.toml` were not read. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261213-5 | fk-1e9f2aad106a | orchestrator |  | orchestrator/src/orchestrator/verify_runner.py::REMOTE_TOOL_PATH_PRELUDE | h11, kind:confusion | low | agent-transcripts | The sync step runs over ssh with a PATH that omits ~/.local/bin, and the laptop's only uv lives there. The command exits rc=127 with 'uv: command not found', SyncOutcome becomes ok=False, and the runner is benched. The failure looks like a missing install rather than a PATH-prefix problem, and an agent had to verify it read-only over ssh to find the real cause. Verifier: The tree already guards against this. `orchestrator/src/orchestrator/verify_runner.py::REMOTE_TOOL_PATH_PRELUDE` is `PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"`. Its comment says a non-login ssh shell lacks the uv installer's ~/.local/bin. Both remote ensure/sync ssh invocations (around lines 1844 and 1908) prefix their remote command with it, and tests in `test_verify_runner.py` (task 7097) assert `$HOME/.local/bin` is in the remote command. A grep found no `SyncOutcome` symbol in source, only in plans documents. The rc=127 sighting therefore describes a past state, or a code path outside this tree. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261214-3 | fk-446ca0ba6bf6 | repo |  | slug:t3-background-wait-subagent-ids | h1, kind:confusion | low | agent-transcripts | The t3_background_wait tool rejects IDs from Subagent/Agent-tool/Workflow runs and delegate_task, but the agent passed four such IDs and got an OrchestratorMcpFailure instead of a wait. The tool's routing boundary is not visible from the call site. Verifier: The t3_background_wait tool is an external MCP tool (mcp__t3-code__) that this tree doesn't contain. The cluster describes how that tool behaves and how its error message reads. That isn't an observable fact about the tree. The only matches for the tool name are in confusion-census plans, test fixtures and codebook entries, which record earlier sightings of the same confusion. No file in the tree produces, teaches or fails to guard against it, so no remediation applies. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261214-2 | fk-eefaca92ebd4 | repo |  | CLAUDE.md | kind:confusion | low | agent-transcripts | The agent's cwd is the task worktree (.worktrees/13850), but its Glob call searches the whole /home/leo/src/dark-factory tree, which is the main checkout and much larger. The broad recursive search exceeds the 20-second limit, and the timeout gives no fallback or narrowed path. The agent gets no result and has to retry with a different strategy. Verifier: The Glob timeout is behaviour of the Glob tool (ripgrep with --no-ignore over a tree that holds many worktree copies). That is tooling this tree does not contain, so it is not an observable fact about the tree. The tree's own /home/leo/src/dark-factory/CLAUDE.md, section 'Locating installed code', already says not to run Glob from the main checkout root and gives the alternative `git ls-files -- '*<name>'`. It also says to pass absolute paths to Grep and Glob. The guard exists, so no existing file fails to guard against this. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261214-1 | fk-9c36e1e93a30 | repo |  | CLAUDE.md | h11, kind:confusion | low | agent-transcripts | CLAUDE.md references fused-memory/docs/reconciliation/, which does not exist, and judge sessions auto-load CLAUDE.md, so each spends its only turn trying to read a missing path. Verifier: /home/leo/src/dark-factory/CLAUDE.md has no reference to `docs/reconciliation`. A grep for that string returned no matches. The file is 553 lines long, and its Reference section points reconciliation readers at `fused-memory/src/fused_memory/reconciliation/prompts/` instead. `fused-memory/docs/reconciliation/` does not exist, but nothing in CLAUDE.md sends an agent there now, so the stale pointer in the sighting has been removed or reworded. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261213-4 | fk-179e9b98b472 | fused-memory |  | fused-memory/src/fused_memory/backends/identity_lock.py::in_process_lock | h1, kind:confusion | low | agent-transcripts | The in_process_lock docstring says a lock is dropped only when nobody holds it. In fact a held lock that is no longer referenced is also dropped, so a later in_process_lock call for the same key returns a new unlocked lock and two tasks can both enter. The current holder keeps its reference, so nothing breaks yet, but later holders would hit the defect. Verifier: The current docstring of fused-memory/src/fused_memory/backends/identity_lock.py::in_process_lock says: 'A lock nobody holds, waits on or references is dropped and recreated on next use.' It no longer claims a lock is dropped only when nobody holds it. The 'or references' wording matches the implementation, a weakref.WeakValueDictionary (_in_process_locks, line 40), which drops an entry once nothing references the lock. The docstring is accurate, so the confusion is not observable in the current tree. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261213-3 | fk-735cf7faf43c | repo |  | slug:solar-challenge-platform-stdlib-only-constraint | h13, kind:confusion | low | agent-transcripts | The agent invoked bin/python3 with -S, which excludes site-packages, then imported instance/spec.py, which pulls in pydantic. The stdlib-only constraint on code shared between ci/ and instance/ is not stated where the agent looks, so the failure is found by running the import. Verifier: The cluster is about another project's package. `solar_challenge_platform` has no `instance/spec.py` or `ci/` directory in the dark-factory tree. `git ls-files` finds no file under `solar_challenge_platform/instance/` or `solar_challenge_platform/ci/`, and a Glob for `instance/spec.py` under `orchestrator/` finds nothing. The only prose mention is `OPERATIONS.md`, which names the package as a target project. The `-S` interpreter run, the pydantic import and the ci/instance stdlib-only constraint are not observable facts about this tree, so this is not an abstention. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261213-2 | fk-bb35d8e7855e | orchestrator |  | orchestrator/src/orchestrator/git_ops.py::_run_warm_lane_gc_reclaim | h10, kind:confusion | low | agent-transcripts | _run_warm_lane_gc_reclaim performs a disk-reclaim pass while cargo test binaries in the same warm lane are still executing, so the pass removes binaries cargo had just reported as running and the test targets fail with missing-file errors. Verifier: The current tree guards this case. `orchestrator/src/orchestrator/git_ops.py::_run_warm_lane_gc_reclaim` defers with rc 127 while a persistent merge-verify lease is held. For task-lane verifies, a per-lane flock lease is held across the whole verify body, so reify's `warm-lane-gc.sh` per-lane `flock -n` refuses to reseed a lane that is mid-run. The docstring names this guard as closing the same vanished-artifact failure (esc-5236-7 / esc-5275-10). The sighting is dated 2026-12-13 and I could not see its code revision, so it may predate the guard. The remaining gap is the lease's fail-open path. If a racing reseed holds the lane lock past `_TASK_VERIFY_LEASE_WAIT_SECS`, the verify proceeds without the hold. That is a documented, deliberate trade-off and is not the unguarded concurrency the claim describes. I did not check the reify-side `warm-lane-gc.sh`, which is outside this tree. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261213-1 | fk-57e121ec8a35 | repo |  | slug:t3-background-wait-contract | kind:confusion | low | agent-transcripts | The agent called t3_background_wait with an unknown argument name (taskId instead of taskIds), then passed a background task ID that the tool rejects because it is not running on the current thread. Nothing in the agent's context states the schema or the thread-scope rule, so the agent has to discover both by failed calls and may fail to wait for work it needs. Verifier: The t3_background_wait tool belongs to the t3-code harness, which this tree doesn't contain. A grep of orchestrator/ for t3_background_wait found nothing. Elsewhere it appears only in census plans and docs/legibility/confusion-codebook.yaml, where earlier sightings of the same confusion are already recorded. These include a deferred-tool schema guess (taskId instead of taskIds) and a reaped background task ID that was passed to the tool. The schema and the thread-scope rule come from tooling outside the tree. No file here produces, teaches or fails to guard against the confusion, so it is not an observable fact about the tree. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261210-2 | fk-d6d2c82462af | repo |  | docs/test-environment.md | h11, kind:confusion | low | agent-transcripts | A documentation page was written from the assumption that the repository-root conftest.py enables test switches for every package run. The per-package tests/conftest.py files, which do enable them, were not checked against that claim. Pytest does not load the root conftest.py in a package run. Verifier: The claim is stale. docs/test-environment.md now says 'Each test root's `conftest.py` arms both switches from its `pytest_configure` through `df_test_environment.py::arm_test_environment`'. Commit 7da27ea417 made that correction. The page no longer attributes the switches to the repo-root conftest. The per-package conftests (client-feed, cockpit, dashboard, escalation and others) each call arm_test_environment, as the page says. No other doc under docs/ repeats the wrong claim. The plans/ files that mention the root conftest correctly say it is not loaded in member runs. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| cand-20261210-1 | fk-f6af426dc156 | repo |  | slug:agent-heredoc-edit-exact-match | kind:confusion | low | agent-transcripts | The agent edits source files with inline Python heredoc scripts that call a rep() helper asserting an exact count match on old text. The old text is written from memory rather than read from the file, so the assertion fails with 0 matches and the edit must be redone. Verifier: The cluster is about how an agent behaved in one session: it wrote a heredoc edit script from memory, and the exact-match assertion failed. That is agent and tooling behavior, not a property of this tree. The quoted text is real, in shared/src/shared/delivered_check_polarity.py near line 104. There, ``ERRORED`` comes mid-line after 'reported'. The agent's old text started with ``ERRORED`` at the start of a line, so it was misremembered. No file in the tree teaches or fails to guard against this. |  | refuted | refuted | census-dark_factory-20261215 | census-dark_factory-20261215 |  |
| entry-cand-20261030-3 | fk-8dabfa972cc0 | orchestrator |  | orchestrator/src/orchestrator/dry_run_unblock.py::_ALLOWED_TOOLS | h10, h6, kind:confusion | low | agent-transcripts | The orchestrated task runs with Claude Code in don't-ask permission mode, so the agent's Bash calls for read-only inspection (cat/head/grep on the suppression key and baseline files) are denied. The agent cannot read the gate's own baseline and key files while diagnosing a post-merge verify failure, and the one failed lookup is unrecoverable from inside the session. |  | unverified | open | census-dark_factory-20261031 | census-dark_factory-20261031, census-dark_factory-20261124, census-dark_factory-20261204, census-dark_factory-20261215 |  |
| entry-cand-20261122-2 | fk-f1449a2f494f | repo |  | slug:recon-count-memories-by-metadata-undeclared-arg | h10, kind:confusion | low | agent-transcripts | The agent passes a filter object under an argument name the fused-memory tool does not declare. The server rejects each call before execution with an error that lists the declared parameters, but the same wrong call shape recurs across three task IDs with no evidence of the correct shape being learned. |  | unverified | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb | census-dark_factory-20261124 | census-dark_factory-20261124, census-dark_factory-20261204, census-dark_factory-20261215 |  |
| entry-cand-20261110-3 | fk-d3c1fe2ee2c0 | orchestrator |  | orchestrator/src/orchestrator/merge_lane/landed_outbox.py::LandedRow | h1, h12, h11, kind:confusion | low | agent-transcripts | data/orchestrator/landed_outbox.json holds ids of mixed shape: integer task ids alongside string keys like 'main-sweep-1b43e9705362'. Nothing in the file or its docs says so. A probe that cross-references the outbox with tasks.db and calls int() on every id crashes with ValueError and has to be rewritten. Task-store value types are already a known trap (CLAUDE.md, 'Forensic reads of tasks.db'). The outbox's id vocabulary is a second undocumented one. |  | unverified | fixed:d9c692d93d5927c4ab741b543508db81f6c66125 | census-dark_factory-20261204 | census-dark_factory-20261204, census-dark_factory-20261215 |  |
| entry-cand-20261206-5 | fk-96c0ff94a356 | shared |  | scripts/legibility/detectors.py::NOT_FOUND_PATTERNS | h12, h10, kind:confusion | low | agent-transcripts | The digest's not_found extractor matches the phrase 'command not found' inside a tool result that is prose quoting a doc line about exit code 127, so the signal counts a non-failure as a real command failure. |  | unverified | open | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261215 |  |

## Filed Tasks

| finding_key | title | step | resolution | task_id | ticket | disposition | project_root | note |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fk-a1fdb3bf95d4 | Offline-lane pass detector files a missing-dependency import failure as an unconfirmable test verdict | curator | created | 14066 | tkt_0RY57PPRH39PH34CT7V0XP34R2 | filed:14066 |  |  |
| fk-0f5f8c88a148 | Ad-hoc probe scripts guess the shape of structured models (DeliveredCheck attributes, nested dict layout) and fail with AttributeError/KeyError | curator | created | 14067 | tkt_0RY57PQ2XZN32P49QA6RYDC3HQ | filed:14067 |  |  |
| fk-1e0484acaeaf | Orchestrated architect calls fused-memory search without its required project_id, failing schema validation | curator | combined | 13524 | tkt_0RY57PQF3EJXN7VFF4K9X2YJWJ | filed:13524 |  | §8 step 1c: done task 13524 carries the key and the finding is still present |
| fk-924b3184f5e3 | Digest guard-trip detector counts source-diff text containing 'blocked:' as a guard trip | curator | combined | 13520 | tkt_0RY57PQTD56ZQDW5A43M64212D | filed:13520 |  | §8 step 1c: done task 13520 carries the key and the finding is still present |

## Structural

_no structural findings this run._

## Dispositions

- Re-verify at as_of_sha (D8): 4 due, 4 offered, 2 gone, 2 present, 0 inconclusive, 0 deferred by the verify cap.

| entry_id | finding_key | ticket | task_id | task_status | outcome | disposition | project_root |
| --- | --- | --- | --- | --- | --- | --- | --- |
| entry-cand-20260809-16 |  |  | 3959 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260815-17 |  |  | 4273 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260811-6 |  |  | 4274 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260812-20 |  |  | 4275 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260817-1 |  |  | 4578 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260824-28 |  |  | 4751 | done | done -> re-verified present at cd48063adec0e9f824e16e9577d1609b854a7e18 in run census-dark_factory-20261024, but structural (contract §6: not re-filed); not re-verified while this task decides the entry | open |  |
| entry-cand-20260827-23 |  |  | 4964 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260831-16 |  |  | 5120 | cancelled | abandoned (eligible to re-file; not sighted this run) | open |  |
| entry-cand-20260907-21 |  |  | 5332 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260912-25 |  |  | 5520 | cancelled | abandoned (eligible to re-file; not sighted this run) | open |  |
| entry-cand-20260918-19 |  |  | 5683 | done | done -> entry already fixed | open |  |
| entry-cand-20260915-20 |  |  | 5684 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260915-21 |  |  | 5685 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260919-1 |  |  | 5686 | done | done -> entry already fixed | open |  |
| entry-cand-20260919-2 |  |  | 5687 | done | corrected the entry's record, not its defect (decides no status) | open |  |
| entry-cand-20260919-3 |  |  | 5688 | done | done -> entry already fixed | open |  |
| entry-cand-20260916-17 |  |  | 5689 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260916-18 |  |  | 5690 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260921-25 |  |  | 5876 | done | done -> entry already fixed | fixed:cd48063adec0e9f824e16e9577d1609b854a7e18 |  |
| entry-cand-20260921-26 | fk-c1df06e83aa5 |  | 7073 | done | done (task 11555 decides the entry) | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20260921-26 | fk-c1df06e83aa5 | tkt_0RXBESWYBADD907JBVD0V8N0CW | 11555 | done | done -> entry already fixed | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20260929-1 | fk-282c6e761d54 |  | 7074 | done | done -> entry already fixed | fixed:d575b86d667efce5b6fe883f20c6c4810729e9c0 |  |
| entry-cand-20261008-5 | fk-9c36e1e93a30 | tkt_0RW5FRBDGRGS9ZC4KJCHG6JN0B | 7438 | done | done -> entry already fixed | fixed:d575b86d667efce5b6fe883f20c6c4810729e9c0 |  |
| entry-cand-20260922-3 | fk-69414b6740fe | tkt_0RW5FRBTQM864TQ7K3NFHM6H5K | 7439 | done | done -> entry already fixed | fixed:d575b86d667efce5b6fe883f20c6c4810729e9c0 |  |
| entry-cand-20260911-28 | fk-e18c7f482a29 | tkt_0RW5FRC08TTDX8HFPEYMBKZKDV | 7440 | done | done (task 11556 decides the entry) | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20260911-28 | fk-e18c7f482a29 | tkt_0RXBESX4BCWVYFAAGYHXMZCV7N | 11556 | done | done -> entry already fixed | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20260918-18 | fk-a69ec55ddc08 | tkt_0RW5FRC7ET51RZA763BVXH7ZAA | 7441 | done | done (task 7442 decides the entry) | open |  |
| entry-cand-20260918-18 | fk-a69ec55ddc08 |  | 7442 | done | done -> re-verified present at d575b86d667efce5b6fe883f20c6c4810729e9c0 in run census-dark_factory-20261124, but structural (contract §6: not re-filed); not re-verified while this task decides the entry | open |  |
| entry-cand-20260916-1 | fk-c2e12c9e2b12 | tkt_0RW5FRCC10XP47EPHA3X9HRK50 | 7442 | done | done (task 11557 decides the entry) | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20260916-1 | fk-c2e12c9e2b12 | tkt_0RXBESXC06EWRRDVJ9WR7FMX81 | 11557 | done | done -> entry already fixed | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20261030-3 | fk-8dabfa972cc0 |  | 6203 | done | done (task 12149 decides the entry) | open |  |
| entry-cand-20261030-3 | fk-8dabfa972cc0 | tkt_0RWPNGV8JKNXD6N0J024SV0ANK | 8704 | done | done (task 12149 decides the entry) | open |  |
| entry-cand-20261030-3 | fk-8dabfa972cc0 | tkt_0RXHK5TZ6W52Y1TJSZEYHPZ1Q9 | 12149 | done | done -> re-filing tkt_0RXQQS3PY1VG84J6YZPTYW6KVR from run census-dark_factory-20261204 combined into this task by the curator; not re-filed while this task decides the entry | open |  |
| entry-cand-20261002-10 | fk-a6083fb7ed86 |  | 3160 | done | done (task 11558 decides the entry) | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20261002-10 | fk-a6083fb7ed86 | tkt_0RWPNGVF759WQH288G1WG14GA3 | 8705 | done | done (task 11558 decides the entry) | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20261002-10 | fk-a6083fb7ed86 | tkt_0RXBESXHE29FQ7N49GP45ZGH8Y | 11558 | done | done -> entry already fixed | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20260921-15 | fk-3335098ac5e9 |  | 6123 | pending | live | filed:6123 |  |
| entry-cand-20260912-7 | fk-f9b718ee0766 | tkt_0RWPNGTE5V8SDX0JVH1Z4EZ55W | 5683 | done | done -> entry already fixed | fixed:d575b86d667efce5b6fe883f20c6c4810729e9c0 |  |
| entry-cand-20260828-22 | fk-534838662cfc | tkt_0RWPNGTRS39ZWPVWQQHMDH0MXA | 2761 | done | done -> entry already fixed | fixed:d575b86d667efce5b6fe883f20c6c4810729e9c0 |  |
| entry-cand-20260825-12 | fk-cef39957cd50 | tkt_0RWPNGTWB2092RMRM1JP3SM9FK | 4696 | done | done (task 12150 decides the entry) | open |  |
| entry-cand-20260825-12 | fk-cef39957cd50 | tkt_0RXBESXK1BWDA061S4ZSDC4TQS | 5055 | done | done (task 12150 decides the entry) | open |  |
| entry-cand-20260825-12 | fk-cef39957cd50 | tkt_0RXHK5V0AHY3BEDW0STQAQ1TW7 | 12150 | done | done -> re-filing tkt_0RXQQS3RJG6SX389HMCGW2RTQF from run census-dark_factory-20261204 combined into this task by the curator; not re-filed while this task decides the entry | open |  |
| entry-cand-20261122-3 | fk-bb99b8dda638 | tkt_0RXBESWAC6KZRNAPJM1FQMF63B | 11553 | done | done -> entry already fixed | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 |  |
| entry-cand-20261122-2 | fk-f1449a2f494f |  | 5968 | done | done (task 13523 decides the entry) | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb |  |
| entry-cand-20261122-2 | fk-f1449a2f494f | tkt_0RXZ3N0CQHBAFWSKFSTWDE4XNE | 13523 | done | done -> re-verified gone (fixed at 14382f460bb00d9eb323bb9f5e746d101b2095bb) | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb |  |
| entry-cand-20261118-2 | fk-7c4ee0eb5759 | tkt_0RXBESWRHS50VR4C793YPRE9PY | 11554 | done | done (task 12151 decides the entry) | fixed:d7fc1fc85d042413a3f7dcc54d37498f5ffb4616 |  |
| entry-cand-20261118-2 | fk-7c4ee0eb5759 | tkt_0RXHK5V67R16BH72AWPN4QKSTS | 12151 | done | done -> entry already fixed | fixed:d7fc1fc85d042413a3f7dcc54d37498f5ffb4616 |  |
| entry-cand-20261128-3 | fk-754ea68ea523 | tkt_0RXHK5TS8H4SR102455RJQD0PC | 12148 | done | done -> entry already fixed | fixed:d9c692d93d5927c4ab741b543508db81f6c66125 |  |
| entry-cand-20261110-3 | fk-d3c1fe2ee2c0 | tkt_0RXQQS2RVPHZASQ72N1GXB9MQF | 12664 | done | done -> entry already fixed | fixed:d9c692d93d5927c4ab741b543508db81f6c66125 |  |
| entry-cand-20261203-1 | fk-8b6a0dabc09c | tkt_0RXQQS31QA3HT3JTB21HR32P94 | 12665 | done | done -> entry already fixed | fixed:d9c692d93d5927c4ab741b543508db81f6c66125 |  |
| entry-cand-20261202-3 | fk-1e0484acaeaf | tkt_0RXQQS39A789Q1H5GQF3WHEJN1 | 12666 | done | done (task 13524 decides the entry) | filed:13524 |  |
| entry-cand-20261202-3 | fk-1e0484acaeaf | tkt_0RXZ3N0K0STYZWQN2SFP4Y2BG2 | 13524 | done | done -> re-verified present (re-filed, supersedes 13524) | filed:13524 |  |
| entry-cand-20261130-3 | fk-5c8de9e8dd40 |  | 12257 | pending | live | filed:12257 |  |
| entry-cand-20261118-6 | fk-924b3184f5e3 | tkt_0RXZ3MRRATKSWGCCHMAWYBMKKQ | 13520 | done | done -> re-verified present (re-filed, supersedes 13520) | filed:13520 |  |
| entry-cand-20261118-7 | fk-9c36e1e93a30 | tkt_0RXZ3MWS2R0E9TZ2AF7SP84HHE | 13521 | pending | live | filed:13521 |  |
| entry-cand-20261120-2 | fk-77ff6c03f960 | tkt_0RXZ3MZQQN82MT4EZV2YEPQK81 | 13521 | pending | live | filed:13521 |  |
| entry-cand-20261209-6 | fk-69c51ef1187a | tkt_0RXZ3N01T6F1V0NE1WV3WAKQFM | 13522 | done | done -> re-verified gone (fixed at 14382f460bb00d9eb323bb9f5e746d101b2095bb) | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb |  |
| entry-cand-20261206-6 | fk-dae2a050b5d3 |  | 9721 | pending | live | filed:9721 |  |

- entry-cand-20261122-2: open -> fixed, fixed at 14382f460bb00d9eb323bb9f5e746d101b2095bb
- entry-cand-20261209-6: open -> fixed, fixed at 14382f460bb00d9eb323bb9f5e746d101b2095bb

## Sighting Fit

- 1 withheld entr(ies) could reach 2 sightings only through attached sightings no rule placed. Each such sighting's quoted evidence was judged against the mechanism its entry's title names; only a confirmed one counts.
  - "Ad-hoc probe scripts guess the shape of structured models (DeliveredCheck attributes, nested dict layout) and fail with AttributeError/KeyError" (entry-cand-20261110-4): confirmed ca0651bf-4675-42ee-b9d3-21df841545f0; refuted f1154480-89f5-4ca7-9cbc-1fe4c2063152/subagents/agent-aa6b3cafe5cc96b68; unchecked none

## Cost

invoke calls: sonnet miner=40, sonnet verify=16, fable synthesis=1, haiku headroom-probe=3, sonnet sighting-fit=1
