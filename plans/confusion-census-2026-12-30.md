# confusion census 2026-12-30

Project: dark_factory

## Method

```yaml
run_id: census-dark_factory-20261230
as_of_sha: dadd3b54fc0e951c5db14f97b7e9ba7d2074119a
since: edb2ef89326a07864b30d7d443646a052b8788bc
evidence:
  window:
  - '2026-11-30T00:00:00+00:00'
  - '2026-12-30T00:00:00+00:00'
  sessions_enumerated: 18934
  skipped_coded: 718
  skipped_zero_signal: 13303
  mined: 40
  ledger_rows: 981
verification:
  confirmed: 4
  weakened: 0
  refuted: 6
  unverified: 0
cost:
  miner_calls: 40
  verify_calls: 13
  synthesis_calls: 1
  probe_calls: 3
  embedding_calls: 1
  wall_clock_secs: 1145.272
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
  adjudicated: 11
  ledger_created_this_run: false
  ledger_state: ok
  ledger_pruned: 182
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
    due: 3
    offered: 3
    gone: 3
    present: 0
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
  - batch 0: dup_rate=1.00 (total=20, succeeded=20, failed=0, saturated=True)
  - batch 1: dup_rate=1.00 (total=20, succeeded=20, failed=0, saturated=True)

## Screened

- per rule: title 0, session 0, key 0, cross_instrument 0
- inputs consumed: review-dark_factory-20261009, hotspot-survey-dark_factory-20261009, review-all-dark_factory-20261008

## Adjudication

- model text-embedding-3-small; attach at cosine >= 0.9, cluster at >= 0.85; at most 10 queue cluster(s) per run
- embeddings: 1 request(s), 12 embedded, 1125 cached, 11 pruned
- queue depth: 1020 pending candidate(s) in 1019 cluster(s)
- processed this run: 10 cluster(s), 11 candidate(s)
- rejected: "Task-to-branch ref mapping double-prefixes slash-named tasks, so merge resolves no ref and falls back to worktree HEAD" (cand-20261226-1) for 2 candidate(s) across 2 session(s)
- rejected: "Suggestion text emits a nonexistent source path with a repo-name prefix that an agent following it cannot resolve" (cand-20261229-3) for 1 candidate(s) across 1 session(s)
- rejected: "Recon agent invokes a complexity tool absent from project dependencies, and the sandbox denies the uvx fallback" (cand-20261229-2) for 1 candidate(s) across 1 session(s)
- verified: "Standalone probe script cannot import test-fleet helpers because their wiring lives in tests/conftest.py, so only a throwaway pytest file works" (cand-20261229-1) for 1 candidate(s) across 1 session(s)
- rejected: "Revised memory record leaves a superseded, contradicting correction in place because no removal or supersede primitive is available" (cand-20261225-2) for 1 candidate(s) across 1 session(s)
- verified: "Task-worktree agent's detached `git worktree add` fails under sandbox permissions because the worktree admin dir lives in the main repo's .git" (cand-20261225-1) for 1 candidate(s) across 1 session(s)
- verified: "Unblock skill's metadata-restore step rests on stale merge semantics and doubles dry_run_proposals on re-apply" (cand-20261222-3) for 1 candidate(s) across 1 session(s)
- rejected: "Ad-hoc analysis scripts run under system python3 instead of the project venv, failing on missing numpy before the agent switches interpreters" (cand-20261222-2) for 1 candidate(s) across 1 session(s)
- verified: "Orchestrated agent repeatedly re-reads and tails background suite output files instead of blocking on completion" (cand-20261222-1) for 1 candidate(s) across 1 session(s)
- rejected: "Antigravity read_file denies skill paths injected via symlink chains that resolve into a protected repo path" (cand-20261218-2) for 1 candidate(s) across 1 session(s)

## Verification

- handed all 0 novel cluster(s) to the verifier; operator verify cap: 150 (not reached).

## Origin x Manifestation Matrix

| origin \ manifested | recon | ops | unknown |
| --- | --- | --- | --- |
| implement | 1 | 0 | 0 |
| unknown | 0 | 1 | 2 |

## Synthesis

- applied: 1 phase refinement(s) to 1 cluster(s) and 1 new entr(ies); 0 correction(s) applied, 0 skipped
- standing, no new evidence: 97
- invariant violations this run: none
- unkeyed entries re-observed: 5

### New

- fk-cbcbf7dffbaf "Standalone probe script cannot import test-fleet helpers because their wiring lives in tests/conftest.py, so only a throwaway pytest file works": Confirmed in narrowed form, severity low. `dashboard/tests/_payload_fleet.py` imports its sibling helpers by bare name, and `dashboard/tests/conftest.py` is what puts that directory on `sys.path`. `open_fleet_client` calls `_clear_caches()` (and so `forget_served_reads()`) before entering the TestClient whose lifespan would install a CacheRegistry, so it relies on a registry that under pytest comes from conftest's `_session_cache_registry` fixture. Neither its docstring nor the module docstring says so. This rests on heuristic 13, files make internal sense in isolation (the helper's preconditions are only visible in conftest), on heuristic 7, prefer stateless interactions between modules (a temporal coupling on a prior install call), and on the Tests stance. Two parts of the original claim are overstated: conftest's fixture docstring does say `forget_served_reads` callers need a registry, and the `caches()` LookupError names the `install_caches(CacheRegistry.build())` call to make. A throwaway pytest file was not shown to be the only workaround, and the verifier did not run a standalone script. Proposed mechanical fix: have `open_fleet_client` install a registry before its first `_clear_caches()` and state the `sys.path` requirement in the module docstring.
- fk-8c1d00755fcc "Task-worktree agent's detached `git worktree add` fails under sandbox permissions because the worktree admin dir lives in the main repo's .git": Confirmed by reading the tree, not by reproduction, severity low. `write_set.py` grants a sandboxed task worktree only its own `.git/worktrees/<name>/` admin dir, plus objects and task refs and logs, so an ordinary task's `git worktree add` cannot create a new admin entry; the docs-only exception widens the grant to the whole main `.git`. `_SCOPE_BOUNDARY_FACTS` says writes outside the worktree fail but does not mention worktree creation or a way to get a clean HEAD copy, and the verifier found none in the agent guidance it searched. `DELETED_CWD_GUIDANCE` cites a throwaway `git worktree add` as an ordinary scratch directory. This rests on heuristic 10, clear invariants, informatively, redundantly, uniformly enforced: the write-set boundary is enforced, but the guidance that states it does not cover this case and another guidance text offers the refused command as an example. The failure is loud and does no damage. The verifier did not establish which role hit it. Proposed mechanical fix: replace the example in `DELETED_CWD_GUIDANCE` and name `git clone --shared` or `git archive` into a `mktemp -d` directory as the clean-HEAD route.
- fk-3b11f201a37c "Unblock skill's metadata-restore step rests on stale merge semantics and doubles dry_run_proposals on re-apply": Confirmed, severity medium. The text is in `skills/unblock-low-risk/SKILL.md`, not `skills/unblock`. Step b and a closing Constraints bullet say `set_task_status` drops `dry_run_proposals`, `memory_hints` and `files`, and tell the agent to re-send them with `metadata_mode='additive'`. In `sqlite_task_backend.py`, `set_task_status` writes metadata only to add a `pending_since` stamp, and `set_status_and_stamp_audit` uses a shallow merge that keeps sibling keys. `_merge_values` falls back to plain concatenation when list items are unhashable, so re-sending the dict entries of `dry_run_proposals` duplicates them. This rests on heuristic 11, SPOT — single point of truth: the skill restates status-write semantics that the backend owns, and the restatement no longer matches. The damage is limited to the metadata of a task just marked done. Proposed mechanical fix: delete step b and the matching Constraints bullet, relettering later sub-steps.
- fk-f526ac04ddf6 "Orchestrated agent repeatedly re-reads and tails background suite output files instead of blocking on completion": Confirmed, severity medium. The archived transcript for session 145e4d95 (task 6760) shows 10 Reads of `bq1j5z41r.output`; the results checked at 02:17:30, 02:17:36 and 02:17:42 each said the file was empty, so an unchanged file was re-read seconds apart. `WAIT_PATTERN_GUIDANCE` tells agents to collect a background command by reading its output file until the exit trailer appears, and `BACKGROUND_TASK_WARNING` forbids ending the turn first. The same guidance forbids foreground sleep, foreground until-loops and reading an unchanged file as a delay, and the only foreground wait it offers is a pid-based last resort. It therefore names no ordinary blocking way to wait between reads. This rests on heuristic 10, clear invariants, informatively, redundantly, uniformly enforced: the read-until-trailer rule and the ban on re-reading an unchanged file are stated together with no compliant path between them. The cost is turns and context budget, not wrong changes. The proposal is structural: give the guidance one measured, bounded blocking wait and reconcile the two rules.

### Re-observed

- fk-924b3184f5e3 "Digest guard-trip detector counts source-diff text containing 'blocked:' as a guard trip" (gained 90033795-6ea3-488e-88b3-7d69da2a47fb): no change stated
- fk-0f5f8c88a148 "Ad-hoc probe scripts guess the shape of structured models (DeliveredCheck attributes, nested dict layout) and fail with AttributeError/KeyError" (gained 17f53d3d-15c8-4b7c-88bc-d39a6e7ab9fb, 94787665-c778-4074-a9b4-9c8bb88b3c46/subagents/agent-a43e45503e910a276): no change stated
- fk-96c0ff94a356 "Digest not_found signal fires on command-not-found text quoted from documentation prose rather than an actual failed command" (gained f6d27726-bb48-4d6d-8f5d-0549023f2d1d, bf909aa2-42c9-48e5-82a0-7f609839f96a, fb6fcfcb-b5af-4ae2-aff2-c1de9c5a63e4, 1fb5640c-daff-49be-9890-c5bfb9f76bb0/subagents/agent-ab49c87b14a6908bf, 5e7c610e-4fc6-4137-83ad-af33dd84546f, 68a21e24-932e-4c40-86bb-b7d3f9dac01d/subagents/agent-aee946b61f46839e6, 1c9abf0c-2ecd-400b-ade3-9b2eca35d073, 59ac3503-e509-47e0-b1c8-fb2acdcf8136, 3af4d0bd-a58d-41e1-9d1c-bed7d832ac7f, bd200437-c0f7-44ce-aea0-bb3771a11478, 408332ba-f7b3-46a1-a9d8-14170d2d2268/subagents/agent-a2d886147f9383e62, 86aa2abf-e8e2-4f09-b91b-24e399e13299, bb71bd63-0381-4253-9f6a-2850427a9a3b, a5a3f13f-807c-445f-8bf0-f33cd3469ed5/subagents/agent-abacae968ebdf70b3, d125483d-6067-46c3-92a9-981128fbec34/subagents/agent-ac6c042c6039c2103, e58affe3-5803-482b-94ed-9dddc274a992, bc60c045-8d6b-4e7d-804d-fb69f3d66e7d/subagents/agent-a656a4f0b511e9842, 81a49597-aa7d-473d-91bf-5851aae8eb1d/subagents/agent-a4a58e175958c8493): no change stated
- fk-a1fdb3bf95d4 "Offline-lane pass detector files a missing-dependency import failure as an unconfirmable test verdict" (gained e58affe3-5803-482b-94ed-9dddc274a992): no change stated

### Phase Refinements

- fk-cbcbf7dffbaf: origin implement, manifested recon (The verdict locates the gap in authored test-helper code: `open_fleet_client` calls `_clear_caches()` before any registry install, and neither its docstring nor the module docstring states the conftest dependency. That is an implement-phase artifact, not an unknown origin. The manifested stamp is left as it was.)

### Notes

- unverified: The four re-observed findings gained sessions but the brief carries no new evidence about their content, so no severity, verdict or phase change is proposed for any of them. (evidence: All four re_observed entries have verdict null and list only gained_sessions.)
- unverified: Two findings whose standing status is fixed gained sessions this run (fk-0f5f8c88a148 and fk-a1fdb3bf95d4). The brief does not say whether those sessions predate or postdate the fixes, so this is not evidence that either fix failed. (evidence: fk-0f5f8c88a148 (status fixed) gained 17f53d3d-15c8-4b7c-88bc-d39a6e7ab9fb and a subagent of 94787665-c778-4074-a9b4-9c8bb88b3c46; fk-a1fdb3bf95d4 (status fixed) gained e58affe3-5803-482b-94ed-9dddc274a992. No session dates are in the brief.)
- unverified: fk-96c0ff94a356 (digest not_found signal matching quoted documentation prose) gained 18 sessions in one run while standing at low severity. That breadth may merit a severity re-judgement, but no session was examined to confirm each match is the same false positive. (evidence: The gained_sessions list for fk-96c0ff94a356 has 18 entries, 7 of them subagent sessions; standing severity is low and status open.)
- unverified: Session e58affe3-5803-482b-94ed-9dddc274a992 was attached to two different findings this run, fk-96c0ff94a356 and fk-a1fdb3bf95d4. (evidence: The same session id appears in both gained_sessions lists.)
- unverified: The title and cause of new finding fk-cbcbf7dffbaf are stronger than its verdict supports. They say nothing in code or docs states the dependency and that only a throwaway pytest file works; the verdict found both overstated. (evidence: The verdict says conftest's fixture docstring does state the registry requirement, the caches() LookupError names the install call, and a throwaway pytest file is not shown to be the only workaround.)
- unverified: The title of new finding fk-3b11f201a37c says 'Unblock skill', but the verified location is the unblock-low-risk skill. (evidence: The verdict states the text is in skills/unblock-low-risk/SKILL.md, not skills/unblock; the anchor already uses the correct path.)
- unverified: The role that hit the worktree-add refusal in fk-8c1d00755fcc and the role of the polling session in fk-f526ac04ddf6 are not established, so both phases of each stay unknown. (evidence: The fk-8c1d00755fcc verdict says it did not reproduce the failure or establish which role hit it; the fk-f526ac04ddf6 brief identifies only task 6760 and a session with no user turns.)

## Findings

- area map: briefing review/briefing.yaml; areas dashboard, escalation, fused-memory, orchestrator, repo, sampler, shared; overlay .claude/skills/review-all/project.md; rules `scripts/legibility/**` → `shared`, `scripts/**` → `repo`
- 4 re-observed finding(s) are unverified: the census does not re-verify a catalogued finding, so a sighting this run only appends to its last_seen.

| id | key | area | sub_area | anchor | tags | severity | evidence_source | statement | proposal | verdict | disposition | first_seen | last_seen | supersedes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| entry-cand-20261229-1 | fk-cbcbf7dffbaf | dashboard |  | dashboard/tests/_payload_fleet.py::open_fleet_client | h7, h13, tests, kind:confusion | low | agent-transcripts, present-tree | The payload-fleet helpers (_payload_fleet_seed and the CacheRegistry install) are only initialised when pytest loads dashboard/tests/conftest.py. A standalone script that imports them gets ModuleNotFoundError and then a runtime 'no CacheRegistry is installed' error. Nothing in the code or docs says the helpers need conftest loaded, so the agent has to discover a workaround by trial: write a throwaway test file inside dashboard/tests. Verifier: Confirmed in narrowed form. dashboard/tests/_payload_fleet.py imports its sibling helpers by bare name, and dashboard/tests/conftest.py is what puts that directory on sys.path. open_fleet_client calls _clear_caches(), and so forget_served_reads(), before entering the TestClient whose lifespan would install a CacheRegistry. It therefore relies on a registry already being installed, which under pytest comes from conftest's _session_cache_registry fixture, and neither its docstring nor the module docstring says so. Two parts of the claim are overstated: conftest's fixture docstring does say forget_served_reads callers need a registry, and the caches() LookupError names the install_caches(CacheRegistry.build()) call to make. A throwaway pytest file is also not shown to be the only workaround, though I did not run a standalone script. | Have open_fleet_client call install_caches(CacheRegistry.build()) before its first _clear_caches(), and state in the module docstring that use outside pytest needs dashboard/tests on sys.path. | confirmed | filed:10050 | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| entry-cand-20261225-1 | fk-8c1d00755fcc | orchestrator |  | orchestrator/src/orchestrator/agents/roles.py::_SCOPE_BOUNDARY_FACTS | h10, kind:confusion | low | agent-transcripts, present-tree | A reproduction attempt inside a task worktree tried to create a nested detached worktree. Git writes its admin directory under the main repository's .git, which the sandbox does not permit, so the command fails with Permission denied. The agent is not told that worktree creation is unavailable from inside a task worktree and has no documented alternative for reproducing against a clean HEAD. Verifier: In the current tree, `write_set.py` grants a sandboxed task worktree only its own `.git/worktrees/<name>/` admin dir (plus objects and task refs and logs; the docs-only exception widens this to the whole main `.git`), so an ordinary task's `git worktree add` cannot create a new admin entry. `_SCOPE_BOUNDARY_FACTS` says writes outside the worktree fail but does not mention worktree creation or a way to get a clean HEAD copy, and I found none in the agent guidance I searched. `DELETED_CWD_GUIDANCE` even cites a 'throwaway `git worktree add`' as an ordinary scratch directory. I did not reproduce the failure or establish which role hit it. | In `DELETED_CWD_GUIDANCE`, which reaches every Bash-capable role through the shared preamble, replace the 'throwaway `git worktree add`' example and state that a sandboxed task agent cannot add a worktree and should get a clean HEAD copy with `git clone --shared` or `git archive` into a `mktemp -d` directory. | confirmed | filed:15605 | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| entry-cand-20261222-3 | fk-3b11f201a37c | repo |  | skills/unblock-low-risk/SKILL.md | h11, kind:confusion | medium | agent-transcripts, present-tree | The unblock skill documents the 'additive' restore as merging into existing metadata and relies on an older claim that set_task_status drops metadata keys. Additive merge concatenates lists of dicts with no dedup, so following the step duplicates entries. Verifier: The text is in `skills/unblock-low-risk/SKILL.md` (not `skills/unblock`): step b and a closing Constraints bullet say `set_task_status` drops `dry_run_proposals`, `memory_hints` and `files`, and tell the agent to re-send them with `metadata_mode='additive'`. In `sqlite_task_backend.py`, `set_task_status` writes metadata only to add a `pending_since` stamp, and `set_status_and_stamp_audit` uses a shallow merge that keeps sibling keys. `_merge_values` falls back to plain concatenation when list items are unhashable, so re-sending the dict entries of `dry_run_proposals` duplicates them. | Delete the 'Restore metadata' step b and the matching Constraints bullet about restoring metadata after `set_task_status` (relettering the later sub-steps and any references to them), since status writes preserve those keys. | confirmed | filed:14943 | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| entry-cand-20261222-1 | fk-f526ac04ddf6 | orchestrator |  | orchestrator/src/orchestrator/agents/harness_guidance.py::WAIT_PATTERN_GUIDANCE | h10, kind:confusion | medium | agent-transcripts, present-tree | A session with no user turns polls background test-run output through repeated Read and tail calls (one output file read 10 times, step-log tails repeated 4 to 6 times), spending context-window budget on near-identical progress checks rather than a single blocking wait for completion. Verifier: The archived transcript for session 145e4d95 (task 6760) shows 10 Reads of bq1j5z41r.output, and the results checked at 02:17:30, 02:17:36 and 02:17:42 each said the file was empty, so the agent re-read an unchanged file seconds apart. The current WAIT_PATTERN_GUIDANCE tells agents to collect a background command by reading its output file until the exit trailer appears, and BACKGROUND_TASK_WARNING forbids ending the turn first. It also forbids foreground sleep, foreground until-loops and reading an unchanged file as a delay. The only foreground wait it offers is a pid-based last resort, so it names no ordinary blocking way to wait between reads. | Give WAIT_PATTERN_GUIDANCE one measured, bounded blocking wait to use between reads of a still-running background command (sized under the session idle watchdog and the sleep guard), and reconcile 'keep reading until you have the trailer' with the ban on re-reading an unchanged file. | confirmed | open | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| cand-20261226-1 | fk-b56a465eda7d | shared |  | shared/src/shared/branch_names.py::resolve_queued_ref | h11, kind:confusion | low | agent-transcripts | Ref construction prepends 'task/' to a name that already carries the namespace (e.g. 'docs/x' becomes 'task/docs/x'), so the ref does not exist. merge_to_main then falls back to the worktree HEAD and writes the merge subject for 'task/task/docs/x'. The intake already_merged fast path and snapshot_tip also miss, so the wrong ref is used silently. Verifier: The current tree does not show the claimed behaviour for a live slash-named branch. `shared/src/shared/branch_names.py::queued_branch_ref_candidates` probes `task/docs/x` and then `docs/x` as-is, and `canonical_queued_branch_name` never prepends an existing prefix again. `GitOps._resolve_merge_branch_names` (used by `merge_to_main`) and `resolve_queued_branch_ref` use that probe, so both the merge source and the subject name `docs/x`. The merge_request intake in `escalation/src/escalation/server.py` resolves the name through `resolve_queued_branch` before reading the tip, and its comment names the `docs/x` case. `orchestrator/tests/test_merge_queue.py` has a case requiring the subject to name the real branch rather than `task/task/docs/...`. The one remaining edge is that a slash-named ref which no longer exists falls back to the canonical `task/docs/x`; this is not the reported silent miss of a live ref, and it does not produce `task/task/docs/x`. |  | refuted | refuted | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| cand-20261229-3 | fk-6b9f4569b37a | repo |  | slug:cross-project-comment-path-shorthand | comments, kind:confusion | low | agent-transcripts | A suggestion or pointer generator writes a file path that does not exist in the repo (a 'dark-factory' prefix in front of the package path), and nothing checks the path against the tree before the text reaches the reader. Verifier: No suggestion or pointer generator in this tree emits the path. The flagged recon session (e29ba8c3) shows a review suggestion about pump_web_ui quoting a hand-written comment at /home/leo/src/pump-web-ui/backend/tests/test_npm_cache_sandbox_safe.py:100, which reads "dark-factory orchestrator/agents/roles.py". The text reporting that the path does not exist was catching the error, not producing it, and it gave the correct location, orchestrator/src/orchestrator/agents/roles.py, which exists here. A search of this tree's .py, .md, .j2 and .sh files for that prefix form found no generator writing this roles.py path. The faulty comment lives in another project, outside this tree. |  | refuted | refuted | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| cand-20261229-2 | fk-2e3236f44c45 | orchestrator |  | orchestrator/pyproject.toml | h11, kind:confusion | low | agent-transcripts | The agent ran `complexipy` against a file, but the tool is not declared in pyproject.toml's dependencies or dev group, so the call failed with command-not-found. The retry path `uvx complexipy` was refused by the sandbox, which denied the temp-file write under the uv tools directory. No documented route exists for recon agents to run undeclared analysis tools, so they guess and fail. Verifier: The central premise is false for the current tree: `complexipy>=6.2,<7` is declared in orchestrator/pyproject.toml's `[dependency-groups] dev`, and `.venv/bin/complexipy` exists in the main checkout. The root pyproject.toml does not name it, but the orchestrator workspace member does. A route is also documented: skills/review-all/SKILL.md says to run `uv sync --all-packages`, .claude/skills/review-all/project.md says it is in the workspace venv, and CLAUDE.md says dispatched shells lack the venv's bin on PATH, so the checkout's `.venv` must be named explicitly. The sandbox refusing `uvx` is runtime behaviour that these reads cannot confirm as a fact about the tree. |  | refuted | refuted | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| cand-20261225-2 | fk-5e79bb48f503 | fused-memory |  | fused-memory/src/fused_memory/server/agent_tool_descriptions.py::ADD_MEMORY_DESCRIPTION | h11, kind:confusion | low | agent-transcripts | The agent re-recorded corrected premises, but the earlier wording stayed alongside the revision. The agent had no tool to delete or supersede the stale record, so a future reader can find a claim that the current plan contradicts. Verifier: The claim that no supersede primitive is available is refuted by the current tree: `add_memory` with `metadata={'supersedes': [<id>]}` stores the correction standalone and marks each replaced record `x_superseded_by`, and the served tool description teaches this under 'Corrections' (fused-memory/src/fused_memory/server/agent_tool_descriptions.py::ADD_MEMORY_DESCRIPTION; implemented in services/supersession_mark.py::mark_superseded). Narrower limits remain: dispatched roles' `_MEMORY_TOOLS` grant no delete or update tool, and the mark needs the new write to land exactly one Mem0 id, so a graph-only write marks nothing. The sighting does not say which store or role was involved, so it cannot be shown that either limit applied. |  | refuted | refuted | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| cand-20261222-2 | fk-eefaca92ebd4 | repo |  | CLAUDE.md | kind:confusion | low | agent-transcripts | The agent ran analysis scripts with bare python3 from a cache directory, outside the project's .venv. numpy was not importable there, so the script failed. Only after the failure did the agent switch to .venv/bin/python. Nothing in the working context told the agent which interpreter holds the project dependencies, so the wrong-interpreter attempt cost a turn and was resolved by trial and error. Verifier: The cluster's tree-level claim, that nothing in the working context says which interpreter holds the project dependencies, is contradicted by CLAUDE.md §"Locating installed code". It says the workspace has one root `.venv` per tree at `<project_root>/.venv`, that in a dispatched agent's shell a bare `python` is the system interpreter, and that the checkout's own `.venv/bin/python` should be named instead. It also warns that an interactive session's inherited environment varies. The session transcript does show `python3` run after `cd ~/.cache/df-13884-week-read-2026-12-22` ending in `No module named 'numpy'`, followed by `.venv/bin/python` runs. That is one agent's choice of interpreter despite the guidance, not a gap observable in the current tree. |  | refuted | refuted | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| cand-20261218-2 | fk-6ba06c2bcfd9 | repo |  | scripts/setup-host.sh | kind:confusion | low | agent-transcripts | Skills listed in the Antigravity <skills> prompt point at T3 config-dir paths that are symlinks (config/skills -> ~/.gemini/config/skills -> ~/.claude/skills). The read_file permission check appears to evaluate the resolved target, which falls under the repo's hardcoded system-protection boundary, so the agent can discover a skill but cannot read it. Successful reads of other paths in the same session show the denial is path-specific, not a blanket read failure. Verifier: The tree now guards against this: `scripts/setup-host.sh` §8 removes a `~/.gemini/config/skills` link that resolves to `~/.claude/skills` and writes a `skills.json` manifest instead. `SETUP.md` §8 documents the read_file denial and the step for T3 profile config dirs, and `tests/scripts/test_setup_host_skill_symlinks.py` has tests for the manifest and link handling. On this host, neither `~/.gemini/config` nor the one T3 Antigravity profile config dir listed shows a `skills` entry, and both hold a `skills.json`. The cluster also misattributes the rule to a repo protection boundary: `SETUP.md` says Antigravity refuses reads inside its own config dir, following symlinks. |  | refuted | refuted | census-dark_factory-20261230 | census-dark_factory-20261230 |  |
| entry-cand-20261118-6 | fk-924b3184f5e3 | shared |  | scripts/legibility/detectors.py::DF_GUARD_PATTERNS | h12, h10, h1, kind:confusion | medium | agent-transcripts | The signal scorer keyed on the substring 'blocked:' and matched an added test-helper line (`def _reasons(mark_blocked: AsyncMock)`), where it is an identifier plus a type annotation. It was recorded as a df_guard and given a score of 3.0, although no guard fired. Later triage reads this as evidence of a refused call and has to re-read the raw transcript to find out otherwise. |  | unverified | open | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261225, census-dark_factory-20261230 |  |
| entry-cand-20261110-4 | fk-0f5f8c88a148 | shared |  | shared/src/shared/capability_manifest.py::DeliveredCheck | h1, h12, kind:confusion | low | agent-transcripts | The agent writes throwaway scripts against pydantic models and loaded JSON without first inspecting their fields. It reads `.name` on `DeliveredCheck` and slices a dict as if it were a list. Each guess costs a failed run and a retry, and no schema lookup is offered. This matches the pattern of entry-cand-20261008-5 and entry-cand-20260912-25, applied to a different structure. |  | unverified | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261220, census-dark_factory-20261225, census-dark_factory-20261230 |  |
| entry-cand-20261206-5 | fk-96c0ff94a356 | shared |  | scripts/legibility/detectors.py::NOT_FOUND_PATTERNS | h12, h10, kind:confusion | low | agent-transcripts | The digest's not_found extractor matches the phrase 'command not found' inside a tool result that is prose quoting a doc line about exit code 127, so the signal counts a non-failure as a real command failure. |  | unverified | open | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261215, census-dark_factory-20261220, census-dark_factory-20261225, census-dark_factory-20261230 |  |
| entry-cand-20261214-4 | fk-a1fdb3bf95d4 | orchestrator |  | orchestrator/src/orchestrator/offline_lane_confirm.py::confirm | h1, h12, h3, kind:confusion | low | agent-transcripts | When a qdrant-integration pass exits rc=4 from a ModuleNotFoundError in fused-memory's conftest, the detector files it as unconfirmable/detect_red_named_no_test. The environment-level import failure is hidden behind a test-level category, so the next agent has to open detect.log to learn the real cause. |  | unverified | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 | census-dark_factory-20261215 | census-dark_factory-20261215, census-dark_factory-20261230 |  |

## Filed Tasks

| finding_key | title | step | resolution | task_id | ticket | disposition | project_root | note |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fk-cbcbf7dffbaf | Standalone probe script cannot import test-fleet helpers because their wiring lives in tests/conftest.py, so only a throwaway pytest file works | curator | combined | 10050 | tkt_0RYQNPFAQRFCKV9DS2NH3XV2DE | filed:10050 |  |  |
| fk-8c1d00755fcc | Task-worktree agent's detached `git worktree add` fails under sandbox permissions because the worktree admin dir lives in the main repo's .git | curator | created | 15605 | tkt_0RYQNPG37689SREWPD576WB3XP | filed:15605 |  |  |
| fk-3b11f201a37c | Unblock skill's metadata-restore step rests on stale merge semantics and doubles dry_run_proposals on re-apply | semantic | existing | 14943 |  | filed:14943 |  |  |

## Structural

These verified findings are structural (contract §6, D6): recorded in the codebook and NOT filed; each goes to deliberation with the human, then a program doc and /prd.

| finding_key | entry_id | title | anchor |
| --- | --- | --- | --- |
| fk-f526ac04ddf6 | entry-cand-20261222-1 | Orchestrated agent repeatedly re-reads and tails background suite output files instead of blocking on completion | orchestrator/src/orchestrator/agents/harness_guidance.py::WAIT_PATTERN_GUIDANCE |

## Dispositions

- Re-verify at as_of_sha (D8): 3 due, 3 offered, 3 gone, 0 present, 0 inconclusive, 0 deferred by the verify cap.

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
| entry-cand-20261122-2 | fk-f1449a2f494f | tkt_0RXZ3N0CQHBAFWSKFSTWDE4XNE | 13523 | done | done -> entry already fixed | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb |  |
| entry-cand-20261118-2 | fk-7c4ee0eb5759 | tkt_0RXBESWRHS50VR4C793YPRE9PY | 11554 | done | done (task 12151 decides the entry) | fixed:d7fc1fc85d042413a3f7dcc54d37498f5ffb4616 |  |
| entry-cand-20261118-2 | fk-7c4ee0eb5759 | tkt_0RXHK5V67R16BH72AWPN4QKSTS | 12151 | done | done -> entry already fixed | fixed:d7fc1fc85d042413a3f7dcc54d37498f5ffb4616 |  |
| entry-cand-20261128-3 | fk-754ea68ea523 | tkt_0RXHK5TS8H4SR102455RJQD0PC | 12148 | done | done -> entry already fixed | fixed:d9c692d93d5927c4ab741b543508db81f6c66125 |  |
| entry-cand-20261110-3 | fk-d3c1fe2ee2c0 | tkt_0RXQQS2RVPHZASQ72N1GXB9MQF | 12664 | done | done -> entry already fixed | fixed:d9c692d93d5927c4ab741b543508db81f6c66125 |  |
| entry-cand-20261203-1 | fk-8b6a0dabc09c | tkt_0RXQQS31QA3HT3JTB21HR32P94 | 12665 | done | done -> entry already fixed | fixed:d9c692d93d5927c4ab741b543508db81f6c66125 |  |
| entry-cand-20261202-3 | fk-1e0484acaeaf | tkt_0RXQQS39A789Q1H5GQF3WHEJN1 | 12666 | done | done (task 13524 decides the entry) | open |  |
| entry-cand-20261202-3 | fk-1e0484acaeaf | tkt_0RXZ3N0K0STYZWQN2SFP4Y2BG2 | 13524 | done | done -> re-filing tkt_0RY57PQF3EJXN7VFF4K9X2YJWJ from run census-dark_factory-20261215 combined into this task by the curator; not re-filed while this task decides the entry | open |  |
| entry-cand-20261130-3 | fk-5c8de9e8dd40 |  | 12257 | pending | live | filed:12257 |  |
| entry-cand-20261118-6 | fk-924b3184f5e3 | tkt_0RXZ3MRRATKSWGCCHMAWYBMKKQ | 13520 | done | done -> re-filing tkt_0RY57PQTD56ZQDW5A43M64212D from run census-dark_factory-20261215 combined into this task by the curator; not re-filed while this task decides the entry | open |  |
| entry-cand-20261118-7 | fk-9c36e1e93a30 | tkt_0RXZ3MWS2R0E9TZ2AF7SP84HHE | 13521 | done | done (task 14690 decides the entry) | open |  |
| entry-cand-20261118-7 | fk-9c36e1e93a30 | tkt_0RYBD5N2FRD34V2Z10PDD3V407 | 14690 | done | done -> re-filing tkt_0RYHJEKRQCXS32KZD3AYVRQXDN from run census-dark_factory-20261225 combined into this task by the curator; not re-filed while this task decides the entry | open |  |
| entry-cand-20261120-2 | fk-77ff6c03f960 | tkt_0RXZ3MZQQN82MT4EZV2YEPQK81 | 13521 | done | done (task 14690 decides the entry) | open |  |
| entry-cand-20261120-2 | fk-77ff6c03f960 | tkt_0RYBD5RM8YWD929BSJNY11KFK7 | 14690 | done | done -> re-filing tkt_0RYHJEPM2M5GMEB2VXMFT3C4CN from run census-dark_factory-20261225 combined into this task by the curator; not re-filed while this task decides the entry | open |  |
| entry-cand-20261110-4 | fk-0f5f8c88a148 | tkt_0RY57PQ2XZN32P49QA6RYDC3HQ | 14067 | done | done -> entry already fixed | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 |  |
| entry-cand-20261209-6 | fk-69c51ef1187a | tkt_0RXZ3N01T6F1V0NE1WV3WAKQFM | 13522 | done | done -> entry already fixed | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb |  |
| entry-cand-20261206-6 | fk-dae2a050b5d3 |  | 9721 | pending | live | filed:9721 |  |
| entry-cand-20261214-4 | fk-a1fdb3bf95d4 | tkt_0RY57PPRH39PH34CT7V0XP34R2 | 14066 | done | done -> entry already fixed | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 |  |
| entry-cand-20261217-3 | fk-12e74a11354f | tkt_0RYBD5H2VGV5J95NDSX2236PQK | 14689 | done | done -> entry already fixed | fixed:edb2ef89326a07864b30d7d443646a052b8788bc |  |
| entry-cand-20261214-6 | fk-ba332d964ae9 | tkt_0RYHJEF72DXZP5JVAPE4XWGSNN | 15386 | done | done -> re-verified gone (fixed at dadd3b54fc0e951c5db14f97b7e9ba7d2074119a) | fixed:dadd3b54fc0e951c5db14f97b7e9ba7d2074119a |  |
| entry-cand-20261224-1 | fk-c5b02953d4f1 | tkt_0RYHJEFHH9X5D4SEWKW5ZZTAQA | 15387 | done | done -> re-verified gone (fixed at dadd3b54fc0e951c5db14f97b7e9ba7d2074119a) | fixed:dadd3b54fc0e951c5db14f97b7e9ba7d2074119a |  |
| entry-cand-20261223-2 | fk-20b67e8d1dc2 | tkt_0RYHJEFSS7A1W7C28ZZ0S2345M | 15388 | done | done -> re-verified gone (fixed at dadd3b54fc0e951c5db14f97b7e9ba7d2074119a) | fixed:dadd3b54fc0e951c5db14f97b7e9ba7d2074119a |  |

- entry-cand-20261214-6: open -> fixed, fixed at dadd3b54fc0e951c5db14f97b7e9ba7d2074119a
- entry-cand-20261224-1: open -> fixed, fixed at dadd3b54fc0e951c5db14f97b7e9ba7d2074119a
- entry-cand-20261223-2: open -> fixed, fixed at dadd3b54fc0e951c5db14f97b7e9ba7d2074119a

## Cost

invoke calls: sonnet miner=40, sonnet verify=13, fable synthesis=1, haiku headroom-probe=3
