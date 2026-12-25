# confusion census 2026-12-20

Project: dark_factory

## Method

```yaml
run_id: census-dark_factory-20261220
as_of_sha: 6de732bb2d3721fb7dc13c30a6cd074982dcf535
since: 14382f460bb00d9eb323bb9f5e746d101b2095bb
evidence:
  window:
  - '2026-11-20T00:00:00+00:00'
  - '2026-12-20T00:00:00+00:00'
  sessions_enumerated: 24402
  skipped_coded: 937
  skipped_zero_signal: 18030
  mined: 40
  ledger_rows: 1207
verification:
  confirmed: 2
  weakened: 0
  refuted: 9
  unverified: 0
cost:
  miner_calls: 40
  verify_calls: 15
  synthesis_calls: 1
  probe_calls: 3
  embedding_calls: 1
  wall_clock_secs: 1101.307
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
    cross_instrument: 1
  attached: 0
  adjudicated: 10
  ledger_created_this_run: false
  ledger_state: ok
  ledger_pruned: 152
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
  - batch 0: dup_rate=1.00 (total=20, succeeded=20, failed=0, saturated=True)
  - batch 1: dup_rate=0.95 (total=20, succeeded=20, failed=0, saturated=True)

## Screened

- per rule: title 0, session 0, key 0, cross_instrument 1
- inputs consumed: review-dark_factory-20261009, hotspot-survey-dark_factory-20261009, review-all-dark_factory-20261008
- re-observed from review-dark_factory-20261009 by key: "Oversized shared module forces index-based heredoc splicing that fails on stale offsets and leaves dead imports behind" → entry-cand-20261217-1 under fk-f7f1747302dc

## Adjudication

- model text-embedding-3-small; attach at cosine >= 0.9, cluster at >= 0.85; at most 10 queue cluster(s) per run
- embeddings: 1 request(s), 16 embedded, 1119 cached, 12 pruned
- queue depth: 1019 pending candidate(s) in 1019 cluster(s)
- processed this run: 10 cluster(s), 10 candidate(s)
- rejected: "Sub-agent dispatch with an unresolvable model alias fails silently at zero cost" (cand-20261219-2) for 1 candidate(s) across 1 session(s)
- rejected: "Python heredoc edit script writes backslash-escaped triple quotes into a source file, producing a SyntaxError" (cand-20261219-1) for 1 candidate(s) across 1 session(s)
- rejected: "Gap map and /prd overlay reference a nonexistent verifier module as the scoring authority" (cand-20261217-4) for 1 candidate(s) across 1 session(s)
- verified: "Path-scope guard reply packs three conditional remedies into one prose line, leaving the refused agent to choose its own recovery" (cand-20261217-3) for 1 candidate(s) across 1 session(s)
- rejected: "Merge-lane full_name prefixes non-task/ branches into a nonexistent ref, and merge_to_main silently falls back to worktree HEAD" (cand-20261217-2) for 1 candidate(s) across 1 session(s)
- verified: "Oversized shared module forces index-based heredoc splicing that fails on stale offsets and leaves dead imports behind" (cand-20261217-1) for 1 candidate(s) across 1 session(s)
- rejected: "Manifest checks with expect: present silently pass on nonexistent paths, so dead paths are never flagged" (cand-20261216-4) for 1 candidate(s) across 1 session(s)
- rejected: "Planning docs (gap map and /prd overlay) cite a verifier script path that does not exist, and the stale pointer is only caught by recon" (cand-20261216-3) for 1 candidate(s) across 1 session(s)
- rejected: "describe_shape.py labels absent optional TypedDict keys as 'default None', implying a default that does not exist, and no test checks that column" (cand-20261216-2) for 1 candidate(s) across 1 session(s)
- rejected: "Agent re-reads an unchanged background-measurement output file repeatedly instead of blocking on its completion" (cand-20261216-1) for 1 candidate(s) across 1 session(s)

## Verification

- handed all 1 novel cluster(s) to the verifier; operator verify cap: 150 (not reached).

## Origin x Manifestation Matrix

| origin \ manifested | implement | unknown |
| --- | --- | --- |
| implement | 0 | 1 |
| unknown | 1 | 0 |

## Synthesis

- applied: 2 phase refinement(s) to 2 cluster(s) and 2 new entr(ies); 0 correction(s) applied, 0 skipped
- standing, no new evidence: 98
- invariant violations this run: none
- unkeyed entries re-observed: 2

### New

- fk-12e74a11354f "Path-scope guard reply packs three conditional remedies into one prose line, leaving the refused agent to choose its own recovery": The DarkFactoryPathScopeViolation reply built by `PathGuardVerdict.to_error_dict` carries one remedy as structure and two as prose. The `error` text and the `suggested_project` field both say to resubmit to another project. The `hint` field is a single string, `_REJECTION_HINT`, holding two conditional remedies: correct `metadata.files` if the task belongs here, or resubmit with top-level `routing_override_reason` only when it must cite another project's paths. Under heuristic 12, structured data instead of meaningful strings, the conditions and actions of those two remedies exist only as sentence text the refused agent must parse. Under heuristic 2, simple control flows, the next step is a three-way branch that the reply leaves to the reader rather than laying out. In the one session sighted, the agent did not resubmit after the refusal and tried a scratch worktree under /tmp, which failed with no such file or directory. The verifier could not tie that behaviour to the reply, and the reply does not mention a /tmp worktree.

### Re-observed

- fk-bb99b8dda638 "Escalation resolve_issue rejects project_root, a parameter the repo instructions teach for every task operation" (gained 27f27d95-730e-4f1f-9d88-f35b8d1663c9/subagents/agent-afa188e135427bdf0): no change stated
- fk-9c36e1e93a30 "Agent passes project_id to get_task, which declares only project_root, and repeats the rejected shape across ids" (gained 81142a57-ae67-4e5f-81dd-b57b50223177): no change stated
- fk-77ff6c03f960 "Recon agent passes project_id to get_task, which declares only project_root, and repeats the identical rejected call across several task ids" (gained 81142a57-ae67-4e5f-81dd-b57b50223177): no change stated
- fk-0f5f8c88a148 "Ad-hoc probe scripts guess the shape of structured models (DeliveredCheck attributes, nested dict layout) and fail with AttributeError/KeyError" (gained f61bc92d-279b-4d12-a483-82bc4ea97cd2): no change stated
- fk-96c0ff94a356 "Digest not_found signal fires on command-not-found text quoted from documentation prose rather than an actual failed command" (gained f1e2876d-3e74-4222-9330-68ac3a7a9e47, 298d816e-484a-4675-ad8d-9549c8b89b08/subagents/agent-ac1f1dd92e07827d1): no change stated
- fk-f7f1747302dc "Oversized shared module forces index-based heredoc splicing that fails on stale offsets and leaves dead imports behind" (adopted from review-dark_factory-20261009; gained e692cafa-c2a4-4ca2-ad4c-7c2d527be12d): no change stated

### Phase Refinements

- fk-12e74a11354f: origin implement, manifested unknown (The verdict places the defect in how `PathGuardVerdict.to_error_dict` and `_REJECTION_HINT` build the reply, which is a property of the implemented code. The brief does not say which phase the refused session was working in, so the manifested phase stays unknown.)
- fk-f7f1747302dc: origin unknown, manifested implement (The cause describes an implementer restructuring shared/src/shared/usage_gate.py with index-based heredoc scripts, so the confusion showed up during implementation. The brief has no evidence of which phase let the file reach 3270 lines.)

### Notes

- unverified: fk-9c36e1e93a30 and fk-77ff6c03f960 may be one finding held under two keys. (evidence: Both gained the same session this run, 81142a57-ae67-4e5f-81dd-b57b50223177. Both titles describe project_id passed to get_task and the rejected call repeated, and both causes name task ids 177, 1305 and 699. They differ only in the stamped origin phase (unknown against recon).)
- unverified: fk-bb99b8dda638 gained a session this run although its standing status is fixed. (evidence: The brief lists the standing status as fixed and one gained subagent session. It does not say whether that session ran before or after the fix landed, so it cannot be read as a recurrence or as an older sighting.)
- unverified: The standing cause of fk-0f5f8c88a148 says no schema lookup is offered, which may no longer describe the repo's guidance. (evidence: The project instructions supplied with this run carry a 'Probing a model or a data file' section naming `scripts/describe_shape.py` for model and data shapes, with the DeliveredCheck `.name` error as its example. The brief does not say whether the gained session had that guidance or used it, so no correction is made.)
- unverified: The standing causes of fk-9c36e1e93a30 and fk-77ff6c03f960 may be partly overtaken by current guidance. (evidence: The project instructions supplied with this run state that task tools such as get_task identify the project by project_root alone and refuse project_id with unknown_argument. The brief does not say whether the gained session had that text.)
- unverified: The transient symptoms in fk-f7f1747302dc were not re-checked, and only the file size and the re-export shim were confirmed. (evidence: The verdict states that the follow-up probe was denied, and that the stale-offset AssertionError and the F401 unused imports are not observable in the current tree. It confirms 3270 lines and the `AccountPhase as AccountPhase` re-import at line 105.)
- unverified: The causal link between the path-scope reply's prose and the improvised /tmp worktree in fk-12e74a11354f is unproven. (evidence: The verdict's severity reason and its reason both say the session's later steps are session behaviour that could not be attributed to the reply. The finding rests on a single session.)

## Findings

- area map: briefing review/briefing.yaml; areas dashboard, escalation, fused-memory, orchestrator, repo, sampler, shared; overlay .claude/skills/review-all/project.md; rules `scripts/legibility/**` → `shared`, `scripts/**` → `repo`
- 5 re-observed finding(s) are unverified: the census does not re-verify a catalogued finding, so a sighting this run only appends to its last_seen.

| id | key | area | sub_area | anchor | tags | severity | evidence_source | statement | proposal | verdict | disposition | first_seen | last_seen | supersedes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| entry-cand-20261217-3 | fk-12e74a11354f | fused-memory |  | fused-memory/src/fused_memory/middleware/path_scope_guard.py::PathGuardVerdict | h12, h2, kind:confusion | low | agent-transcripts, present-tree | The DarkFactoryPathScopeViolation reply tells the agent to resubmit to suggested_project, or to follow a hint that says when to correct metadata.files instead and when the audited top-level routing_override_reason applies. The next step is therefore a branching decision buried in prose. After the trip, the session did not resubmit. It improvised a scratch worktree under /tmp, which failed with no such file or directory. Verifier: The reply is built as described in `PathGuardVerdict.to_error_dict`. The `error` text ends with 'Resubmit to the X project instead.' The structured `suggested_project` field repeats that remedy. The separate `hint` field is `_REJECTION_HINT`, a single prose string with two conditional remedies. One is 'if the task belongs here, correct metadata.files'. The other is 'only when it must cite another project's paths, resubmit with TOP-LEVEL routing_override_reason'. So the agent has to pick between three recoveries by reading prose. The sighting's later steps (no resubmit, a failed /tmp scratch worktree) are session behaviour, and I could not verify that the reply caused them. The reply does not push the agent toward a /tmp worktree. | Replace the single prose `_REJECTION_HINT` with structured `remedies` entries in `to_error_dict`, each with its own condition and exact action, for example `correct_metadata_files` and `resubmit_with_routing_override_reason`. | confirmed | filed:14689 | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| entry-cand-20261217-1 | fk-f7f1747302dc | shared |  | shared/src/shared/usage_gate.py | h14, h13, h6, kind:confusion | medium | agent-transcripts, present-tree | shared/src/shared/usage_gate.py is too large to edit or split by name, so the implementer restructures it with python3 heredoc scripts that cut and move ranges by hard-coded line indices (e.g. 'move 279..523 and 545..603'). Assertions on stale offsets fail with AssertionError, and each partial move leaves unused imports behind (F401 on claude_binary_spec, CliSubtype, parse_claude_cli_output, terminate_process_group), so the next change must first untangle a half-moved file. Verifier: shared/src/shared/usage_gate.py is still 3270 lines, well over the 2,000-line alarm in heuristic 14. A partial split has already happened: AccountPhase now lives in shared/account_state and is re-imported at line 105 as `AccountPhase as AccountPhase`, a re-export shim. The remaining file is still large, so edits and splits still tempt index-based heredoc splicing. I did not re-check the transient symptoms in the sighting (stale-offset AssertionError, F401 unused imports), because the follow-up probe was denied. They are not observable properties of the current tree. | Partition the module's top-level symbols into downward-importing submodules, as was started with shared/account_state, and move each one's tests with it. Drop the AccountPhase re-export shim once callers import from shared.account_state. | confirmed | open | review-dark_factory-20261009 | census-dark_factory-20261220 |  |
| cand-20261218-1 | fk-a01aaa192440 | orchestrator |  | orchestrator/src/orchestrator/build_canon.py::LegLauncher | h1, kind:confusion | low | agent-transcripts | LegLauncher.through starts scripts/canon_run.py as (sys.executable, '-I', primitive, 'exec', '--'). On a verify host sys.executable is the gate checkout's uv python-build-standalone CPython 3.13.x, which has neither os.pidfd_open nor signal.pidfd_send_signal. The primitive's shebang (#!/usr/bin/python3 -I, 3.12.3) is the interpreter that has them. The launcher overrode the primitive's own interpreter contract, and nothing checked the launched interpreter's capabilities. Every canonical-path verify leg failed in about 0.2s, no observation rows could arrive, the laptop needed a manual rollback, and gate κ (10789) would have failed the same way on the workstation. Verifier: The current tree no longer shows this. LegLauncher.through in orchestrator/src/orchestrator/build_canon.py returns (str(primitive), 'exec', '--'), and its docstring says the primitive is run by its own shebang, so the project chooses the interpreter rather than this process. No sys.executable launch of the canon primitive remains in build_canon.py. The one other sys.executable '-I' use in orchestrator/src is cli.py's host-hygiene script call, which is a different path. The reported sys.executable/-I launch is already fixed. I did not find scripts/canon_run.py at the path I tried, so I could not check its shebang or whether any capability check on the interpreter exists. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261219-2 | fk-88878f61f188 | repo |  | slug:opus-alias-model-not-found | kind:confusion | low | agent-transcripts | The task dispatches a sub-agent with the model alias 'opus', which the backend rejects as nonexistent. The run returns cost_usd=0.0 and no usable output, so the failure looks like an empty result rather than a configuration error. Verifier: The cluster describes a backend rejecting the alias 'opus' with model_not_found. That is a fact about an external model backend, not about this tree. The tree uses 'opus' as a default alias in orchestrator/src/orchestrator/config.py and agents/roles.py, and routing validates models fail-safe against routing.allowed_models. The tree already has a MODEL_NOT_FOUND classification in evals/measurement.py. I found no tree file that produces or teaches this failure, and I did not trace how the alias is resolved at dispatch. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261219-1 | fk-373c6e6411ea | repo |  | slug:heredoc-escaped-triple-quotes | h10, kind:confusion | low | agent-transcripts | An agent-authored python3 heredoc edit script inserted a docstring into harness.py with its triple quotes backslash-escaped (\"\"\"), so the written source is invalid Python. The agent does not verify the written text before running the gate, and the failure surfaces only later as ruff invalid-syntax errors. This is an escape-corruption mechanism, distinct from the closing-triple-quote mechanism in entry-cand-20260919-2. Verifier: The current tree does not show the fact. harness.py has no backslash-escaped triple quotes (the grep count is 0). The docstring 'The actionable L1s right now, or None when the queue cannot be read.' is at harness.py line 16690 with plain triple quotes. The corruption was a transient mistake in one agent's heredoc edit script, which was fixed before landing. It is not a persistent property of any file in this tree. Any cause lies in agent tooling, not in a file here. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261217-4 | fk-f825670ce571 | repo |  | slug:stale-verifier-reference | h11, kind:confusion | low | agent-transcripts | Planning docs (gap map and /prd overlay) name a verifier module at a path that does not exist, and describe its scoring contract (recomputing 12 dimensions from a parquet ledger and matching coherence_scores.json within 1e-12) as current. An agent following the docs would chase a nonexistent file and build against a wrong model of the verifier. Verifier: The tree has no gap map, no /prd overlay, no verify_bundle module, and no residual_ledger.parquet or coherence_scores.json reference. A grep for those names finds only the confusion-codebook.yaml entry that records this cluster. The planning docs that make the stale claim are not in this tree. They probably belong to another project that the session was working in, so this tree has no file to fix. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261217-2 | fk-39baa20418b6 | orchestrator |  | orchestrator/src/orchestrator/merge_lane/types.py::QueuedBranch | h10, h12, kind:confusion | low | agent-transcripts | The merge lane treats branch.full_name as the git ref, but full_name prepends 'task/' to branches outside the task/ namespace (e.g. 'docs/x' becomes 'task/docs/x'), a ref that does not exist. merge_to_main then resolves nothing, falls back to the worktree HEAD, and writes the merge subject for 'task/task/docs/x'. The intake already_merged fast path and snapshot_tip also miss, so the wrong ref propagates silently. Verifier: The current tree no longer shows the reported behaviour. QueuedBranch.of_ref in merge_lane/types.py keeps a ref outside the prefix namespace as its own full_name and bare_id, so 'docs/x' stays 'docs/x'. merge_lane/branch_resolution.py::resolve_queued_branch checks the live refs and builds the branch with of_ref. queue_store.py (line 913) and escalation/server.py (line 4795) both use it. The solo-branch path in worker.py builds its branch with of_ref (line 1481). The remaining QueuedBranch.parse call sites in workflow.py and harness.py take task-id branch names, which are always in the task/ namespace. The merge_to_main docstring states the merge subject is never 'task/task/<id>'. It also says the worktree-HEAD fallback applies only when the HEAD is ahead of main, and otherwise the full_branch fallback is kept so a misroute fails loudly. One weak spot remains: canonical_queued_branch_name and QueuedBranch.parse still return a nonexistent 'task/docs/x' if a caller passes them an external name. The types.py docstring already warns against that, and I found no production caller that does it. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261216-4 | fk-1c28ed5bd678 | shared |  | shared/src/shared/delivered_check_scope.py::stale_scope_paths | h10, kind:confusion | low | agent-transcripts | Checks on a path that does not exist return empty stderr, not an error. With expect: present, a dead path is inert: repointing it changes no verdict. Across 340 checks in 25 manifests, none errored, so a stale or wrong path cannot be caught by the verifier. Verifier: The tree does guard against dead paths in manifest checks. shared/src/shared/delivered_check_scope.py classifies each literal `paths` entry as LIVE, SYS_MODULES_SHIM, REMOVED or NEVER_EXISTED. `stale_scope_paths` flags REMOVED and shim entries on `expect=present` checks, because such a check 'can never go green'. shared/src/shared/delivered_check_polarity.py runs this at authoring time, and scripts/audit_delivered_checks.py runs it as a corpus audit. A `kind=path` check on a nonexistent path is not silent either: with `expect=present` it never goes green, so it holds its dependents. An absent check on a dead path is reported as `vacuous_absent` or `vacuous_live_gate`. I did not confirm that every dead-path case is flagged. A grep check can still match through another live path in the same `paths` list. The claim that none of 340 checks errored, and that a stale path cannot be caught, is a statement about one session's measurement, not an observable fact about the current tree. The only match for the quoted evidence is the codebook sighting itself. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261216-3 | fk-64b705aa968b | repo |  | slug:stale-verifier-script-pointer | h11, kind:confusion | low | agent-transcripts | A gap map and /prd overlay name a script path that is not in the tree, so an agent following the doc is sent to a nonexistent file. The stale reference is only caught incidentally by a recon agent. Verifier: The tree has no gap map or /prd overlay that cites a `*ify_bundle.py` script. Grep for `ify_bundle` finds only the codebook's own evidence quotes in docs/legibility/confusion-codebook.yaml and `reify_bundle.sh` under plans/hardware-bench-2026-10-21/. That script exists, and the files that mention it use the `.sh` name, not `.py`. The sighting describes a stale pointer in another project's planning docs, which this tree doesn't contain. It is not an observable fact about this tree. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261216-2 | fk-5b1531fe7e3e | repo |  | scripts/describe_shape.py::_status_text | h1, kind:confusion | low | agent-transcripts | The describe_shape.py tool prints a 'default None' column for TypedDict keys that are not required. TypedDicts have no defaults, so an absent optional key raises KeyError when indexed. The tool's output therefore misstates key presence, and the test suite does not assert on the required/default column, so the error is not caught. Verifier: The current tree no longer shows this. In scripts/describe_shape.py, `_status_text` renders a TypedDict key that may be absent as 'optional (may be absent)' (Presence.MAY_BE_ABSENT). It prints 'default <text>' only for Presence.DEFAULT, and TypedDict keys never get that presence. scripts/tests/test_describe_shape.py::test_render_model_marks_a_typeddict_key_that_may_be_absent_without_claiming_a_default covers the `_Partial`, `_Mixed` and `_Child` fixtures. It asserts that 'default' is absent from the line and that required keys end with 'required'. So the output is correct and the status column is tested. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| cand-20261216-1 | fk-cc99075fd9c8 | repo |  | slug:read-poll-background-output | h13, kind:confusion | low | agent-transcripts | Background measurement runs are polled by repeatedly calling Read on the output file, which returns the same content until the run finishes, instead of using a blocking wait. This wastes turns and context, and is a related but distinct variant of the Bash ps/pgrep busy-poll pattern already in the codebook. Verifier: The cluster describes a session's runtime behaviour: 11 repeated Read calls on /tmp/14139-measure.out, a file outside the tree. It is not an observable fact about the current tree. I searched plans/confusion-reduction-prd.md for 'measure.out', 'busy-poll' and 'run_in_background' and found nothing. No existing tracked file shows teaching or producing this polling pattern. The cause lies in agent and tooling behaviour that this tree does not contain. |  | refuted | refuted | census-dark_factory-20261220 | census-dark_factory-20261220 |  |
| entry-cand-20261122-3 | fk-bb99b8dda638 | escalation |  | escalation/src/escalation/server.py::resolve_issue | h10, h3, kind:confusion | low | agent-transcripts | CLAUDE.md tells agents to pass project_root on task operations, which are fused-memory tools. The escalation MCP server's resolve_issue takes no such keyword, so an agent carrying that habit across servers gets a pydantic unexpected_keyword_argument error. The call fails and the agent spends a turn working out the real signature. No guidance says which servers accept project_root. |  | unverified | fixed:3200ad0ea5efa1dc2b84c786a4224496971a7001 | census-dark_factory-20261124 | census-dark_factory-20261124, census-dark_factory-20261210, census-dark_factory-20261220 |  |
| entry-cand-20261118-7 | fk-9c36e1e93a30 | repo |  | CLAUDE.md | h11, h10, kind:confusion | low | agent-transcripts | The write-tagging convention teaches project_id for memory writes and project_root for task operations. The agent merged the two and sent both arguments to get_task. The tool's schema was not loaded in the prompt, so it was never consulted. The same rejected call shape was repeated for three task ids (177, 1305, 699) instead of being corrected after the first rejection. Each rejection wastes a turn. |  | unverified | filed:14690 | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261220 |  |
| entry-cand-20261120-2 | fk-77ff6c03f960 | fused-memory |  | fused-memory/src/fused_memory/server/tools.py::get_task | h11, h1, h10, kind:confusion | low | agent-transcripts | fused-memory tools disagree on how they identify the project: some take project_id and others take only project_root. An agent that carries project_id over from write-tagging habits or from sibling tools sends it to get_task and is rejected with unknown_argument. The rejection names the declared parameters, but the agent repeats the same wrong shape for ids 177, 1305 and 699 instead of correcting it after the first error. Each rejected call costs a turn and risks the agent giving up on the lookup. |  | unverified | filed:14690 | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261220 |  |
| entry-cand-20261110-4 | fk-0f5f8c88a148 | shared |  | shared/src/shared/capability_manifest.py::DeliveredCheck | h1, h12, kind:confusion | low | agent-transcripts | The agent writes throwaway scripts against pydantic models and loaded JSON without first inspecting their fields. It reads `.name` on `DeliveredCheck` and slices a dict as if it were a list. Each guess costs a failed run and a retry, and no schema lookup is offered. This matches the pattern of entry-cand-20261008-5 and entry-cand-20260912-25, applied to a different structure. |  | unverified | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261220 |  |
| entry-cand-20261206-5 | fk-96c0ff94a356 | shared |  | scripts/legibility/detectors.py::NOT_FOUND_PATTERNS | h12, h10, kind:confusion | low | agent-transcripts | The digest's not_found extractor matches the phrase 'command not found' inside a tool result that is prose quoting a doc line about exit code 127, so the signal counts a non-failure as a real command failure. |  | unverified | open | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261215, census-dark_factory-20261220 |  |

## Filed Tasks

| finding_key | title | step | resolution | task_id | ticket | disposition | project_root | note |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fk-12e74a11354f | Path-scope guard reply packs three conditional remedies into one prose line, leaving the refused agent to choose its own recovery | curator | created | 14689 | tkt_0RYBD5H2VGV5J95NDSX2236PQK | filed:14689 |  |  |
| fk-9c36e1e93a30 | Agent passes project_id to get_task, which declares only project_root, and repeats the rejected shape across ids | curator | created | 14690 | tkt_0RYBD5N2FRD34V2Z10PDD3V407 | filed:14690 |  | §8 step 1c: done task 13521 carries the key and the finding is still present |
| fk-77ff6c03f960 | Recon agent passes project_id to get_task, which declares only project_root, and repeats the identical rejected call across several task ids | curator | combined | 14690 | tkt_0RYBD5RM8YWD929BSJNY11KFK7 | filed:14690 |  |  |

## Structural

These verified findings are structural (contract §6, D6): recorded in the codebook and NOT filed; each goes to deliberation with the human, then a program doc and /prd.

| finding_key | entry_id | title | anchor |
| --- | --- | --- | --- |
| fk-f7f1747302dc | entry-cand-20261217-1 | Oversized shared module forces index-based heredoc splicing that fails on stale offsets and leaves dead imports behind | shared/src/shared/usage_gate.py |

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
| entry-cand-20261118-7 | fk-9c36e1e93a30 | tkt_0RXZ3MWS2R0E9TZ2AF7SP84HHE | 13521 | done | done -> re-verified present (re-filed, supersedes 13521) | filed:14690 |  |
| entry-cand-20261120-2 | fk-77ff6c03f960 | tkt_0RXZ3MZQQN82MT4EZV2YEPQK81 | 13521 | done | done -> re-verified present (re-filed, supersedes 13521) | filed:14690 |  |
| entry-cand-20261110-4 | fk-0f5f8c88a148 | tkt_0RY57PQ2XZN32P49QA6RYDC3HQ | 14067 | done | done -> re-verified gone (fixed at 6de732bb2d3721fb7dc13c30a6cd074982dcf535) | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 |  |
| entry-cand-20261209-6 | fk-69c51ef1187a | tkt_0RXZ3N01T6F1V0NE1WV3WAKQFM | 13522 | done | done -> entry already fixed | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb |  |
| entry-cand-20261206-6 | fk-dae2a050b5d3 |  | 9721 | pending | live | filed:9721 |  |
| entry-cand-20261214-4 | fk-a1fdb3bf95d4 | tkt_0RY57PPRH39PH34CT7V0XP34R2 | 14066 | done | done -> re-verified gone (fixed at 6de732bb2d3721fb7dc13c30a6cd074982dcf535) | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 |  |

- entry-cand-20261110-4: open -> fixed, fixed at 6de732bb2d3721fb7dc13c30a6cd074982dcf535
- entry-cand-20261214-4: open -> fixed, fixed at 6de732bb2d3721fb7dc13c30a6cd074982dcf535

## Cost

invoke calls: sonnet miner=40, sonnet verify=15, fable synthesis=1, haiku headroom-probe=3
