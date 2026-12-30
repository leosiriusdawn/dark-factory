# confusion census 2026-12-25

Project: dark_factory

## Method

```yaml
run_id: census-dark_factory-20261225
as_of_sha: edb2ef89326a07864b30d7d443646a052b8788bc
since: 6de732bb2d3721fb7dc13c30a6cd074982dcf535
evidence:
  window:
  - '2026-11-25T00:00:00+00:00'
  - '2026-12-25T00:00:00+00:00'
  sessions_enumerated: 24733
  skipped_coded: 813
  skipped_zero_signal: 18410
  mined: 40
  ledger_rows: 1036
verification:
  confirmed: 3
  weakened: 0
  refuted: 10
  unverified: 0
cost:
  miner_calls: 40
  verify_calls: 16
  synthesis_calls: 1
  probe_calls: 3
  embedding_calls: 1
  wall_clock_secs: 1805.822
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
  ledger_pruned: 297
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
    gone: 1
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
  - batch 1: dup_rate=0.95 (total=20, succeeded=20, failed=0, saturated=True)

## Screened

- per rule: title 0, session 0, key 0, cross_instrument 0
- inputs consumed: review-dark_factory-20261009, hotspot-survey-dark_factory-20261009, review-all-dark_factory-20261008
- surfaced by key, verified (re-observes fixed entry-cand-20260921-26): "Spawn launcher path built from an empty root prefix collapses to /skills/spawn/spawn-claude.sh and fails as bash command-not-found, which looks like the launcher's documented exit 127"

## Adjudication

- model text-embedding-3-small; attach at cosine >= 0.9, cluster at >= 0.85; at most 10 queue cluster(s) per run
- embeddings: 1 request(s), 17 embedded, 1122 cached, 12 pruned
- queue depth: 1021 pending candidate(s) in 1021 cluster(s)
- processed this run: 10 cluster(s), 10 candidate(s)
- rejected: "Recon agent repeatedly calls a nonexistent MCP tool name (count_memories_by_metadata) instead of a tool the server exposes" (cand-20261224-3) for 1 candidate(s) across 1 session(s)
- rejected: "Scripted heredoc source edit asserts a guessed old-string anchor that is not in the file, failing the edit and forcing a re-read" (cand-20261224-2) for 1 candidate(s) across 1 session(s)
- verified: "Cross-subproject imports fail at collection under verify's `uv run --project` despite root conftest sys.path wiring" (cand-20261224-1) for 1 candidate(s) across 1 session(s)
- rejected: "systemd-run --user launch environment omits user-local bin dirs, so the codex agent CLI is not found" (cand-20261223-5) for 1 candidate(s) across 1 session(s)
- rejected: "preview_evaluate probes script in-page waits of up to 60s, but the tool hard-times-out at 15s, so each wait-based probe fails" (cand-20261223-4) for 1 candidate(s) across 1 session(s)
- rejected: "Chained sleep commands trip the Bash sleep guard and the agent retries near-identical variants instead of using a blocking wait primitive" (cand-20261223-3) for 1 candidate(s) across 1 session(s)
- verified: "Landlock sandbox exec cannot resolve the codex binary in its inner command PATH" (cand-20261223-2) for 1 candidate(s) across 1 session(s)
- rejected: "Write tool atomic temp-file write denied with EACCES in scripts/tests directory, forcing a placeholder write" (cand-20261223-1) for 1 candidate(s) across 1 session(s)
- rejected: "Manifest resync silently skips legacy records lacking delivered_checks_stamp, and no pipeline role may repair them" (cand-20261220-3) for 1 candidate(s) across 1 session(s)
- rejected: "Implementer's test imports reference a new package's submodules that don't exist yet, so each missing module surfaces as a separate ModuleNotFoundError in a serial sequence" (cand-20261220-2) for 1 candidate(s) across 1 session(s)

## Verification

- handed all 3 novel cluster(s) to the verifier; operator verify cap: 150 (not reached).

## Origin x Manifestation Matrix

| origin \ manifested | verify | ops | unknown |
| --- | --- | --- | --- |
| unknown | 1 | 1 | 1 |

## Synthesis

- applied: 0 phase refinement(s) to 0 cluster(s) and 0 new entr(ies); 0 correction(s) applied, 0 skipped
- standing, no new evidence: 100
- invariant violations this run: none
- unkeyed entries re-observed: 2

### New

- fk-ba332d964ae9 "Spawn launcher path built from an empty root prefix collapses to /skills/spawn/spawn-claude.sh and fails as bash command-not-found, which looks like the launcher's documented exit 127": skills/spawn/SKILL.md writes every launcher command as `$DARK_FACTORY_ROOT/skills/spawn/spawn-claude.sh ...` and has no guard for that variable being unset or empty. In one watcher-rotation subagent session the path collapsed to `/skills/spawn/spawn-claude.sh` and bash answered 127 'command not found'. Under heuristic 10, clear invariants, informatively, redundantly, uniformly enforced, the invariant that the root is set is not enforced at the spawn invocation, although the sibling `scripts/watcher-rearm.sh` calls do guard it with exit 2 and a stderr diagnostic. Under heuristic 1, informative names, exit code 127 is documented as 'launcher itself failed' but here it also arrived from bash before the launcher ran, so the code does not say which of the two happened. Severity is low: the failure was loud and the agent recovered by retrying with an absolute path.
- fk-c5b02953d4f1 "Cross-subproject imports fail at collection under verify's `uv run --project` despite root conftest sys.path wiring": The root conftest.py appends every workspace subproject's `src/` to `sys.path`, while verify.py scopes commands with `uv run --project <sub>` and `orchestrator/pyproject.toml` declares only `escalation` and `dark-factory-shared` as workspace sources. Under heuristic 13, files make internal sense in isolation, conftest.py read alone suggests every subproject is importable, and the limit on installed dependencies is only visible from verify.py and the subproject's pyproject. Under the Comments stance, the conftest docstring and comments describe the path wiring without saying it does not widen the dependency set. Under heuristic 11, SPOT, what is importable is stated in two places that disagree: the conftest path list and each subproject's declared dependencies. The verifier read both files but did not reproduce the collection failure. Severity is low: the cost is a one-off diagnosis in one session, and it applies only when a change adds a cross-subproject import.
- fk-20b67e8d1dc2 "Landlock sandbox exec cannot resolve the codex binary in its inner command PATH": shared/src/shared/sandbox/landlock_exec.py::main calls `os.execvp(inner[0], inner)` and on FileNotFoundError prints 'landlock_exec: inner command not found: <cmd>' with exit 127. `build_landlock_command` passes the inner command through unchanged, and nothing in the sandbox package resolves the binary first. Under heuristic 10, clear invariants, informatively, redundantly, uniformly enforced, the violation names the command but not the PATH that was searched, and the requirement that the binary be resolvable is checked only at exec. Under heuristic 7, prefer stateless interactions between modules, the call does not carry what it needs: a bare `codex` depends on whatever PATH the caller's environment happens to hold. The wrapper does not alter PATH, so the cause's 'without the agent runtime binary on its PATH' describes the inherited environment, not something the wrapper does. It was not confirmed that this session's environment lacked the binary. Severity is low: the failure is loud and seen in one session.

### Re-observed

- fk-924b3184f5e3 "Digest guard-trip detector counts source-diff text containing 'blocked:' as a guard trip" (gained f77db025-bcdd-4d69-9dd2-00810d5ecaac): no change stated
- fk-0f5f8c88a148 "Ad-hoc probe scripts guess the shape of structured models (DeliveredCheck attributes, nested dict layout) and fail with AttributeError/KeyError" (gained 43ec1b64-f16c-4da2-9976-998d1b569604): no change stated
- fk-96c0ff94a356 "Digest not_found signal fires on command-not-found text quoted from documentation prose rather than an actual failed command" (gained 6324e0d3-4bf0-43b7-b3b8-cb29a6ffb912, 9935e5d8-36b9-4b99-a886-f96e9ec0f773/subagents/agent-acd5cfc5a4c85d0a7, f77db025-bcdd-4d69-9dd2-00810d5ecaac, 8434e948-8c6c-4999-81aa-2990942d91d2): no change stated

### Notes

- unverified: fk-0f5f8c88a148 stands as fixed yet gained a session this run. The fix may not reach every session, or the session may predate it. (evidence: The brief lists standing status 'fixed' and one gained session, 43ec1b64-f16c-4da2-9976-998d1b569604, with no verdict this run. Whether that session had the shape-probing guidance available was not checked.)
- unverified: fk-20b67e8d1dc2 may be the same finding as the codebook's cand-20261223-5 and not a distinct one. (evidence: The verdict says the failure is 'probably the same cause as cand-20261223-5', which links the same message to a systemd-run --user PATH lacking ~/.local/npm-global/bin. It also says this session's environment was not confirmed to lack the binary.)
- unverified: The collection failure behind fk-c5b02953d4f1 was inferred from reading conftest.py and verify.py, not reproduced. (evidence: The verdict states: 'I did not reproduce the collection failure. It follows from reading the two files.')
- unverified: The digest's not_found false positive (fk-96c0ff94a356) gained four sessions in one run, which may mean it is more frequent than its low standing severity suggests. No verdict re-judged severity this run, so none is changed here. (evidence: The brief lists four gained sessions for fk-96c0ff94a356 with verdict null.)
- unverified: Two digest signal false positives appeared in the same session, so that session's digest score may be inflated by both the 'blocked:' and the 'command not found' substring matches. (evidence: Session f77db025-bcdd-4d69-9dd2-00810d5ecaac is a gained session of both fk-924b3184f5e3 and fk-96c0ff94a356.)
- unverified: The spawn-launcher finding fk-ba332d964ae9 and the landlock finding fk-20b67e8d1dc2 share a symptom: an exit 127 that does not tell the reader whether the path, the PATH or the launched program was at fault. (evidence: Both verdicts describe a 127 'command not found' whose message omits the underlying cause: an empty root prefix in one, an unnamed PATH in the other. The two were not checked for a common mechanism.)

## Findings

- area map: briefing review/briefing.yaml; areas dashboard, escalation, fused-memory, orchestrator, repo, sampler, shared; overlay .claude/skills/review-all/project.md; rules `scripts/legibility/**` → `shared`, `scripts/**` → `repo`
- 3 re-observed finding(s) are unverified: the census does not re-verify a catalogued finding, so a sighting this run only appends to its last_seen.

| id | key | area | sub_area | anchor | tags | severity | evidence_source | statement | proposal | verdict | disposition | first_seen | last_seen | supersedes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| entry-cand-20261214-6 | fk-ba332d964ae9 | repo |  | skills/spawn/SKILL.md | h10, h1, kind:confusion | low | agent-transcripts, present-tree | A watcher rotation invoked skills/spawn/spawn-claude.sh through a path whose root prefix was empty, so it resolved to /skills/spawn/spawn-claude.sh. Bash's own 127 'command not found' is indistinguishable from the launcher's documented 127. The agent had to work out that the prefix was missing and retry with an absolute path. The prompt or skill gives no anchored absolute path for the launcher and no way to tell the two 127s apart. Verifier: skills/spawn/SKILL.md gives every launcher command as `$DARK_FACTORY_ROOT/skills/spawn/spawn-claude.sh ...` (lines 77, 86, 95 and 104) and has no guard for that variable being unset or empty. An empty value collapses the path to `/skills/spawn/spawn-claude.sh`, and bash then answers 127 'command not found'. spawn-claude.sh documents 127 as 'launcher itself failed' (header lines 92 and 111, and `exit 127` at many sites), and SKILL.md's exit table also lists 127. So the two 127s cannot be told apart. The sibling `scripts/watcher-rearm.sh` calls do carry an unset-`DARK_FACTORY_ROOT` guard (exit 2 with a stderr diagnostic), but the spawn invocation has none. | Make the invocation examples fail fast on an empty root (for example `"${DARK_FACTORY_ROOT:?}/skills/spawn/spawn-claude.sh"`), and note that a 127 whose stderr says 'command not found' for a path starting `/skills/` comes from bash with an unset root, not from the launcher. | confirmed | filed:15386 | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| entry-cand-20261224-1 | fk-c5b02953d4f1 | repo |  | conftest.py | h13, comments, h11, kind:confusion | low | agent-transcripts, present-tree | verify.py runs `uv run --project <subproject> pytest <subproject>/tests/...`, which limits the environment to one subproject, while the root conftest.py puts all workspace subprojects' src/ on sys.path. Imports from other subprojects therefore raise ModuleNotFoundError/reportMissingImports at collection, and the agent must diagnose an environment-wiring fault rather than a code fault. Verifier: Both halves of the claim hold in the current tree. The root conftest.py appends every subproject's `src/` to `sys.path` (cockpit, dashboard, escalation, fused-memory, orchestrator, sampler, shared). `orchestrator/pyproject.toml` declares only `escalation` and `dark-factory-shared` as workspace sources, and verify.py scopes commands with `uv run --project <sub>`. A test or module in one subproject that imports another subproject, for example `fused_memory`, is therefore importable by path but missing its third-party dependencies in that subproject's uv environment. The failure shows up at collection as ModuleNotFoundError or reportMissingImports. conftest.py's docstring and comments describe the path wiring as if every subproject were importable. They never say that `uv run --project` limits the installed dependencies to the one subproject, so an agent can misread the failure as a code fault. I did not reproduce the collection failure. It follows from reading the two files. | Add a note to the module docstring that the sys.path wiring does not widen the dependency set, so under `uv run --project <sub>` a cross-subproject import outside that subproject's declared workspace dependencies fails at collection and the subproject's pyproject dependencies must be extended. | confirmed | filed:15387 | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| entry-cand-20261223-2 | fk-20b67e8d1dc2 | shared |  | shared/src/shared/sandbox/landlock_exec.py::main | h10, h7, kind:confusion | low | agent-transcripts, present-tree | The sandbox wrapper runs the agent's inner command without the agent runtime binary on its PATH, so the codex invocation fails as command-not-found inside the sandbox. Verifier: The message is still emitted. shared/src/shared/sandbox/landlock_exec.py::main calls os.execvp(inner[0], inner) and prints 'landlock_exec: inner command not found: {inner[0]}' with exit 127 on FileNotFoundError. shared/src/shared/sandbox/landlock.py::build_landlock_command passes inner_cmd through unchanged, so a bare 'codex' is looked up on whatever PATH the caller inherited. The tree has no step that resolves the binary before the wrapper (no shutil.which or absolute-path resolution in the sandbox package), and the error does not say PATH was the cause. The codebook's cand-20261223-5 links the same message to a systemd-run --user PATH that lacks ~/.local/npm-global/bin. I did not confirm that this session's environment lacked the binary. The cluster's 'wrapper strips the PATH' wording is loose: the wrapper does not alter PATH, it only fails to resolve the binary, and it reports the failure without naming the PATH. | In the FileNotFoundError branch, also print the PATH that was searched, so the message names the cause (a PATH that lacks the binary) and not only the command. | confirmed | filed:15388 | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261126-2 | fk-9c36e1e93a30 | repo |  | CLAUDE.md | h11, kind:confusion | low | agent-transcripts | The agent cd'd into the orchestrator/ member directory and ran .venv/bin/python, assuming each package has its own venv. The workspace has a single root .venv, and the probe's ls output shows it one level up (../.venv). The resulting command-not-found (rc=127) cost a turn. The venv location cannot be derived from cwd, and nothing at the point of use stated it. Verifier: The single-root-.venv layout is real: the root has .venv and no member directory has one. But the tree already guards against this confusion. CLAUDE.md, in its 'Locating installed code' section, states the workspace has ONE root .venv per tree, that no member carries its own, and that the venv path cannot be derived from cwd. It also tells agents to name the checkout's own .venv/bin/python and to ask the interpreter. The rc=127 came from an agent not following that guidance, and no existing file fails to guard against it. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261204-4 | fk-f825670ce571 | repo |  | slug:stale-verifier-reference | h11, kind:confusion | low | agent-transcripts | Planning artifacts (the gap map and the /prd overlay) name a file path that is stale or wrong, and nothing checks those references against the tree. A downstream agent that trusts the path is misdirected until it notices the file is absent. The fix is to have the producer derive scores and paths from the real module rather than from the artifact. Verifier: The tree has no verify_bundle.py file, and no gap map file. The only matches for 'verify_bundle' are in plans/confusion-census-2026-12-20.{md,json}, which record this same cluster. The in-tree /prd overlay, skills/prd/references/project-overlay.md, does not reference it. The 2026-12-20 census already refuted the same cluster as cand-20261217-4. The stale planning docs belong to another project's session, so this tree has no file that produces or fails to guard against the confusion. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261224-3 | fk-b8d8ce5393d1 | fused-memory |  | fused-memory/src/fused_memory/server/tools.py::count_memories_by_metadata | h11, kind:confusion | low | agent-transcripts | The recon agent's model of the fused-memory tool surface does not match the tools the server actually registers. It invokes count_memories_by_metadata, which the harness rejects as unavailable, and repeats the call across several task ids without falling back to a valid tool. Verifier: The tool name is real and registered. `fused-memory/src/fused_memory/server/tools.py::count_memories_by_metadata` is an `@mcp.tool()` that takes `project_id` and `filters`. The stage2 prompt (`fused-memory/src/fused_memory/reconciliation/prompts/stage2.py`) tells the agent to call `mcp__fused-memory__count_memories_by_metadata(project_id=..., filters={...})`, which matches the server's declared arguments. The sighting's error was 'No such tool available' for the project solar_challenge session. That message comes from the harness and the tool allowlist or deferred-tool loading, which this tree does not contain. The same tool appears in earlier codebook entries as a call-shape or ToolSearch problem, not as a nonexistent tool. So the claim that the agent's model of the surface does not match what the server registers is not an observable fact about this tree. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261224-2 | fk-e802e2e81c67 | repo |  | slug:agent-heredoc-edit-guessed-anchor | kind:confusion | low | agent-transcripts | The agent wrote a python3 heredoc edit script whose old-text literal was not present in the target file. The script's assertion fired, so the edit was not applied and the agent had to re-read the file before retrying. Verifier: The cluster describes an agent's own python3 heredoc edit whose guessed old-string literal was absent, so its assertion failed. That is agent behaviour in the session, not an observable fact about the current tree. No file in the tree produces, teaches or fails to guard against it, and the tree contains no edit tooling that could be at fault. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261223-5 | fk-13dd1096eb4c | repo |  | slug:systemd-run-user-path-codex | h10, kind:confusion | low | agent-transcripts | Eval and gate runs launched through systemd-run --user inherit a PATH that lacks ~/.local/npm-global/bin, so the codex CLI fails with 'inner command not found' while the caller sees only a generic error. Verifier: The claim concerns the PATH of an ad-hoc `systemd-run --user` session on the host, which is tooling outside this tree. The tree's own units (scripts/*.service) already set PATH with /home/leo/.local/npm-global/bin first. The only 'inner command not found' message in the tree is in shared/src/shared/sandbox/landlock_exec.py. It reports a missing binary by name and does not point to a defect in the tree. I found no tree file that launches codex through systemd-run --user without that PATH. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261223-4 | fk-cdf63d2ee2c0 | repo |  | slug:preview-evaluate-timeout | h11, kind:confusion | low | agent-transcripts | The agent writes async in-page evaluate scripts that poll for up to 60 seconds (and 10 to 12 seconds in other variants), while the preview tool's undocumented evaluate limit is 15000ms. Each such probe fails with a timeout, and the agent retries the same pattern. Verifier: The preview tool and its 15000ms evaluate limit are not in this tree. A grep for 'preview_evaluate', '15000ms' and 'evaluate timed out' finds only the codebook entry for this candidate (docs/legibility/confusion-codebook.yaml) and an unrelated baseline.json. No file here defines the limit, teaches the agent to write long in-page waits, or fails to guard against them. The confusion comes from external tooling, so there is no observable fact about the tree to confirm. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261223-3 | fk-7b6ea18463e4 | orchestrator |  | orchestrator/src/orchestrator/agents/harness_guidance.py | kind:confusion | low | agent-transcripts | The harness Bash guard rejects sleep chains and directs the agent to Monitor or run_in_background. The agent kept issuing sleep-chain variants (sleep 20, sleep 45 with uptime, sleep 15) across many turns rather than switching to the directed primitive. Verifier: The sleep guard is harness behaviour outside this tree, and the tree already warns against the retry pattern. orchestrator/src/orchestrator/agents/harness_guidance.py (lines ~137-152) tells agents that the anti-polling guard blocks foreground sleep and not to retry with a different sleep spelling. It directs them to Monitor with an until-loop. I found no file in the tree that produces or teaches the confusion, and none that fails to guard against it. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261223-1 | fk-0151ff544de9 | repo |  | slug:write-tool-eacces-temp-file | h1, kind:confusion | low | agent-transcripts | The Write tool's write-to-temp-then-rename path returns EACCES in a repository test directory, so the agent's write fails with no fallback and it resorts to writing placeholder content. The digest does not show whether the directory permissions or the tool's temp-file strategy caused the denial. Verifier: The directory scripts/tests is writable (drwxrwxr-x, owner leo), and test_known_red_end_to_end_check.py exists as a normal writable file (-rw-rw-r--). Nothing in the tree explains the EACCES. It came from the Write tool's temp-file strategy or from sandbox behaviour in a dispatched session, and both lie outside this tree. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261220-3 | fk-b579960c68f2 | fused-memory |  | fused-memory/src/fused_memory/server/manifest_resync.py::_legacy_kind | h10, kind:confusion | low | agent-transcripts | _legacy_kind treats a changed delivered check on a record without delivered_checks_stamp as 'diverged' and does not write it, so the fix never reaches that record. Only an explicit update_task call can fix it, and no architect, implementer, debugger, or steward role is permitted to make that call. Verifier: The code half is accurate. In fused-memory/src/fused_memory/server/manifest_resync.py, `decide_resync` sends a block with no usable stamp to `_legacy_kind`. That function returns IN_SYNC for equal lists and FAST_FORWARD only for a pure addition with unique names. A changed or removed check gives DIVERGED, and `ResyncDecision.writes` is true only for FAST_FORWARD or `refresh_stamp`, so a DIVERGED block is not written. The behaviour is not silent, though. The module docstring documents the rule: a block with no stamp fast-forwards only when the sidecar merely adds capabilities, since adding cannot undo a repair. DIVERGED is a reported ResyncKind, and the report names an invalid stamp as `invalid_stamp`. This is deliberate and legible, so it is not an unguarded confusion. I did not check the claim that no pipeline role may call `update_task`. It is a statement about role permissions in the session's tooling, and I did not trace it to a file in this tree. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| cand-20261220-2 | fk-31d06ada58f8 | repo |  | slug:landing-probe-missing-submodules | h13, kind:confusion | low | agent-transcripts | A new package (orchestrator/landing_probe) was created with only __init__.py, while tests and modules import several not-yet-written submodules (function_shapes, landing_diff, outcomes, store, scratch, pytest_run, probe). Each run reveals only the next missing import, so the agent learns the required module layout one failure at a time instead of from a single upfront list of the package's expected modules. Verifier: The tree has no orchestrator/landing_probe package. I found no `landing_probe` directory under orchestrator/, and no `orchestrator.landing_probe` import in any source or test file. The only hits are a log-message string in fused-memory's live_workflow_section.py, the codebook entry itself, and a review report. The cited ModuleNotFoundError came from a task worktree's in-progress TDD state, where tests were written before their modules. That is not a fact about the current tree. No existing file teaches or fails to guard against this. |  | refuted | refuted | census-dark_factory-20261225 | census-dark_factory-20261225 |  |
| entry-cand-20261118-6 | fk-924b3184f5e3 | shared |  | scripts/legibility/detectors.py::DF_GUARD_PATTERNS | h12, h10, h1, kind:confusion | medium | agent-transcripts | The signal scorer keyed on the substring 'blocked:' and matched an added test-helper line (`def _reasons(mark_blocked: AsyncMock)`), where it is an identifier plus a type annotation. It was recorded as a df_guard and given a score of 3.0, although no guard fired. Later triage reads this as evidence of a refused call and has to re-read the raw transcript to find out otherwise. |  | unverified | open | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261225 |  |
| entry-cand-20261110-4 | fk-0f5f8c88a148 | shared |  | shared/src/shared/capability_manifest.py::DeliveredCheck | h1, h12, kind:confusion | low | agent-transcripts | The agent writes throwaway scripts against pydantic models and loaded JSON without first inspecting their fields. It reads `.name` on `DeliveredCheck` and slices a dict as if it were a list. Each guess costs a failed run and a retry, and no schema lookup is offered. This matches the pattern of entry-cand-20261008-5 and entry-cand-20260912-25, applied to a different structure. |  | unverified | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261220, census-dark_factory-20261225 |  |
| entry-cand-20261206-5 | fk-96c0ff94a356 | shared |  | scripts/legibility/detectors.py::NOT_FOUND_PATTERNS | h12, h10, kind:confusion | low | agent-transcripts | The digest's not_found extractor matches the phrase 'command not found' inside a tool result that is prose quoting a doc line about exit code 127, so the signal counts a non-failure as a real command failure. |  | unverified | open | census-dark_factory-20261210 | census-dark_factory-20261210, census-dark_factory-20261215, census-dark_factory-20261220, census-dark_factory-20261225 |  |

## Filed Tasks

| finding_key | title | step | resolution | task_id | ticket | disposition | project_root | note |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fk-ba332d964ae9 | Spawn launcher path built from an empty root prefix collapses to /skills/spawn/spawn-claude.sh and fails as bash command-not-found, which looks like the launcher's documented exit 127 | curator | created | 15386 | tkt_0RYHJEF72DXZP5JVAPE4XWGSNN | filed:15386 |  |  |
| fk-c5b02953d4f1 | Cross-subproject imports fail at collection under verify's `uv run --project` despite root conftest sys.path wiring | curator | created | 15387 | tkt_0RYHJEFHH9X5D4SEWKW5ZZTAQA | filed:15387 |  |  |
| fk-20b67e8d1dc2 | Landlock sandbox exec cannot resolve the codex binary in its inner command PATH | curator | created | 15388 | tkt_0RYHJEFSS7A1W7C28ZZ0S2345M | filed:15388 |  |  |
| fk-9c36e1e93a30 | Agent passes project_id to get_task, which declares only project_root, and repeats the rejected shape across ids | curator | combined | 14690 | tkt_0RYHJEKRQCXS32KZD3AYVRQXDN | filed:14690 |  | §8 step 1c: done task 14690 carries the key and the finding is still present |
| fk-77ff6c03f960 | Recon agent passes project_id to get_task, which declares only project_root, and repeats the identical rejected call across several task ids | curator | combined | 14690 | tkt_0RYHJEPM2M5GMEB2VXMFT3C4CN | filed:14690 |  |  |

## Structural

_no structural findings this run._

## Dispositions

- Re-verify at as_of_sha (D8): 3 due, 3 offered, 1 gone, 2 present, 0 inconclusive, 0 deferred by the verify cap.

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
| entry-cand-20261118-7 | fk-9c36e1e93a30 | tkt_0RXZ3MWS2R0E9TZ2AF7SP84HHE | 13521 | done | done (task 14690 decides the entry) | filed:14690 |  |
| entry-cand-20261118-7 | fk-9c36e1e93a30 | tkt_0RYBD5N2FRD34V2Z10PDD3V407 | 14690 | done | done -> re-verified present (re-filed, supersedes 14690) | filed:14690 |  |
| entry-cand-20261120-2 | fk-77ff6c03f960 | tkt_0RXZ3MZQQN82MT4EZV2YEPQK81 | 13521 | done | done (task 14690 decides the entry) | filed:14690 |  |
| entry-cand-20261120-2 | fk-77ff6c03f960 | tkt_0RYBD5RM8YWD929BSJNY11KFK7 | 14690 | done | done -> re-verified present (re-filed, supersedes 14690) | filed:14690 |  |
| entry-cand-20261110-4 | fk-0f5f8c88a148 | tkt_0RY57PQ2XZN32P49QA6RYDC3HQ | 14067 | done | done -> entry already fixed | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 |  |
| entry-cand-20261209-6 | fk-69c51ef1187a | tkt_0RXZ3N01T6F1V0NE1WV3WAKQFM | 13522 | done | done -> entry already fixed | fixed:14382f460bb00d9eb323bb9f5e746d101b2095bb |  |
| entry-cand-20261206-6 | fk-dae2a050b5d3 |  | 9721 | pending | live | filed:9721 |  |
| entry-cand-20261214-4 | fk-a1fdb3bf95d4 | tkt_0RY57PPRH39PH34CT7V0XP34R2 | 14066 | done | done -> entry already fixed | fixed:6de732bb2d3721fb7dc13c30a6cd074982dcf535 |  |
| entry-cand-20261217-3 | fk-12e74a11354f | tkt_0RYBD5H2VGV5J95NDSX2236PQK | 14689 | done | done -> re-verified gone (fixed at edb2ef89326a07864b30d7d443646a052b8788bc) | fixed:edb2ef89326a07864b30d7d443646a052b8788bc |  |

- entry-cand-20261217-3: open -> fixed, fixed at edb2ef89326a07864b30d7d443646a052b8788bc

## Cost

invoke calls: sonnet miner=40, sonnet verify=16, fable synthesis=1, haiku headroom-probe=3
