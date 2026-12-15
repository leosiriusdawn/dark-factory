# Tool-surface slimming: deny unused tools per role, slim the heavy MCP descriptions

**Status:** active. Authored 2026-12-15 from the tool-surface waste study, with Leo's rulings that day.
**Type:** extension of shipped work (task 10451's `UNCALLED_BUILTIN_TOOLS`, `strict_mcp_config` of 12-06).
**Evidence:** the study report `~/.cache/df-mcp-tool-waste-2026-12-15/report.md` (per-session extract, classifier and aggregates in the same folder, not tracked), and the per-role observed-call table committed beside this PRD at `plans/tool-surface-slimming-2026-12-15/role-observed-tool-calls.md`.

## 1. Goal

Every Claude session the factory or Leo starts carries only the tools its role calls. Tool definitions that are never called today cost about 4.1% of all input tokens since 12-07 (5.7% over 12-01..12-15). The heavy MCP tools that are called carry 80–93% maintainer prose in their descriptions.

When this lands, the operator sees:

- `scripts/tool_surface_report.py` prints, per session type and project, the tools offered, the tools called and the unused share of input. Run over the week after landing, it shows each targeted cell at or near zero. The full table is in §8.
- The dry-run investigator and the auto watcher no longer carry Workflow's 23k-char inflated description, Agent or the other uncalled built-ins. The watcher has no Agent tool.
- Interactive sessions, their Agent-tool subagents and every `/team` and Workflow seat carry no Artifact tool. Seats also carry no Agent, Skill, Workflow, ListAgents, ReportFindings, ScheduleWakeup, t3-code or playwright tools, and no skill catalogue.
- Each dispatched role sees only the fused-memory and escalation tools on its own list. Adding a tool to either server fails a test until someone decides which roles see it.
- The twelve heavy MCP tools ship short agent-facing descriptions, under a size ratchet. A dated gate compares failed-call rates against a baseline taken before slimming.

Expected saving: about 1.7G tokens per 15-day window from cutting unused tools, plus about 0.63G from slimming the used ones. That is about 3.6% of input tokens, or roughly 330M in-eq at measured cache-hit rates.

## 2. Leo's rulings (2026-12-15)

1. **Artifact off everywhere**: interactive sessions, their subagents and all seats.
2. **Seat denies for all `/team` and Workflow seats.**
3. **The auto watcher loses the Agent tool.** It was called once in 295 rotations.
4. **Lever 4 uses per-role tool lists**, not one shared list, because per-role lists are tighter.
5. **"All your recs"**: every other lever the report recommends, with the author's recommendation where the report left a choice open. Those choices are §6 D5–D9.

## 3. Background: mechanisms found by the study

- **Two spawn paths miss the built-in deny.** `orchestrator/src/orchestrator/agents/roles.py::UNCALLED_BUILTIN_TOOLS` is appended only by `AgentRole.__post_init__`. The dry-run investigator (`orchestrator/src/orchestrator/dry_run_unblock.py::_DISALLOWED_TOOLS`) and the watcher (`orchestrator/src/orchestrator/harness.py::_WATCHER_DISALLOWED_TOOLS`) call `invoke_agent` with their own lists, so they carry the full built-in set.
- **Denying `Skill` alone inflates `Workflow`.** The watcher denies `Skill` alone. With Skill denied on its own, the CLI inlines a reference of about 17,400 chars into Workflow's description. `orchestrator/tests/_dispatch_argv.py::assert_uncalled_builtins_denied` guards this pairing for roles only.
- **Denying Skill and Agent also removes their catalogues** (the skill listing and the agent listing). That is why task 10451 saved more than its schema figures showed, and why the seat deny is worth about twice its schema size.
- **MCP tools are visible through ToolSearch's deferred name list.** A role that never calls a tool still pays for its name in every request. If it loads the tool, it pays for the full schema in every later request.
- **MCP descriptions are the Python docstring, shipped verbatim.** One text serves two readers, the maintainer and the calling agent. That breaks *well-defined purpose for each entity* (`docs/code-quality.md`). The texts are also growing: resolve_issue is 22.2k chars live against an 18.0k window mean.
- **Interactive sessions and seats almost never read the tool prefix from cache on their first request** (0–13%), against 72–100% for dispatched work. A tool removed there saves more than 1× its tokens on the first request, against about 0.1× in dispatched work.

## 4. Approach

### 4.1 One choke point for built-ins never called

`invoke_agent` (`orchestrator/src/orchestrator/agents/invoke.py::invoke_agent`) appends `UNCALLED_BUILTIN_TOOLS` to every Claude spawn's `disallowed_tools`. `AgentRole.__post_init__` no longer does it, so no orchestrator spawn path can miss it. The constant moves to `shared/src/shared/uncalled_builtins.py` (new), the one home both packages can import. The recon stages' `cli_stage_runner.py::DISALLOW_BUILTIN` is then composed from it plus the stage-only extras (Bash, Edit, Write, the cron and worktree tools), instead of repeating the six names.

### 4.2 One per-role declaration for the rest of the surface

`AgentRole` gains a declared **tool surface**: the situational built-ins it keeps, and the fused-memory and escalation tools it may see. Construction derives the role's deny list from it:

- `deny = (MCP catalogue − visible MCP tools) ∪ (situational built-ins − kept built-ins)`
- The **situational built-ins** are the built-ins some roles call and others never do. Today that is `Glob`.
- The **MCP catalogue** is one checked-in, sorted list of every tool the fused-memory and escalation servers register (`shared/src/shared/mcp_tool_catalogue.py`, new).
- A **completeness test** builds both servers in-process and compares their registered tool names with the catalogue in both directions. A new server tool fails the test until it is added to the catalogue.
- A second test requires every catalogue entry to be visible to at least one role or listed in the catalogue's `OPERATOR_ONLY` mapping. That forces a decision about who sees each new tool. Each `OPERATOR_ONLY` entry maps the tool to a one-line reason, so the exception carries its own rationale (INV-12 `exceptions-owned-or-ratified`).
- The watcher and the investigator are not `AgentRole`s. They use the same derivation, with their existing `allowed_tools` lists as their visible set.

**List policy (D2).** A role's visible set is the union of:
- the tools its `allowed_tools` grants;
- the tools its system prompt names;
- the tools called by at least 5 of its sessions in the evidence window (the table beside this PRD).

Everything else is hidden.

Per-role lists save 226M per window, against 173M for one shared list.

### 4.3 Recon stages

These changes cover what the classifier calls the consolidator, integrity and task-sync stages, which are code Stages 1, 3 and 2:
- `fused-memory/src/fused_memory/reconciliation/cli_stage_runner.py` denies `Read` and `Grep` in all three stages.
- It also denies `Glob` in Stages 1 and 3. Task-sync called Glob in 5 of 916 sessions, so it keeps it.
- `stages/base.py` stops adding the `escalation` server for code Stages 1 and 3. Every escalation tool is already denied there, and 0 of 3,538 sessions used it.

### 4.4 Seats

The five seat definitions (`skills/team/agents/team-*.md`) gain a deny list in frontmatter:
- the built-ins Agent, ListAgents, Skill, Workflow, ReportFindings and ScheduleWakeup (Skill and Workflow always together);
- the `t3-code` and `playwright` servers.

Every skill that spawns Workflow seats (`team`, `hotspot-survey`, `review-all`, plus any other the leaf finds by grep) spawns them as `agentType: 'team-<effort>'`, so the definition is the one home of the list. `exa` stays, because research seats use it.

The playwright entry leaves dark-factory's `.mcp.json`. Anyone who wants it interactively adds it at user scope.

### 4.5 Heavy MCP descriptions

Each heavy tool gets an agent-facing `description=` on its `@mcp.tool(...)` decorator, and the docstring stays for maintainers. The agent text carries:
- the call contract: required fields;
- refusals named with their override;
- which reply keys to read;
- the client-side rules that no server reply can teach.

Rules that a refusal can teach move to the refusal's `error_type` remedy text, which is error-time teaching. Plan-tools' `report_missing_plan_file` (814 chars) is the model.

A size ratchet stops regrowth: a checked-in per-tool budget table, enforced by a test that builds each server and measures each registered description. The table covers every tool on both servers, not only the twelve, at its size when the ratchet lands. Raising an entry is a reviewed diff in that table.

### 4.6 Server instructions

The fused-memory instructions (4,086 of the 4,096-char cap) and the escalation instructions keep only cross-tool conventions that no single tool reply can teach. §6 D6 gives each bullet's disposition.

### 4.7 Host settings (hand step, not a task)

`~/.claude/settings.json` gets `"enableArtifact": false` and a `permissions.deny` entry for `ReportFindings`. User settings reach interactive sessions, their Agent-tool subagents and seats.

This is untracked per-host configuration, so it is done by hand on each host: the workstation now, and leo-laptop when Leo next works there. Tracked files never carry it (Leo 11-25).

## 5. Contract (the seam between servers, catalogue and roles)

1. **Catalogue equality.**
   - The catalogue's fused-memory names equal the names that `fused_memory.server.tools`'s server factory registers.
   - Its escalation names equal those of `escalation.server.create_server`.
   - Neither list has extras.
   - The comparison is by bare tool name; the `mcp__<server>__` prefix is applied in one helper.
2. **Every tool has a home.** Each catalogue entry is visible to at least one `AgentRole`, the watcher or the investigator, or is in `OPERATOR_ONLY`.
3. **Grants imply visibility.**
   - Every MCP tool in a role's `allowed_tools` is in its visible set.
   - Every `mcp__fused-memory__*` or `mcp__escalation__*` name in its system prompt is in its visible set.
   - This extends the W9-η assertion ("a role is never told to call a tool its session does not have") from families to tools.
4. **Deny derivation is total and deterministic.** For every Claude spawn through `invoke_agent`, the argv's deny set is a superset of `UNCALLED_BUILTIN_TOOLS` ∪ the role's derived deny. Building it twice gives the same list (idempotent under `dataclasses.replace`, as today).
5. **Skill and Workflow are never split.** No deny list anywhere — role, watcher, investigator, recon stage or seat definition — contains exactly one of them.
6. **Codex backend unchanged in meaning.**
   - MCP names that codex cannot express keep being dropped with the existing warning (`orchestrator/src/orchestrator/agents/invoke.py::_codex_inexpressible_tool_specs`).
   - The larger deny list must not turn a codex spawn's sandbox decision (`_codex_sandbox_mode`) from what it is today.

### Boundary tests (both sides)

| Scenario | Precondition | Asserts |
|---|---|---|
| A tool added to fused-memory | A test-local server with one extra registered tool | Catalogue equality fails, naming the tool |
| A tool removed from escalation | Catalogue lists a name the server no longer registers | Catalogue equality fails, naming it |
| A new catalogue tool nobody sees | Entry in catalogue, in no visible set or `OPERATOR_ONLY` | "Every tool has a home" fails |
| A role's prompt names a hidden tool | Role prompt mentions `mcp__fused-memory__get_task` that its list omits | Role construction raises, as W9-η does today |
| Watcher spawn | `_WATCHER_ALLOWED_TOOLS` without `Task`/`Agent` | Built argv denies Agent, Skill and Workflow together, and every escalation and fused-memory tool outside its allow list |
| Investigator spawn | Current `_ALLOWED_TOOLS` | Built argv denies the full uncalled set; Glob not denied (83 of 305 sessions use it) |
| Implementer spawn | Implementer's list | Argv hides e.g. `delete_memory` and `consolidate_memories`; keeps `add_memory`, `search`, `submit_task` and `escalate_blocker` |
| Planner keeps Glob | Planner's kept built-ins include Glob | Glob absent from the planner deny, present in the reviewer deny |
| Codex spawn of a role | Role routed to codex | Same sandbox mode as before the change; dropped MCP specs logged |
| Recon Stage 1 config | Stage 1 MCP config built with an escalation URL configured | No `escalation` server entry; Stage 2's config still has it |

## 6. Resolved design decisions

- **D1. Choke point, not a role-only list (lever 2).**
  - Putting the built-in deny in `invoke_agent` covers the two non-role spawns today and any future one.
  - Rejected: patching the two lists by hand, which repeats the miss that caused them.
- **D2. Per-role list policy** (§4.2):
  - Inclusion: grant, or prompt mention, or ≥5 sessions in the window.
  - Five sessions excludes one-off calls such as an implementer's single `delete_memory`, while keeping anything a role uses occasionally on purpose.
  - The window table is evidence, not a runtime input: lists are checked-in data that the leaf derives once.
  - A hidden tool gives the agent no explanation if it reaches for it. The ≥5 floor and the prompt-mention rule are the mitigation, and the per-role "loaded but not available" rate in `tool_surface_report.py` is the detector.
- **D3. New server tools are hidden by default.** A new tool reaches no dispatched role until it is placed. The "every tool has a home" test makes placing it part of adding it.
- **D4. Watcher without Agent.**
  - `Task` leaves `_WATCHER_ALLOWED_TOOLS`.
  - The "Delegating deep RCA to an opus subagent" section of `skills/escalation-watcher-auto/SKILL.md` is replaced: a rotation that needs a deep dive promotes to L2 with what it has, which is what the rule-of-thumb already prefers.
  - The `Skill`-only entry in `_WATCHER_DISALLOWED_TOOLS` goes; the choke point covers it.
- **D5. Lever 7, interactive built-ins.**
  - Deny `ReportFindings`: 0 calls fleet-wide. The built-in `/code-review` would lose its findings tool; Leo uses `/review`.
  - **Keep `ScheduleWakeup`**: `/loop` and long `/team` leads use it (3 of 210 sessions, including this study's own lead). The saving is small against a real workflow.
- **D6. Server-instruction bullets (lever 5).** Fused-memory:

  | Bullet | Disposition |
  |---|---|
  | `project_id`, `agent_id` | keep |
  | `add_memory` vs `add_episode` cost | keep, one sentence |
  | search before `procedural_knowledge` | keep, one sentence |
  | topic and peer stamping | move into `add_memory`'s agent description |
  | markup rejection | cut; the `mcp_markup_detected` refusal already carries `repaired_call` and teaches it |
  | `delete_memory` citation refusal | cut; error-time |
  | memory_hints | cut; reconciliation-internal |
  | timeout and retry rules, "Unable to connect" | keep; no reply can teach a client timeout |
  | category list | keep |

  Target about 2k chars. Escalation: keep the per-server naming line and the "no `get_task` here" pointer. Drop the list of reads, which the tool names already say. Target about 60% of today.

  Each kept rule has one home. Where a rule moves into a tool description, the instructions drop it (report §4 overlap note).
- **D7. Lever 9, an operator-only server surface: not built.**
  - The remaining 24M sits in interactive sessions, where the operator is the user of those tools.
  - The `OPERATOR_ONLY` set from D3 records which tools no dispatched role sees. That is the cheap half of the idea.
- **D8. Lever 12, adjudicator to the no-tool judge shape.**
  - `RESETTLED_ADJUDICATOR` moves to the `'*'` deny with output schema. `invoke_agent` turns that into `--tools ''`, as the curator and recon judges do.
  - Its prompt already carries its inputs.
  - Bash was called in 7 of 352 sessions. The leaf reads those 7 calls first: if any was load-bearing, it moves that input into the prompt rather than keep Bash.
- **D9. Lever 11.** Playwright leaves `.mcp.json`. 26 interactive sessions were offered it, and 0.2% of offered sessions used it.
- **D10. Slimming order and gate (Part 4).**
  1. Baseline first.
  2. Then fused-memory: get_statuses, add_memory, search, submit_task, update_task, set_task_status, commit_planning.
  3. Then escalation: resolve_issue, merge_request, promote_to_l2, escalate_blocker, escalate_info.

  Break-even per tool is the description tokens saved per load divided by the tokens of one failed call and its retry. For add_memory that is about one failed call per load. The gate compares against break-even, not against zero.
- **D11. Artifact via the `enableArtifact` setting**, not a deny rule. It is the documented switch, and it also disconnects the MCP server that connects to Artifacts. If T3 Code's current build does not honour user settings, the fallback is a `permissions.deny` entry on `Artifact`. The hand step verifies before falling back.

## 7. Pre-conditions

- **G3, substrate checked 2026-12-15 on CLI 2.1.347:**
  - `--disallowed-tools` is how every spawn path passes denies (`invoke.py`, `cli_stage_runner.py`).
  - Workflow `agent()` accepts `agentType` and `disallowedTools`, and the CLI merges "the agent definition's denies" into a spawn. Both strings are in the binary.
  - `enableArtifact` and `CLAUDE_CODE_DISABLE_ARTIFACT` exist.
  - The `'*'` → `--tools ''` judge shape exists in `invoke_agent`.
  - Both MCP servers use FastMCP `@mcp.tool()`, which accepts `description=`.
- **Verified at decompose, 2026-12-15, CLI 2.1.347:**
  - An agent definition with `disallowedTools: Agent, ListAgents, Skill, Workflow, ReportFindings, ScheduleWakeup, ...` in frontmatter, run with `--agent`, offered only Bash, Edit, Read, ToolSearch and Write eagerly. There was no Workflow inflation and no skill listing.
  - Adding the server-wide rule `mcp__exa` to that frontmatter removed all three exa tools from the deferred list, so `mcp__t3-code` and `mcp__playwright` work the same way.
  - `enableArtifact: false` in `~/.claude/settings.json` removed Artifact from a headless CLI session.
- **Unverified:** whether T3 Code's current build reads `~/.claude/settings.json`. This is checked by the hand step, not a leaf.
- **Out-of-batch dependencies:** none. Task 10451 has landed.

## 8. Decomposition plan

Labels are Greek letters; task ids are assigned at decompose. Sizes follow the overlay bands.

**α. Tool-surface report and failed-call baseline** — `scripts/tool_surface_report.py` plus tests, read-only. About 800 LOC.
- Port the study's extractor into the repo as one script. It covers:
  - the eager schemas from `api-request-shape`, deferred names and server instructions;
  - tool calls, and error results per tool;
  - session-type classification from transcript markers. It reads both transcript roots (`shared/src/shared/transcript_archive.py::durable_archive_path` and `~/.claude/projects`).
- Output is structured JSON plus a markdown table. It reports per session type × project:
  - offered tools, called tools, unused share of input;
  - per tool: loads, calls and error-result calls.
- Commit the baseline run as `plans/tool-surface-slimming-2026-12-15/baseline.json`.
- **Signal:** running the script over the last 7 days prints the per-type table. The committed baseline has a non-zero error-result count for add_memory and resolve_issue.
- Unlocks ε, ζ and θ.

**β. Built-in choke point, watcher and investigator surface, adjudicator judge shape** (levers 2, 12, watcher Agent).
- Files: `invoke.py`, `roles.py`, new `shared/src/shared/uncalled_builtins.py`, `harness.py`, `dry_run_unblock.py`, `resettled_adjudicator.py`, `skills/escalation-watcher-auto/SKILL.md` and tests (`_dispatch_argv.py` helpers move to assert at the `invoke_agent` level). About 500 LOC.
- **Signal:** the argv tests in §5 rows "Watcher spawn" and "Investigator spawn" pass. After landing, `tool_surface_report.py` over 3 days shows:
  - unblock-auto and escalation-watcher-auto sessions with no Workflow, Agent, ListAgents, ReportFindings, ScheduleWakeup or Skill offered;
  - median eager tool-schema chars per session under 14k, down from 50.0k (investigator) and 49.3k (watcher). Basis: those types' 12-07..12-15 sessions minus the six denied tools give medians of 12.2k and 11.5k;
  - resettled-adjudicator sessions with no tools besides StructuredOutput.
- G7: one choke point removes duplicated deny logic (`no-lockstep-duplication`).

**γ. Per-role MCP and situational built-in lists** (levers 4 and 6). Depends on β (same files: `roles.py`, `invoke.py`).
- New `shared/src/shared/mcp_tool_catalogue.py` holding the catalogue and `OPERATOR_ONLY`.
- `AgentRole` tool-surface fields and the deny derivation.
- Every role's list, derived from the evidence table under D2.
- The watcher and investigator through the same derivation.
- Catalogue completeness and the "every tool has a home" tests (§5 rows 1–4, 7–9).
- About 1,500 LOC: data lists plus tests.
- **Signal:** after landing, `tool_surface_report.py` over 3 days shows:
  - implementer, planner, reviewer and steward sessions offering only their listed fused-memory and escalation tools (deferred names included);
  - Glob offered only to roles that keep it;
  - a per-role "called a hidden tool" count of 0, read from ToolSearch misses.
- G7: `contracts-machine-checked` (the catalogue equality replaces a prose promise) and `one-fact-one-home` (the catalogue is the single list of server tools on the orchestrator side).

**δ. Seat and interactive surface** (lever 3 + Artifact for seats + lever 11).
- Files: `skills/team/agents/team-*.md`, the Workflow-spawning skills' scripts (`team`, `hotspot-survey`, `review-all`, plus any other found by `git grep -l "agent(" -- skills`), and `.mcp.json`. About 150 LOC.
- The frontmatter key and server-wide rules were verified at decompose (§7). Today `skills/team/SKILL.md` has Workflow seats set `{model, effort}` on each `agent()` call with no `agentType`, so those seats get no definition at all. δ makes each Workflow script name `agentType: 'team-<effort>'`, which carries the effort and the denies.
- **Signal:** a `/team` probe seat and a Workflow probe seat, run after landing, show in their transcripts:
  - none of the denied tools in `api-request-shape`;
  - no `skill_listing` or agent-listing attachment;
  - Workflow's description not inflated (≤6k chars), or Workflow absent.
- `tool_surface_report.py` over the next week shows team-seat and workflow-seat unused share below the α baseline for those types, with none of the denied tools offered.

**ε. Fused-memory: agent descriptions, instruction trim, error-time teaching, size ratchet** (Part 4 fused-memory half + lever 5 fused-memory). Depends on α.
- Files: `fused-memory/src/fused_memory/server/tools.py`, plus the ratchet helper (`shared/src/shared/tool_description_budget.py`) and its budget table, and tests. About 1,500 LOC, mostly prose moved or cut.
- The seven tools of D10 get `description=`. Instructions are trimmed per D6. Any rule cut from both texts is checked to have an error-time home, or is kept.
- **Signal:**
  - The ratchet test passes with the new budgets.
  - A live `tools/list` from the running server (after the fused-memory restart this needs) shows add_memory ≤6k chars, get_statuses ≤2.5k and instructions ≤2.2k.
  - The next interactive session's transcript shows the slimmed sizes in its `api-request-shape`.

**ζ. Escalation: agent descriptions, instruction trim, error-time teaching** (Part 4 escalation half + lever 5 escalation). Depends on ε, which owns the shared ratchet helper.
- Files: `escalation/src/escalation/server.py`, its budget table, and tests. About 1,000 LOC.
- **Signal:** the ratchet test passes. A live `tools/list` from a project escalation server shows resolve_issue ≤6k chars.

**η. Recon stage denies and escalation server drop** (levers 8, 10). Depends on β, which creates the shared built-in constant that `DISALLOW_BUILTIN` composes from.
- Files: `cli_stage_runner.py`, `stages/base.py`, and `test_stages.py` (the escalation classification test learns that Stages 1 and 3 have no server). About 200 LOC.
- Below the band, but a separate package with no sibling leaf to join.
- **Signal:** after a fused-memory restart, `tool_surface_report.py` over 3 days shows the three recon stage types:
  - offering no Read or Grep;
  - consolidator and integrity sessions offering no Glob and no escalation server;
  - each stage type's unused share below its α baseline.

**θ. Gate: dated before/after comparison.** A normal-kind agent task; no human. Depends on β, γ, δ, ε, ζ and η. `metadata.milestone`: 7 days after the last of them lands.
- Run `tool_surface_report.py` over the 7 days after the last landing. Compare with the α baseline and with the per-leaf targets.
- For any slimmed tool whose added failed calls per load exceed its D10 break-even, file a fix task restoring the guidance that was lost, citing the failing calls.
- Write the result to `plans/tool-surface-slimming-2026-12-15/gate-result.md`.
- For any lever whose measured saving is under half its projection in the report's §3 table, file an investigation task naming the lever and the session types that missed.
- **Signal:** the gate-result file states the measured unused share of input against the α baseline, each lever's measured saving against its projection, and the per-tool failed-call deltas against break-even. It lists filed tasks or "none".

**Hand step (done in the authoring session, §4.7):** Artifact off and ReportFindings denied in user settings. Verified when the next new interactive session's transcript has no Artifact tool.

**DAG:** α → {ε → ζ}; β → {γ, η}; δ independent; all → θ. File locks: β and γ share `roles.py` and `invoke.py`, so they are serialized. ε and ζ share the ratchet helper, so they are serialized. No other shared files.

**G7 walk (decompose, 2026-12-15).**
- INV-1 `contracts-machine-checked`: γ's catalogue equality and ε's ratchet both build the live servers.
- INV-5 `no-lockstep-duplication`: β's choke point and the shared built-in constant; δ's one home in seat definitions.
- INV-9 `one-fact-one-home`: the catalogue; D6's single home per rule.
- INV-10 `guards-exercise-behaviour`: the ratchet measures registered descriptions, not source text.
- INV-11 `no-silent-fail-soft`: a hidden tool fails silently for the agent. α's report counts ToolSearch misses per role, and θ reads them.
- INV-12 `exceptions-owned-or-ratified`: `OPERATOR_ONLY` entries carry reasons.
- INV-13 `readers-prove-their-producer`: α reads live transcripts.
- No hits and no waivers.

## 9. Cross-PRD relationship

| Other PRD / work | Direction | Seam | Owner | Status |
|---|---|---|---|---|
| Task 10451 (`UNCALLED_BUILTIN_TOOLS`) | extends | the constant and `_dispatch_argv.py` | this PRD (β moves its consumer) | landed |
| `plans/escalation-store-ambiguity-prd.md` (recon escalation classification) | touches | `test_every_escalation_server_tool_is_classified` | this PRD (η) | queued here |
| `plans/escalation-connection-capability-guard-prd.md` | none changed | watcher headers stay | — | — |

## 10. Out of scope

- Grep for implementers and reviewers (about 216M). Roles use it in 23–52% of sessions.
- Built-in descriptions. They are owned by the CLI and cannot be slimmed, only denied.
- The deferred-name discovery cost for the tools a role keeps. That cost is the on-demand design.
- An operator-only MCP server surface (D7).
- Other projects' own MCP servers. The catalogue covers fused-memory and escalation only; plan-tools, verdict-tools and recon-report are already per-role by construction.
- The host settings on hosts other than the workstation and leo-laptop.

## 11. Open questions (tactical)

1. **Whether the catalogue completeness test can import both servers in the orchestrator test environment**, or needs to live in a root-level test. Decide in γ. Suggested: the test lives with `shared` and imports both packages, as the workspace already installs all members.
2. **Per-tool budget headroom in the ratchet.** Suggested: the measured size rounded up to the next 250 chars. Decide in ε.
