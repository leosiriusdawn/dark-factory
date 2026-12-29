# Tool-surface slimming: did it work?

Measured 2026-12-29, about 22:50Z, for task 14141 (the closing gate of `plans/tool-surface-slimming-prd.md`).

## Result

**Yes. The share of input tokens spent on tools a session never calls fell from 4.0% to 1.8%.** Part of that drop is a different mix of sessions. At the old mix it is 2.3%.

- The levers together saved 1.50G tokens of the 1.73G projected, counted at the volume of the 15-day study behind the PRD.
- The shorter tool descriptions saved another 0.55G of the 0.63G projected.
- No slimmed tool is over break-even on failed calls. Three have too few loads to judge, and `set_task_status` is the one to watch.
- No role reached for a hidden tool five times.
- One lever saved under half its projection with no ruling behind it: hiding `Glob` saved 17M of 96M. Task 15014 already covers it.
- **The three follow-up tasks are parked.** Each waits on task 11167, the holder for low-priority follow-ups, so none runs until someone promotes it.

| Unused share of input | Sessions | Input | Schemas only | All-in |
|---|---|---|---|---|
| Baseline, 12-08 to 12-16 | 11,073 | 38.9G | 3.02% | **4.01%** |
| Gate window, 12-23 to 12-29, every session | 6,589 | 23.2G | 1.73% | **2.18%** |
| Same window, only sessions started after the changes were live | 5,737 | 18.4G | 1.44% | **1.81%** |
| Post-deploy shares at the baseline's mix of session types | | | 1.83% | **2.33%** |

"All-in" adds the names of on-demand tools and the MCP server instructions to the schemas. The last row counts Workflow seats at their old share, because none ran in the window. Without them the like-for-like change is 3.82% to 2.09%.

## Filed tasks

What the gate's three filing rules produced:

- **Failed calls over break-even:** none, though three tools have too few loads to judge.
- **Lever under half its projection:** no new task. Lever 6 (`Glob`) is task 15014, open since 12-22. Levers 7 and 9 are PRD rulings: D5 kept ScheduleWakeup, and D7 chose not to build the operator-only server.
- **Hidden tool reached for five times by one role:** none.

| Task | What it fixes | Found by |
|---|---|---|
| 15014 | `Glob` is still offered to the implementer, debugger, steward, merge-fix, simple-task and integration reviewer. They called it once in about 3,500 sessions since 12-16, but their prompts still tell them to use it. Worth up to 51M more, which would take lever 6 to about 70% | Task 14137 |
| 15594 | `/review` does not name the seat definitions, so its Workflow seats keep the tools and listings lever 3 removes | This gate |
| 14145 | `tool_surface_report.py` misses the watcher's transcripts and prints two role prompts as "unknown" | This gate, merged into an open task |

Two other session types also missed on `Glob`, and 15014 leaves both alone. The planner (27M) keeps it because it calls it, in 21 of 1,856 sessions since 12-16. The watcher (1M) keeps it because its skill lists it, though it has not called it in 393 sessions.

## When each change went live

A merge does not change a running server or orchestrator, so these are start times (UTC), not merge times.

| Change | Live from |
|---|---|
| Artifact off and ReportFindings denied, in Leo's user settings | 12-15 21:05 |
| Seat definitions; playwright out of `.mcp.json` | 12-16 00:09 |
| Fused-memory descriptions and instructions | 12-16 17:50 |
| Escalation descriptions and instructions | 12-17 03:20 (dark-factory 04:51) |
| Recon stage denies | 12-22 18:28 |
| Built-in denies, per-role tool lists, tool-free adjudicator | 12-23 00:52 in dark-factory, 20:48 to 20:54 elsewhere |

Limits of the window:

- Sessions that started earlier on 12-23 still carried the old tools. So did long interactive sessions opened before 12-16. That is why the table above has two window rows.
- The workstation was suspended from 12-27 17:14Z to 12-29 13:40Z, so 12-28 has no sessions.
- Post-deploy work is 98% dark-factory and reify by input. The other projects barely ran.
- No Workflow seats ran in the window. The only ones since the change were 77 on 12-18.
- The baseline includes about 11 hours after the first two changes went live, so it slightly understates the old waste.

## Unused share by session type (all-in)

| Session type | Baseline | Window | Started after deploy | Most of what is left |
|---|---|---|---|---|
| Interactive | 6.0% | 4.4% | 3.7% | Tool names, Workflow, ScheduleWakeup |
| Implementer | 2.7% | 1.7% | 1.7% | Grep, tool names, Glob |
| Planner | 2.0% | 1.4% | 1.4% | Tool names, Grep, Glob |
| Reviewer (comprehensive) | 1.3% | 0.8% | 0.9% | Grep |
| `/team` seat | 10.3% | 1.6% | 1.6% | Tool names |
| Workflow seat | 10.2% | none ran | none ran | |
| Agent-tool subagent | 17.8% | 6.3% | 6.3% | Tool names, Agent |
| Escalation watcher | 17.9% | 9.8% | 8.7% | Grep, and granted tools it loads but does not call |
| Dry-run investigator | 45.0% | 11.6% | 3.7% | |
| Resettled adjudicator | 20.4% | 1.3% | 0.0% | |
| Steward | 7.4% | 5.5% | 5.4% | Grep, tool names, Read |
| Debugger | 6.3% | 4.3% | 4.3% | Grep, Read |
| Merge-fix | 5.5% | 3.2% | 3.0% | Grep, tool names |
| Simple-task | 7.7% | 5.1% | 5.1% | |
| Integration reviewer | 2.9% | 3.3% | 3.1% | Slimmed tools it loads but does not call |
| Recon consolidator | 10.7% | 7.1% | 7.4% | Tool names, delete_memory |
| Recon integrity check | 11.0% | 5.4% | 5.7% | Tool names, get_memory_by_id |
| Recon task-sync | 4.9% | 2.7% | 2.9% | Tool names, Glob |

"Tool names" includes the instructions of servers the session never used. The integration reviewer is the only type here that did not fall, on 8 sessions before and 13 after.

## Each lever against its projection

Savings are in tokens at the study's request volume, so they compare directly with the projections in the study report.

| Lever | Projected | Measured | | Note |
|---|---|---|---|---|
| 1. Artifact off in interactive sessions and seats | 716M | 719M | 100% | |
| 2. Uncalled built-ins off the investigator and watcher | 84M | 84M | 100% | |
| 3. Seats lose Agent, Skill, t3-code and others | 290–310M | 231M | 74–80% | 100M schemas and names, 130M skill and agent listings. All but 3M is in `/team` seats |
| 4. Fused-memory and escalation names hidden per role | 226M | 260M | 115% | |
| 5. Shorter server instructions | 164M | 131M | 80% | |
| 6. `Glob` hidden | 96M | 17M | **18%** | Only the reviewer lost it |
| 7. ReportFindings and ScheduleWakeup off in interactive sessions | 81M | 26M | 32% | PRD ruling D5 kept ScheduleWakeup. ReportFindings alone saved 26.3M of 26.3M |
| 8. Recon stages lose Read, Grep and Glob | 23M | 23M | 99% | Task-sync keeps Glob by design |
| 9. Operator-only server for never-called tools | 24M | not built | | PRD ruling D7 |
| 10. Escalation server dropped from two recon stages | 4M | 2.8M | 69% | Everything this method finds in the study's data |
| 11. Playwright out of `.mcp.json` | 4M | 3.8M | 96% | |
| 12. Resettled adjudicator without tools | 3M | 3.5M | 118% | |
| Shorter descriptions for the twelve heavy tools | 629M | 552M | 88% | |

**Lever 3 has not reached Workflow seats.** The 77 that ran came from `/review` and still carried Skill, ListAgents, t3-code and the full skill listing. Their 3M is ReportFindings leaving through the user setting, less a slightly longer listing.

## The twelve slimmed tools: failed calls

A "load" is a session that fetched the tool's definition. Break-even is the number of extra failed calls per load that would cost as much as the shorter text saves. The figure in brackets is a stricter version that ignores cache prices.

| Tool | Definition, chars | Baseline errors/loads | Window | Since slimming | Added per load | Break-even | Over? |
|---|---|---|---|---|---|---|---|
| get_statuses | 9,442 → 2,514 | 17/313 | 4/278 | 7/423 | −0.04 | 0.40 (0.25) | no |
| add_memory | 17,615 → 5,532 | 21/1,609 | 26/1,044 | 29/2,246 | 0.00 | 0.58 (0.27) | no |
| search | 8,292 → 3,567 | 2/1,406 | 0/1,165 | 6/2,180 | 0.00 | 0.27 (0.15) | no |
| submit_task | 10,472 → 4,711 | 47/761 | 23/484 | 57/1,008 | −0.01 | 0.34 (0.20) | no |
| update_task | 11,291 → 5,447 | 28/319 | 8/240 | 10/412 | −0.06 | 0.32 (0.19) | no |
| set_task_status | 10,623 → 5,940 | 6/49 | 6/19 | 8/34 | **+0.11** | 0.25 (0.16) | not over; too few loads to judge |
| commit_planning | 7,096 → 3,307 | 0/29 | 0/11 | 0/24 | 0.00 | 0.26 (0.23) | not over; too few loads to judge |
| resolve_issue | 18,144 → 6,483 | 3/472 | 5/374 | 1/727 | 0.00 | 0.44 (0.19) | no |
| merge_request | 13,667 → 3,666 | 0/38 | 0/15 | 0/31 | 0.00 | 0.65 (0.52) | not over; too few loads to judge |
| promote_to_l2 | 13,723 → 3,266 | 0/112 | 0/199 | 1/317 | 0.00 | 0.54 (0.17) | no |
| escalate_blocker | 7,735 → 4,557 | 0/253 | 0/180 | 0/306 | 0.00 | 0.24 (0.16) | no |
| escalate_info | 5,104 → 3,977 | 0/149 | 0/169 | 0/296 | 0.00 | 0.10 (0.07) | no |

- "Window" counts every session touched in the window, including ones that still held the old text. "Since slimming" counts only sessions that started with the new text, and "Added" uses it.
- **Too few loads to judge:** set_task_status (34), merge_request (31) and commit_planning (24).
- **set_task_status is the one to watch.** In the window alone it adds 0.19 per load, which is under break-even but over the stricter version.
  - Two of its eight failures are recon stages blocked by a live workflow, which no description can prevent.
  - The other six are refused cancellations in three interactive reify sessions, four of them in one session (`594c34b7-7ae8-4f25-922d-af8806c0d631`).
  - At most three of those six concern text that slimming cut: the names of some cancel reasons, and which ones take a target. The refusal itself lists the accepted reasons.
- Definitions have grown a little since they were slimmed, resolve_issue most (5.7k to 6.7k chars). The checked-in size table still limits each description.

## Hidden tools that roles reached for

The gate's limit is five times by one role. The highest is three. One lookup can name several tools.

| Role | Reached for | Lookups |
|---|---|---|
| Planner | `get_merge_queue` by exact name; "merge queue" and `set_task_status` by keyword | 3, in 3 sessions |
| Reviewer | fused-memory `get_task` with `get_ticket`, and `get_task` with `get_statuses`, by keyword | 2, in 2 sessions |
| Simple-task | `add_dependency`, `commit_planning` and `get_task`, in one keyword search | 1 |
| Recon integrity check | `Read` by exact name | 1 |

A few other calls failed because the name was garbled (`bash`, `pen_Write`, `count_memories_by_metadata` without its prefix). Those tools were not hidden. `/team` seats also tried `Grep` three times, but they did not have it before this work either.

## The PRD's own targets (§8)

| Target | Result |
|---|---|
| Investigator and watcher carry none of the six denied built-ins | Met, 39 and 187 sessions |
| Their median tool schemas are under 14k chars (they were about 50k) | Met, 12.4k and 12.6k |
| Adjudicator offers only StructuredOutput | Met, 123 sessions |
| Roles see only their listed fused-memory and escalation tools | **Met, with a gap after each new tool** (below) |
| `Glob` goes only to roles that keep it | Met as written, but eight of nine targeted roles keep it |
| No role calls a hidden tool | **Narrowly missed**, see the table above |
| Seats carry none of the denied tools | Met for 166 `/team` seats, **missed** for 77 `/review` Workflow seats |
| add_memory ≤ 6k, get_statuses ≤ 2.5k, resolve_issue ≤ 6k chars of description | Met: 4.7k, 1.6k and 5.1k |
| Fused-memory instructions ≤ 2.2k chars | Met, 2,193. Escalation's went from 915 to 415 |
| Recon stages offer no Read or Grep, and two of them no Glob or escalation server | Met |

**The gap:** a new tool is hidden by a list inside each running orchestrator, and fused-memory restarts far more often than the orchestrators do. Until the fleet restarts, dispatched roles see the new tool. `refile_task` and its preview were visible this way for about 21 hours (12-25 12:36Z to 12-26 09:22Z), and `apply_rider_verdicts` for about 5 hours of running time on 12-27. The cost was a few extra names per request.

## How it was measured

- **Headline:** `scripts/tool_surface_report.py --since 2026-12-23 --until 2026-12-29` over the nine project roots in `baseline.json`: 6,381 valid sessions.
- **Watcher added by hand:** the script finds no watcher sessions after 12-17, because their transcripts moved to `data/orchestrator/claude-config-escalation-watcher-auto/projects` in each project. The 208 in the window were read with the script's own functions and are in every figure above.
- **Lever saving:** for each session type, the study's requests × (tokens per request in the study − tokens per request after the lever was live), then summed. The "before" side is the study's per-session extract, `~/.cache/df-mcp-tool-waste-2026-12-15/sessions_typed.jsonl`. Tokens are chars ÷ 2.5 for schemas, ÷ 3 for tool names and ÷ 4 for prose, as in the baseline.
- **What each lever counts:** the table below. A session type with no session after the start time counts as no saving.
- **"Started after the changes were live"** (second window row and column): sessions in the window that started after 12-23 00:52 in dark-factory, or 20:54 in any other project, recon included. Interactive sessions count from 12-23 00:00, because all of their changes were live by 12-17.
- **Description saving:** the tool's footprint in the study × (1 − new size ÷ the study's average size), over every session type. The new size is the average per request in sessions started since 12-23.
- **Break-even:** D × (1.25 + 0.1 × (R − 1)) ÷ (0.1 × C). D is the tokens saved per load, R the requests the definition stays loaded for, and C the input per request of sessions that loaded it. One failed call is priced as one extra request read from cache. The stricter version is D × R ÷ C.
- **Not measured:** money. These are token counts, and most dispatched input is read from cache at a tenth of the price. Also not measured: whether hiding a tool changed how well a role did its work.
- The script's own count of hidden-tool misses covers only exact `select:` lookups. The keyword searches above came from a separate pass over the dispatched, recon and seat sessions that started after their lever was live.
  - It counts each search once, by its tool-call id, because transcripts repeat some calls.
  - A search that names a hidden tool counts as a miss even when ToolSearch answered with other tools.

### What each lever counts

"The six built-ins" are Agent, Skill, Workflow, ListAgents, ReportFindings and ScheduleWakeup. "Names" are the names of on-demand tools. "Fleet start" is 12-23 00:52 in dark-factory and 20:54 in every other project. The "after" side uses only sessions that started after the time shown (UTC).

| Lever | Tools | What is counted | Session types | After |
|---|---|---|---|---|
| 1 | Artifact, ArtifactComments, ArtifactData | Schemas, names | Interactive and all its subagents, seats included | 12-15 21:06 |
| 2 | The six built-ins | Schemas | Investigator, watcher | Fleet start |
| 3 | The six built-ins, t3-code, playwright | Schemas; names of the two servers' tools; skill and agent listings | `/team` and Workflow seats of interactive sessions | 12-16 00:10 |
| 4 | All fused-memory and escalation tools | Names only, not the schemas a role loads | Implementer, planner, reviewer, steward, debugger, merge-fix, simple-task, integration reviewer, investigator, watcher, adjudicator | Fleet start |
| 5 | Fused-memory and escalation servers | Instructions | All | 12-17 04:52 |
| 6 | Glob | Schemas | As lever 4, without the investigator | Fleet start |
| 7 | ReportFindings, ScheduleWakeup | Schemas | Interactive | 12-15 21:06 |
| 8 | Read, Grep, Glob | Schemas | The three recon stages | 12-22 18:29 |
| 10 | Escalation server | Names, instructions | Recon consolidator, recon integrity check | 12-22 18:29 |
| 11 | Playwright | Schemas, names | Interactive, Agent-tool subagents | 12-16 00:10 |
| 12 | Everything but StructuredOutput | Schemas, names, fused-memory and escalation instructions | Adjudicator | Fleet start |

Levers 10 and 12 overlap levers 4 and 5 by about 1.6M tokens, which the 1.50G total counts twice.
