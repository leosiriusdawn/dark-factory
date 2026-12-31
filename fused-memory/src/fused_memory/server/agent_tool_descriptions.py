"""Agent-facing call-contract text: each heavy fused-memory tool's description, and shared parameter descriptions.

A tool registered with ``@mcp.tool(description=...)`` serves this text instead
of its docstring. The docstring stays the maintainer's account (rationale,
history, consumers); the text here is the call contract only: when to use the
tool, its arguments, its refusals and their fix, and what to do next. Tool
descriptions' served size is held by
``fused-memory/tests/test_fused_memory_tool_description_budget.py::FUSED_MEMORY_BUDGET``.
Parameter descriptions (``PROJECT_ROOT_PARAM_DESCRIPTION``) are published in
each tool's inputSchema and are not budgeted.

Each constant is written at column 0, so its served size does not depend on
docstring dedenting. A figure the text cites (a cap, a bound, a safe page
size) is interpolated from the module that enforces it, never typed as a
literal, so the contract cannot drift from the check. Nothing here imports
``fused_memory.server.tools``.
"""

from __future__ import annotations

from shared.mcp_unknown_arguments import UNKNOWN_ARGUMENT_CODE
from shared.status_paging import STATUSES_SAFE_PAGE_SIZE
from shared.task_deferral import GRACE_BOUNDS

from fused_memory.topic_slug import TOPIC_SLUG_MAX_LEN

PROJECT_ROOT_PARAM_DESCRIPTION = (
    'Absolute path of the project root. It alone identifies the project: this tool declares '
    'no project_id (memory tools such as add_memory take that) and refuses one with code '
    f'{UNKNOWN_ARGUMENT_CODE}.'
)
"""The ``project_root`` parameter description every task tool publishes in its inputSchema,
through ``fused_memory.server.tools::ProjectRoot``."""

GET_STATUSES_DESCRIPTION = f"""\
Return a compact status map of a project's tasks, wrapped as {{'statuses': {{id: status}}}}. Use it instead of get_tasks when you only need statuses; get_task or get_tasks give full task data. For per-status counts (a census) call get_status_counts instead: one call, no paging.

Args:
- project_root: absolute path of the project root.
- ids: task ids to filter to; unknown ids are silently omitted. Omit for every task.
- tag: tag context (optional).
- page_size: return at most this many statuses (a positive int). Omitted means the whole map, with no pagination key.
- offset: zero-based index of the first status to return (default 0).
- auto_paginate: opt in to a one-page answer when the whole map is too large (default False).

Paging. A paged reply carries a pagination dict (total, offset, page_size, returned, has_more). Merge pages until pagination['has_more'] is False, advancing offset by the SERVED pagination['page_size'], not by the value you asked for. A reply with no pagination key is the complete map. Pages tile the population with no gaps and no duplicates.

Keep page_size at or under {STATUSES_SAFE_PAGE_SIZE}. A larger page can exceed the MCP response limit and fail at the transport with no reply from the server, which does not clamp it.

auto_paginate=True, with ids and page_size omitted, answers a population too large for one safe page with ONE page whose pagination carries auto_paginated: True. Keep paging until has_more is False: that first page is not the whole map. Without auto_paginate the complete map is returned.

get_external_statuses returns a FLAT {{dep: status}} dict, not this wrapped shape.
"""

ADD_MEMORY_DESCRIPTION = f"""\
Write one discrete, already-distilled memory. Prefer it over add_episode. Only a Mem0-primary category (preferences_and_norms, procedural_knowledge, observations_and_summaries) is cheap: a Graphiti-primary category, or dual_write=True, runs full graph extraction on the content.

Args:
- content: the memory itself.
- project_id: project scope (required).
- category: one of the categories the server instructions list. Omit it and the server classifies the write.
- agent_id, session_id: attribution (optional; derived from the MCP context when omitted).
- metadata: key-value pairs (optional); the keys below are the ones this tool reads.
- dual_write: write to both stores (default False).
- entities: what the memory is ABOUT (see Entities).

Search first. Before writing procedural_knowledge or preferences_and_norms, search for an existing entry and update or skip it rather than restate it. What a duplicate meets depends on write triage, which the server can switch at runtime:
- Triage on: an explicit Mem0-primary write is redirected, never rejected. The ack's routed is stored (a new memory), restated (repeats one near-verbatim; counted as its sighting), amended (adds to one) or contested (says one is wrong, outdated or different); canonical_id names the memory it attached to, absent for stored. contested is not a rejection and needs no action: the memory you dispute is left untouched. A stored ack's dispute names a record your write disputes.
- Triage off: two guards soft-block the write. ProceduralKnowledgeKnownTopicClusterWriteRejected (explicit category procedural_knowledge or preferences_and_norms) when the content matches a known-contradictory topic cluster; ProceduralKnowledgeNearDuplicateWriteRejected (explicit procedural_knowledge only) when it nearly duplicates an entry. Follow the block's hint. A write with category omitted meets neither guard.
metadata={{'allow_near_duplicate': True}} is only for genuinely distinct content: it lifts both guards, and with triage on it forces a standalone store. A write that sets its own parent_id or kind is stored as written too.

Corrections. Write the correction as a new memory with metadata={{'supersedes': [<id>]}}. It passes both guards, is stored standalone, marks each superseded record, and the ack reports supersession.

Linking to a parent. metadata parent_id links the write under an existing memory only with a child kind: {{'parent_id': <id>, 'kind': 'amendment'}} when it adds to the parent (also set x_contested: true when it says the parent is wrong), or {{'parent_id': <id>, 'kind': 'sighting'}} for a pure restatement. Any other kind leaves the link inert. The ack's link is {{'status': 'child' | 'inert', 'reason': <why>}}.

Topics. metadata.topic must be a slug: lowercase letters and digits in hyphen-joined runs, at most {TOPIC_SLUG_MAX_LEN} chars. When a search hit carries metadata.topic and covers what you would write, write a peer stamped with that topic, not a new unstamped entry. The server numbers a peer itself (metadata.x_topic_ordinal, echoed as the ack's topic_ordinal), so never number a peer in its text; cite other peers by memory id.

Entities. Tri-state: omit it to let the content scan decide; [] means you considered referents and none apply; a list declares them.
- A task entry is {{'kind': 'task', 'id': <digits>, 'project_id': <optional>, 'relation': <optional>}}. id is the task number's digits, never "Task 3127". relation, at most one per task, is blocker (what the memory says holds until the task finishes), cause (the task introduced it), fix (the task is meant to remove it) or relevant.
- A file entry is {{'kind': 'file', 'path': <repo-relative path>}}, at most ten files: re-examine this memory when the file changes. It is refused on a graph-only category (entities_and_relations, temporal_facts, decisions_and_rationale without dual_write); with category omitted, paths the write could not keep come back under file_links_not_recorded.
A wrong shape is a ValidationError quoting the accepted shape. A declaration your content contradicts (a task one typo from a declared id, or the declared number under another project) is DeclaredReferentConflictRejected and nothing is written: fix the id, or write `task NNN` in the content.

Reply. stores_written and memory_ids say where the write landed: Mem0 has landed only when stores_written lists mem0 and memory_ids is non-empty. stores_pending_retry=['mem0'] means the embedding provider failed transiently and the server keeps retrying. task_facts gives the live status of each task the content names or entities declares; status words in your text are history. unverified_claim flags a commit or ticket claim in the content that could not be confirmed; the write is stored anyway.
"""

SEARCH_DESCRIPTION = """\
Search both memory stores. The query is routed automatically: entity, relational and temporal queries to Graphiti, preference and procedural queries to Mem0, broad queries to both. Graphiti results are entity edges (facts) whose ids are edge UUIDs.

Args:
- query: natural-language query.
- project_id: project scope (required).
- categories: filter to these taxonomy categories (optional).
- stores: force "graphiti" and/or "mem0" (optional; default automatic).
- limit: maximum top-level results, a positive int (default 10; above 1000 it is capped at 1000).
- agent_id, session_id: FILTERS on who wrote the memory (optional).
- include_planned: include planning-episode results, excluded by default (default False).
- caller_agent_id, caller_task_id: record who is ASKING; they never filter.

Reply. {'results': [...]}, plus degraded, failed_stores and failed_store_diagnostics only when a selected store failed.

Grouping. A child record (an amendment or sighting, whose metadata carries parent_id) folds into its parent's result, and a child-only match is replaced by the parent, so fewer than limit results is normal. A result with children carries a grouped block: amendment_count and sighting_count are exact, while the amendments list is truncated (marked truncated: True), so never read it as the whole set. A matched child's full text is in grouped['matched_children'], or in its amendments entry, marked matched: True. grouped['children_unavailable'] means the child read FAILED, not that there are none. A top-level parent_unresolved: True marks a child whose parent could not be found.

related_notes lists separate records that qualify a result, each with its own id; related_notes_unavailable: that read FAILED.

Attribution. Each top-level result carries agent_id (the writer), task_id (the writer's metadata task_id) and project_id beside created_at, null when unrecorded. project_id is the scope the record is stored under, not its origin; Graphiti results carry no agent_id or task_id.

topic_anchored: True marks a topic's canonical record pinned into the window by rule because a returned result carries its metadata.topic. Its position is by order, so its relevance_score is meaningless. The window stays limit long.

task_facts gives the live status of the tasks the results are about or mention, read from the task store: status words inside memory text are history. It is {'unavailable': <reason>} when no task store is configured or the read failed.
"""

SUBMIT_TASK_DESCRIPTION = """\
Create a task. The reply is {'ticket': 'tkt_<id>'}: call resolve_ticket with it for the outcome (a created task_id, combined into an existing task, or dropped). An open answer means not decided yet: resolve the SAME ticket again and never re-submit. A ticket the curator cannot judge yet parks as awaiting_curation and is curated later.

planning_mode=True skips the ticket: the task is created at once in deferred, and the reply is {'task_id': <id>, 'status': 'deferred', 'planning_mode': True}. Wire the batch's dependencies with add_dependency, then release it with commit_planning.

Args:
- project_root: absolute path of the project the task belongs to.
- title, description, details: the task text. Send title and description: a ticket without a title is created without curation, never combined or dropped. prompt (legacy) is read only when title is omitted: its first non-blank line, shortened if long, becomes the title, and the whole text the description unless description is given.
- dependencies: comma-separated task ids, e.g. "12,15".
- priority: critical, high, medium (default), low or polish.
- metadata: an object or a JSON string. docs/task-authoring.md is the full reference for its keys.
- tag: tag context (optional).
- planning_mode: see above (default False).
- routing_override_reason: see Path scope (default '').
- task_kind: 'normal' (default) or 'deterministic'.
- agent_id: attribution (optional; derived from the MCP context when omitted).

Refusals. Each comes back before anything is written, with its fix:
- RetiredMetadataKey: metadata.modules is retired. Declare FILE paths in metadata.files.
- LockCharterViolation: metadata.files names files, never directories.
- SimpleTaskFilesRequired: metadata.complexity='simple' (the one-agent fast path, for a single coherent edit) needs a non-empty metadata.files; files=[] does not satisfy it. Or omit complexity.
- ValidationError on task_kind: a deterministic task needs metadata.before_done ({'script': <executable path under project_root>, 'timeout_secs': <n>}) and/or always_escalates=True; a normal task may carry neither.
- DeliveredCheckPolarityViolation: a metadata.delivered_checks entry is already satisfied, or can never be. Repair it and resubmit. delivered_check_warnings entries in a successful reply are advisory.

Human gates. metadata.execution_class 'operational' (a one-time act no agent can carry out) or 'decision' (it needs a human ruling) turns the task into a gate that escalates to a human; the reply then carries routing_notice. A normal task whose declared files are all gitignored can be delivered by no commit: it is flagged (gitignored_deliverable_warning), and an agent's filing is converted into such a gate. Docs, comment and code edits are agent work: file them normally.

Path scope. A task whose metadata.files belong to another project is refused with DarkFactoryPathScopeViolation. The reply's remedies list gives each recovery with its when condition and exact action: apply the one entry whose when holds. routing_override_reason, the audited bypass, is a TOP-LEVEL argument, not a metadata key.
"""

UPDATE_TASK_DESCRIPTION = """\
Update an existing task's text, priority, dependencies or metadata. Prefer the structured fields: each one you pass overwrites its value. A call passing none of prompt, metadata, title, description, details, priority or dependencies is refused (NoFieldsToUpdateError) and writes nothing; tag alone makes no write. Status changes go through set_task_status: a status argument here is refused (status_via_update_task).

Args:
- id: the task id. project_root: absolute path of the project root.
- title, description, priority: REPLACE-ONLY. With text_mode='append' they are refused (text_append_to_replace_only). To extend one, get_task, concatenate locally, and resend the complete new value.
- details: replaced or appended per text_mode. prompt: legacy; written to details when details is omitted.
- metadata: an object or a JSON string encoding one; anything else is refused (metadata_not_an_object) and nothing is written.
- metadata_mode: REQUIRED with metadata, refused without it: 'merge' (supplied keys overwrite, omitted keys are kept), 'additive' (lists are unioned, existing scalars win) or 'replace' (the whole blob is overwritten). To retire a key, read the task, drop the key and resend the remainder with 'replace'.
- text_mode: 'replace' (the default) or 'append'; it applies to details/prompt only, and 'append' with neither is refused.
- append: retired, refused whatever its value (append_retired). Resend the repaired_call when offered; an append aimed at title, description or priority gets none (read-modify-write). Every write-mode refusal is WriteModeError.
- dependencies: a REPLACEMENT list of task ids. Each must exist and not be the task itself, and the list must not close a cycle (DependencyCycle names the cycle; remove one of its edges first).
- tag: tag context (optional). agent_id: attribution (optional; derived from the MCP context when omitted).
- client_op_id: an idempotency key. Repeat a timed-out call with the same key and it applies once.
- expected_text_fp: the task_text_fp from the get_task read you composed against. If the text changed since, TaskTextBaseStale is returned: re-read, recompose against the fresh text and resend with the fresh token, never the same text. A reconciliation-stage write that replaces text, i.e. any write not using text_mode='append', must send it (ReconTaskTextBaseRequired), and its reply carries text_verified.

Write-authority keys: done_provenance, deferral and cancel_reason (set_task_status writes them), declared_scope (submit_task), defects and defect_test_retirements (declare_defect, record_defect_outcome). Omit them under merge or additive: they are kept, and a sent done_provenance or defect key is refused even unchanged (deferral, cancel_reason and declared_scope accept an unchanged echo). Under replace carry all six back exactly as read. Refusals: done_provenance_via_update_task, deferral_write_authority, cancel_reason_write_authority, declared_scope_write_authority, defect_records_via_update_task.

metadata.files names files, never directories (LockCharterViolation). A delivered_checks entry the write introduces or changes is checked first, except on a done or cancelled task: DeliveredCheckPolarityViolation refuses it, while delivered_check_warnings entries are advisory.

Reply. A write that changes the text of an already-planned task carries amendment_advisory: the running agent does not see the change, and will_replan says whether the task re-plans at its next dispatch.
"""

SET_TASK_STATUS_DESCRIPTION = f"""\
Set the status of one or more tasks. Entering done, blocked, cancelled or deferred triggers targeted reconciliation.

Args:
- id: a task id, or comma-separated ids. children, superseded_by, co_cancelled, expected_stamped_at and restamp_only take a single id.
- status: pending, in-progress, review, blocked, deferred, done, cancelled, merge-deferred (a hold for atomic-train members) or infra-hold (an infrastructure hold, not dispatched).
- project_root: absolute path of the project root. tag: tag context (optional).
- agent_id: attribution (optional; derived from the MCP context when omitted).
- client_op_id: an idempotency key. Repeat a timed-out call with the same key and it applies once.
- claimant_run_id, heartbeat_at: the orchestrator's claimant stamp. Omit to leave it untouched; null clears it.

Done. Pass done_provenance: {{'kind': 'merged', 'commit': <merge sha>}} once the work landed on main; {{'kind': 'found_on_main', 'commit': <sha>, 'note': <the providing task or commit>}} when it was already there; or {{'kind': 'operational-verified', 'escalation_id': <id>, 'note': <text>}} for a no-code ask closed through a resolved escalation. The commit is ancestor-checked against main. A bare note with no kind is refused (done_provenance_invalid; its reason lists the kinds). A project's pre-done hook can refuse the write (pre_done_hook_rejected: fix what its stderr reports, then retry).

Reopening. Leaving done or cancelled needs reopen_reason, a short why; without it the write is refused (terminal_exit_rejected).

Deferred. Entering deferred needs deferral, saying what ends the hold: {{'kind': 'carried_by', 'carrier_task_id': <id>}}, {{'kind': 'until_condition', 'condition': <text>, 'expires_at': <ISO, optional>}}, {{'kind': 'held_by_session', 'holder_pid': <your $CLAUDE_PID>, 'grace_secs': <{GRACE_BOUNDS[0]}..{GRACE_BOUNDS[1]}, optional>}} or {{'kind': 'until_escalation', 'escalation_id': <esc-id pending in this project>}}; each may add reason. Sent to a deferred task it re-stamps the record. Refusals: deferral_required, deferral_invalid (reason_code, e.g. escalation_not_found or escalation_not_pending; field; value) and deferral_changed. A successful write echoes deferral, or deferral_cleared on leaving deferred; no echo means the hold was not recorded. expected_stamped_at makes the write conditional on the record with that stamped_at; restamp_only (with status='deferred' and a deferral) only re-stamps that record.

Holders. release_holder must be the literal true for a registered holder to go done, cancelled or deferred (followup_holder_protected for the follow-up holder, holder_protected for any other); it is a human act. Done or cancelled releases every held task at once, by the satisfied edge. Deferred releases nothing, but the follow-up holder's release promotes its follow-ups on all three.

Cancelling. List the live children with get_cancel_children first. children gives each one a disposition, keyed by its id (<project_id>:<id> for an external dependent): {{'action': 'keep'}}, {{'action': 'repoint', 'onto': [<id>, ...]}}, {{'action': 'fold', 'into': <id>}} or {{'action': 'moot'}}, each with an optional reason. superseded_by names the replacing task ids (a child it names defaults to keep); co_cancelled names children this act cancels too. cancel_reason is {{'kind': ..., 'target'?: <id>, 'note'?: <text>}}, applied to every id. Refusals: cancel_children_undispositioned, cancel_children_invalid, cancel_children_unknown, cancel_children_nested (cancel bottom-up), cancel_children_execution_failed (retry the same call), cancel_reason_required and cancel_reason_invalid (both list accepted_kinds).

A pending write to a deferred task first checks its metadata.delivered_checks: DeliveredCheckPolarityViolation refuses the whole batch; delivered_check_warnings entries are advisory.

Recipes: docs/task-authoring.md section 9 and the /cancel-with-children skill.
"""

COMMIT_PLANNING_DESCRIPTION = """\
Release a batch of tasks created with submit_task(planning_mode=True). It flips the comma-separated task_ids out of deferred atomically, so the scheduler sees the batch as one unit once its tasks and dependencies are wired.

Args:
- project_root: absolute path of the project root, as given to submit_task.
- task_ids: comma-separated ids, e.g. "42,43,44". Each id runs the same gates as set_task_status.
- target_status: 'pending' (the default) releases the batch for scheduling. 'deferred' keeps it parked and needs deferral (the set_task_status shape), which re-stamps each id. 'cancelled' discards it, with cancel_reason (the set_task_status shape) applied to every id. Any other value is refused.
- agent_id: attribution (optional; derived from the MCP context when omitted).
- manifest_root: the absolute path of a linked worktree of project_root's repository that holds the batch's PRD family, when that PRD is not on main yet. Omitted, capability-manifest sidecars are searched for in project_root. A path that is not such a worktree is refused with ManifestRootRefused and a reason_code, before anything is read or flipped.

Release rule. A pending or cancelled commit releases only a planning hold, or a deferred task with no record. Any other hold is refused for that id with deferral_invalid, reason_code='not_planning_hold', and that task stays deferred: release it with set_task_status. Each released id echoes the record it removed as deferral_cleared (None when there was none).

Delivered checks. A pending commit first checks every task's metadata.delivered_checks against main. A check that is already satisfied, or can never be, makes DeliveredCheckPolarityViolation reject the WHOLE batch, with nothing flipped: repair the named checks and commit again. delivered_check_warnings entries ({task_id, name, code, severity, message}) are advisory. Guide: docs/task-authoring.md section 3.3.

Reply. {success, results: [{task_id, result}, ...]}, the multi-id set_task_status shape. A pending commit also stamps the capability-manifest sidecars of the batch's PRD-bound tasks and reports it under manifest_stamping (one report per sidecar), plus manifest_stamping_action_required when the batch needs repair. Stamping never blocks the release.
"""
