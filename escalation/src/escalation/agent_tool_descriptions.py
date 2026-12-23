"""The description each heavy escalation tool is listed with, as an agent reads it.

A tool registered with ``@mcp.tool(description=...)`` serves this text instead
of its docstring. The docstring stays the maintainer's account (rationale,
history, gate internals); the text here is the call contract only: what the
tool does, its arguments, its refusals and their fix, and which reply keys to
read. Its served size is held by
``escalation/tests/test_escalation_tool_description_budget.py::ESCALATION_BUDGET``.

Each constant is written at column 0, so its served size does not depend on
docstring dedenting. A vocabulary or code the text cites is interpolated from
the constant its enforcing module exports, so a rename there reaches the
served text. A refusal code minted as a bare literal at its refusal site has
no constant to import, so it is written here as a literal too and can drift
from the check unnoticed. Most such codes are minted inline in
``escalation.server``, which imports this module, so importing them from there
would be a cycle; a few are minted in ``escalation.policy_gate``.
"""

from __future__ import annotations

from shared.cancel_dispositions import CANCEL_CHILDREN_SKILL, CancelChildrenRefusalCode

from escalation.action_effects import DISMISSING_ACTIONS
from escalation.categories import EscalationCategory
from escalation.grant_delivery import GrantDelivery
from escalation.level_forbidden_audit import LEVEL_FORBIDDEN_CODE
from escalation.models import (
    ACTION_KEEP_DRIVING,
    ACTION_TERMINATE_CLEANLY,
    AGENT_FILABLE_LEVELS,
    BORN_AT_L2_SEVERITIES,
    HARNESS_SENTINEL_ROLE_PREFIXES,
    INVALID_DUPLICATE_OF_CODE,
    KNOWN_SEVERITIES,
    NOTE_TO_FILE_CLASS,
    RESOLUTION_CLASS_REQUIRED_CODE,
    RESOLUTION_CLASSES,
    STATUS_ACCEPTED_UNPERSISTED,
)
from escalation.policy_gate import MERGE_HALT_CLOSE_REFUSED_CODE, RESIDUE_CLOSE_REFUSED_CODE

# The abandon pre-flight's refusals that resolve_issue can return.
_ABANDON_PREFLIGHT_CODES = (
    CancelChildrenRefusalCode.INVALID,
    CancelChildrenRefusalCode.UNDISPOSITIONED,
    CancelChildrenRefusalCode.UNKNOWN,
    CancelChildrenRefusalCode.PARENT_TERMINAL,
    CancelChildrenRefusalCode.UNVERIFIED,
)

RESOLVE_ISSUE_DESCRIPTION = f"""\
Resolve, park or dismiss one escalation. The call changes only the escalation record; the orchestrator applies the task effect.

Args:
- escalation_id: the record to act on.
- resolution: your text. It reaches the agent only on an L0 resume; otherwise it is stored for audit.
- action (default 'resume'):
  - resume: the task continues from its pause point.
  - restart: the task is re-pended, reusing its branch and worktree; a plan confirmed before this ruling goes back to the architect with it. replan=True (restart only) plans fresh and keeps the branch; the old plan is archived as reference. recut=True (restart only) re-cuts fresh from main; the old branch and worktree are set aside, nothing deleted. Recut when the branch itself is in question.
  - park: the record stays open at L2 and the task is blocked, with no re-dispatch. Refused on an info record (park_on_info): follow its hint.
  - abandon: the record is dismissed and the task cancelled. Decide its live children with children and superseded_by, in set_task_status's cancel shape (recipe: the {CANCEL_CHILDREN_SKILL} skill).
  - close_only: the record is dismissed, with no task effect.
- resolved_by: who resolved it (e.g. "steward"). resolution_turns: how many turns resolving took.
- resolution_class: one of {', '.join(sorted(RESOLUTION_CLASSES))}. A level-2 close needs one unless the resolver has a default ({RESOLUTION_CLASS_REQUIRED_CODE}). {NOTE_TO_FILE_CLASS} goes on a note_to_file record and nothing else, and a note_to_file record takes no other class.
- granted_files: resume only. File-level, project-relative paths that widen the task's scope.
- acknowledge_declared_pins: see declared_pin_refused.
- duplicate_of: {' or '.join(DISMISSING_ACTIONS)} only; the exact id of the record this one duplicates (any status, not itself). Stored on the dismissed record; members do not inherit it.
- escalate_model: resume or restart only; the next dispatch runs one model rung stronger.
- ruled_by_human: assert True only when a human ruled on this record and resolution cites that ruling.
- project_root: optional; if given it must name this store's project root, else it is refused.
- cited_task_id: optional audit note naming the task your resolution cites; it is logged and authorises nothing. A stale_task_scoped auto-close is decided by the task store's read of the record's own task (and its pending members' tasks).
- terminate: removed. Passing it is refused; name the action instead.

Refusals. Each changes nothing; fix the call and resend:
- illegal_transition: action is not one of the five above.
- recut_requires_restart: recut=True needs action='restart'.
- replan_requires_restart: replan=True needs action='restart'.
- {INVALID_DUPLICATE_OF_CODE}: duplicate_of on another action, or not the exact id of another record.
- invalid_resolution_class: the class is not listed, or conflicts with the record's note_to_file flag.
- {', '.join(_ABANDON_PREFLIGHT_CODES)}: the abandon pre-flight; the payload names the children to fix.
- bad_capability_header, {LEVEL_FORBIDDEN_CODE}, claimed_by_executor, ruled_by_human_forbidden, policy_state_unreadable: identity gates. The policy executor must hold a fresh claim_policy_class claim and pass resolution_class; the refusal names what is missing.
- declared_pin_refused: something outside this store relies on the record, or a cluster member, staying open. First read what each declared_pins entry's declared_by names. To spend the pins, resend with acknowledge_declared_pins naming every listed id; a partial list still refuses.
- {RESIDUE_CLOSE_REFUSED_CODE}: only a human disposes a residue record; leave it pending.
- {MERGE_HALT_CLOSE_REFUSED_CODE}: resolving a merge-halt record unhalts the merge queue; only a human rules that, so leave it pending.
- {RESOLUTION_CLASS_REQUIRED_CODE}: pass resolution_class.

Reply keys to read:
- late_resolution_captured: present on every resolve or dismiss reply, absent on park, which never closes the record. True means a sweep had already closed the record: your text went to late_resolutions, your close did not take effect, and late_resolution_reason names the sweep.
- granted_files_delivery: always present, with granted_files_delivery_reason on a shortfall. '{GrantDelivery.SCHEDULED}' means routed, not landed. park discards a grant.
- related_pending: pending records that may carry the same question; report-only, nothing was closed. [] means none; an absent key means unknown.
- task_status_effect: 'none_no_orchestrator' on an abandon with no orchestrator attached, which cancelled nothing.
"""

MERGE_REQUEST_DESCRIPTION = """\
Submit a task branch to the orchestrator merge queue. Use it instead of merging into main yourself: the merge worker verifies the branch, detects conflicts and advances main.

Args:
- task_id, branch: the task and its branch.
- worktree: the task's own git worktree (see its schema).
- description: free text for the request (optional).
- wait_secs: 0 (default) returns at once with the queued or attached shape. Above 0 the call blocks up to a server-side clamp, then returns the outcome, or the queued shape if the merge has not finished by then; the timeout never cancels the request.
- verified_green: vouch only that you ran a passing verify of this branch against its own base. The tip is then treated as verified; the merge worker's own gate still runs.
- retry_failed_only: a caller vouch for post-merge verify retries; currently a no-op.
- lane: 'high' or 'normal'. Omitted, it inherits the task's metadata.merge_lane, which costs a task read; an explicit value skips that read and wins even when it is 'normal'. 'docs' is assigned only by the queue.

Replies, by status:
- done, conflict, blocked, already_merged, unknown_branch, failed: the outcome, with request_id, reason, conflict_details and push_status (failure_diagnostic on a failure; commit on already_merged). unknown_branch means the branch has no ref here: usually the request went to the wrong project's escalation server.
- queued: the request is waiting, with request_id, position, queue_depth, eta_seconds and the lane it got (lane, lane_source, lane_assigned_by, lane_applied). position None means unknown, never the front of the queue. lane_source 'unavailable' means the task read failed and the lane fell back to 'normal'.
- attached: the branch is already in flight, and request_id names that entry. lane_applied is False: your lane did not move it, so to get the high lane, merge_relane it while it waits, or merge_cancel it and resubmit. poll_by says which handle to poll: 'request_id' -> merge_status(request_id); 'task_id' -> merge_status(task_id=inflight_task_id), since request_id is then not a handle; 'branch' -> there is no handle, so poll get_merge_queue and do not read a first 'no_record' as a failure. pollable is poll_by != 'branch'.

Refusals. Nothing is enqueued:
- duplicate_in_verify: an earlier tip of this branch is already in verify (existing_mr, existing_sha). merge_cancel it, then resubmit.
- invalid_lane, queue_assigned_lane: follow the hint.
- an error with no code: no orchestrator is attached to this server, so there is no merge queue.
"""

PROMOTE_TO_L2_DESCRIPTION = f"""\
File a cluster of related L1 escalations as one human-facing L2 decision point. Resolving or dismissing the L2 cascades to its members, which stay pending at L1 until then. An L1 joins at most one pending L2.

Args:
- task_id: used to generate the L2's id; normally the first member's task id.
- agent_role: your identity, e.g. 'escalation-watcher-auto'.
- member_ids: the L1 ids to cluster (non-empty).
- root_cause: the dedup key. A pending L2 whose root_cause has the same canonical form (ignoring case, whitespace and punctuation) is updated rather than duplicated. It needs at least one word character.
- evidence: supporting context, stored as the L2's detail.
- options: proposed resolution paths, e.g. ['A: roll back', 'B: fix forward'].
- summary: the one-line cluster hypothesis.
- category: a registered escalation category (default 'design_concern'). An unregistered one is refused, naming the closest registered values.
- severity: omit it to inherit the members' highest severity, the right default. An explicit value (one of {', '.join(sorted(KNOWN_SEVERITIES))}) overrides that at mint, upward included: pass one when your analysis finds individually informational members collectively blocking. A fold never lowers an existing L2's severity.

Reply:
- status 'created' or 'updated', with id, members and the severity actually filed. An update also carries amendment_recorded (whether this call's framing was appended to the L2's amendments) and amendments (that list's length).
- already_clustered: {{member: [pending L2 ids]}}, present only when members were skipped because another pending L2 already holds them.

Refusals. Nothing is minted or folded:
- members_already_clustered (every member is held by another pending L2) and info_only_cluster (severity omitted and the members derive 'info'): follow next_action.
- eval_lane_contained: an eval-lane task or member; close those members with close_only.
- sentinel_task_id_required: re-issue with a task_id from required_task_ids.
- {LEVEL_FORBIDDEN_CODE}: this identity may not mint an L2.
- an error with no code: a bad argument (empty member_ids, a root_cause with no word character, an unknown severity or category).
"""

_AGENT_FILING_CATEGORIES = (
    EscalationCategory.SCOPE_VIOLATION,
    EscalationCategory.DESIGN_CONCERN,
    EscalationCategory.CLEANUP_NEEDED,
    EscalationCategory.DEPENDENCY_DISCOVERED,
    EscalationCategory.RISK_IDENTIFIED,
    EscalationCategory.INFRA_ISSUE,
)

# What escalate_blocker and escalate_info share: the observations rule and the
# common arguments. It ends inside the Args list, so each tool continues that
# list with its own arguments.
_FILING_CONTRACT = f"""\
State observations as fact. In summary, detail and each evidence observation record only what you measured; put any cause in hypothesis. Never recommend a destructive intervention (a ref move, a rewind) on a single observation: re-run or re-measure first.

Args:
- task_id: the task the filing is about. agent_role: your role.
- category: {', '.join(_AGENT_FILING_CATEGORIES)}. Any registered escalation category is accepted; an unregistered one is refused, naming the closest.
- summary: one line. detail: the full context. suggested_action: what you propose (optional).
- worktree, workflow_state: your worktree path and the workflow's state (optional).
- evidence: optional raw observations, each {{observation, measured_at, ref}}: a HEAD sha, a rerun result, a raw exit code. A malformed entry is refused.
- hypothesis: your causal diagnosis, kept apart from the observations (optional).
- failure_signature: a stable id for this failure (optional); same-signature filings fold where the category folds.
- terminal_state_is_the_bug: True when the filing stands although its task is already terminal; it then skips the auto-resolve that closes such a filing.
- project_root: optional; when given it must name the project root this store serves, else an error and nothing is filed.
- severity: one of {', '.join(sorted(KNOWN_SEVERITIES))}; an unknown value is refused. {' and '.join(sorted(BORN_AT_L2_SEVERITIES))} go straight to a human at L2 and are reserved for harness sentinels (agent_role starting with {' or '.join(HARNESS_SENTINEL_ROLE_PREFIXES)}): any other role's filing at either is downgraded to 'blocking', the request kept as original_severity.
"""

ESCALATE_BLOCKER_DESCRIPTION = f"""\
Report a problem that blocks your task; severity defaults to 'blocking'. For an observation you can work past, use escalate_info.

After the call, read the reply's action:
- '{ACTION_TERMINATE_CLEANLY}': commit any in-progress work, log your iteration and STOP. Do not retry: the handler resolves the issue and you will be re-invoked.
- '{ACTION_KEEP_DRIVING}': it comes with status '{STATUS_ACCEPTED_UNPERSISTED}'. The filing was accepted but nothing is confirmed on disk, so no handler may ever see it. Do not stop: keep driving the task, re-file ONCE on your next iteration, then terminate cleanly whatever that returns. A repeat is generally not folded and mints a new record, so retry only once.

{_FILING_CONTRACT}- level: one of {', '.join(map(str, sorted(AGENT_FILABLE_LEVELS)))}. 0 (default) files to the steward; 1 is the steward's re-escalation to the auto-watcher. Anything else is refused and nothing is filed. Never self-mint an L2: promote_to_l2 is the route.

Replies. Each carries id, status, level and action; get_escalation(id) reads the full record:
- 'queued': filed.
- 'dedup_skipped': folded into an existing record; id is the parent's (parent_id, child_id).
- auto-resolved: the task is already terminal (resolution, resolved_by).
- already resolved at filing: a concurrent resolver won; status is the record's real status.
- '{STATUS_ACCEPTED_UNPERSISTED}' with persist_check: see action above.
A reply with only an error filed nothing: fix what it names and resend.
"""

ESCALATE_INFO_DESCRIPTION = f"""\
Report a non-blocking observation, then keep working. severity defaults to 'info'.

{_FILING_CONTRACT}- note_to_file: True files a record that requests nothing, info severity only (else note_to_file_requires_info, and nothing is written). It is archived at filing, so no reviewer, steward or watcher reads it, and the task is untouched.

Replies. Each carries id, status and level, and no action key: carry on whatever the branch.
- note to file: status 'resolved', resolution_class '{NOTE_TO_FILE_CLASS}'.
- 'queued'; 'dedup_skipped' (parent_id, child_id); auto-resolved (the task is already terminal); already resolved at filing (status is the record's real status).
- '{STATUS_ACCEPTED_UNPERSISTED}' with persist_check: nothing is confirmed on disk.
A reply with only an error filed nothing: fix what it names and resend.
"""
