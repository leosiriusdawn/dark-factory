"""The description each heavy escalation tool is listed with, as an agent reads it.

A tool registered with ``@mcp.tool(description=...)`` serves this text instead
of its docstring. The docstring stays the maintainer's account (rationale,
history, gate internals); the text here is the call contract only: what the
tool does, its arguments, its refusals and their fix, and which reply keys to
read. Its served size is held by
``escalation/tests/test_escalation_tool_description_budget.py::ESCALATION_BUDGET``.

Each constant is written at column 0, so its served size does not depend on
docstring dedenting. A vocabulary the text cites is interpolated from the
module that enforces it, never typed as a literal, so the contract cannot
drift from the check. Nothing here imports ``escalation.server``.
"""

from __future__ import annotations

from escalation.grant_delivery import GrantDelivery
from escalation.models import (
    NOTE_TO_FILE_CLASS,
    RESOLUTION_CLASS_REQUIRED_CODE,
    RESOLUTION_CLASSES,
)

RESOLVE_ISSUE_DESCRIPTION = f"""\
Resolve, park or dismiss one escalation. The call changes only the escalation record; the orchestrator applies the task effect.

Args:
- escalation_id: the record to act on.
- resolution: your text. It reaches the agent only on an L0 resume; otherwise it is stored for audit.
- action (default 'resume'):
  - resume: the task continues from its pause point.
  - restart: the task is re-pended; its branch, worktree and plan are reused. recut=True (restart only) instead re-cuts it fresh from main with a fresh architect plan; the old branch and worktree are set aside, nothing is deleted. Recut when the plan or branch itself is in question; a plain restart keeps committed branch work.
  - park: the record stays open at L2 and the task is blocked, with no re-dispatch. Refused on an info record (park_on_info): follow its hint.
  - abandon: the record is dismissed and the task cancelled. Decide its live children with children and superseded_by, in set_task_status's cancel shape (recipe: the /cancel-with-children skill).
  - close_only: the record is dismissed, with no task effect.
- resolved_by: who resolved it (e.g. "steward"). resolution_turns: how many turns resolving took.
- resolution_class: one of {', '.join(sorted(RESOLUTION_CLASSES))}. A level-2 close needs one unless the resolver has a default ({RESOLUTION_CLASS_REQUIRED_CODE}). {NOTE_TO_FILE_CLASS} goes on a note_to_file record and nothing else, and a note_to_file record takes no other class.
- granted_files: resume only. File-level, project-relative paths that widen the task's scope.
- acknowledge_declared_pins: see declared_pin_refused.
- escalate_model: resume or restart only; the next dispatch runs one model rung stronger.
- ruled_by_human: assert True only when a human ruled on this record and resolution cites that ruling.
- project_root: optional; when given it must name the project root this store serves, else an error and nothing changes.
- terminate: removed. Passing it is refused; name the action instead.

Refusals. Each changes nothing; fix the call and resend:
- illegal_transition: action is not one of the five above.
- recut_requires_restart: recut=True needs action='restart'.
- invalid_resolution_class: the class is not listed, or conflicts with the record's note_to_file flag.
- cancel_children_invalid, cancel_children_undispositioned, cancel_children_unknown, cancel_children_parent_terminal, cancel_children_unverified: the abandon pre-flight; the payload names the children to fix.
- bad_capability_header, level_forbidden, claimed_by_executor, ruled_by_human_forbidden, policy_state_unreadable: identity gates. The policy executor must hold a fresh claim_policy_class claim and pass resolution_class; the refusal names what is missing.
- declared_pin_refused: something outside this store relies on the record, or a cluster member, staying open. First read what each declared_pins entry's declared_by names. To spend the pins, resend with acknowledge_declared_pins naming every listed id; a partial list still refuses.
- cancel_children_residue_requires_late_disposition: only a human disposes a residue record; leave it pending.
- {RESOLUTION_CLASS_REQUIRED_CODE}: pass resolution_class.

Reply keys to read:
- late_resolution_captured: always present. True means a sweep had already closed the record: your text went to late_resolutions, your close did not take effect, and late_resolution_reason names the sweep.
- granted_files_delivery: always present, with granted_files_delivery_reason on a shortfall. '{GrantDelivery.SCHEDULED}' means routed, not landed. park discards a grant.
- related_pending: pending records that may carry the same question; report-only, nothing was closed. [] means none; an absent key means unknown.
- task_status_effect: 'none_no_orchestrator' on an abandon with no orchestrator attached, which cancelled nothing.
"""
