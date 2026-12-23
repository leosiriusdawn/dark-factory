"""Table B — escalation-resolution-intent authority.

Implements ``plans/task-status-authority-prd.md`` contract C5 / decisions
D1, D2 (finding 10.0). This is the single authority mapping a resolve_issue
``(action, level, category)`` triple to the ``TaskEffect`` it produces —
consulted by ``escalation.server.resolve_issue`` BEFORE any record mutation
so an illegal action is rejected loudly (typed error, no write) instead of
silently.

Behaviour-preserving mapping (D2): the five ``TaskEffect`` values below are:
``restart`` -> ``pending``, ``park`` -> ``blocked`` (version-a: keeps the L2
escalation OPEN; NOT ``deferred``), ``abandon`` -> ``cancelled``, ``resume``
-> ``pending`` (orphan/cascade re-pend), ``close_only`` -> no status change.

Table B has two consumers, and this module is the only copy of the mapping
either reads. ``escalation.server.resolve_issue`` consults :func:`effect_for`
for action LEGALITY and writes no task status. The orchestrator harness
consults it for DISPATCH:
``orchestrator/src/orchestrator/harness.py::Harness._on_escalation_resolved``
branches on ``workflow_disposition`` and applies ``target_status``, and
``orchestrator/src/orchestrator/harness.py::Harness._cascade_unblock_member``
takes its ``resume`` re-pend target from the ``resume`` row.

WHO the ``resume`` row applies to changed in task 3540 (PRD
``plans/task-escalation-state-graph-prd.md`` D8, spec E9), while the table
content did not. The harness's consumption of the ``resume`` effect is now
keyed on CLAIMANT LIVENESS rather than on ``status == 'blocked'`` or
``escalation.level >= 1``: a task with NO live claimant re-pends to this
row's ``target_status`` whether it was ``blocked`` or ``in-progress`` and at
any level, while a task WITH a live claimant is skipped here because the
running workflow was already woken synchronously and owns its own re-pend.
See ``orchestrator/src/orchestrator/harness.py::Harness._cascade_unblock_member``.

G6 archive verification: a scan of the live ``data/escalations`` archive (636
records, 632 resolved/dismissed) found ``resolution_action`` values of
*exactly* ``{close_only, resume, restart, abandon, park}`` and nothing else,
occurring across escalation levels 0/1/2 and a wide category vocabulary
(including categories like ``milestone_gate`` far outside the original agent
set). Legality is not narrowed by category: the registered vocabulary,
``escalation.categories.EscalationCategory``, governs filing, not resolution.
``park`` at level 2 is semantically required (version-a) yet is absent from
the archive, proving archive-absence does not imply illegality. Conclusion:
the only combinations safe to reject are those whose *action* itself is
outside the five valid actions — legality is therefore NOT narrowed by
level or category today. ``ACTION_EFFECTS`` reflects this: every entry is
keyed on the wildcard sentinel :data:`ANY` for both the level-class and
category slots, leaving room for a future, more specific override without
changing today's behaviour or this module's public contract.

This module is intentionally pure: it defines the table and the
:func:`effect_for` lookup only, and holds no infra-hold override. The
infra-hold interaction (ω4, task 2200) is a harness pre-gate on
``orchestrator.task_status.is_infra_held`` in
``orchestrator/src/orchestrator/harness.py::Harness._cascade_unblock_member``,
not a Table B entry. Running a resumed held pure gate inline, which closes
or re-holds it, instead of re-pending it (task 3638,
``Harness._run_held_pure_gate_inline``) is likewise
a harness refinement in that method, not a Table B entry. This module also
does NOT import ``shared`` — the
``target_status`` values below are plain lowercase string literals kept in
parity with ``shared.task_statuses.TaskStatus`` by test (see
``tests/test_action_effects.py``), not by import, so this module adds no new
production dependency.

Each row also declares the RECORD side of its action (PRD C2): the
:class:`RecordDisposition` the escalation record ends in, and the
:class:`ActionPrecondition` set the record must satisfy for the action to be
legal. :func:`default_action` names the action a bare close implies for a
terminal status. ``escalation/src/escalation/server.py::resolve_issue``
takes its record write from ``record_disposition``, and
``escalation/src/escalation/ladder_gates.py::action_preconditions`` evaluates
``preconditions``, so the table is the one copy of the mapping.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from escalation.models import (
    EscalationStatus,
    ResolveAction,
    UnknownEscalationValue,
    parse_action,
    parse_status,
)


class _Wildcard:
    """Sentinel type for the :data:`ANY` wildcard — matches by identity only."""

    __slots__ = ()

    def __repr__(self) -> str:
        return 'ANY'


# Wildcard sentinel for the level-class / category slots of an ACTION_EFFECTS
# key. A single instance; equality and hashing are the default (identity)
# ones inherited from `object`, which is exactly what a sentinel needs.
ANY: Any = _Wildcard()

# ---------------------------------------------------------------------------
# Workflow disposition vocabulary (closed) — describes the live-workflow
# effect each of the five resolve_issue actions has today. Values are
# internal identifiers (not persisted), so their exact spelling is not a
# compatibility concern.
# ---------------------------------------------------------------------------
WORKFLOW_RESUME: str = 'resume_from_pause'
WORKFLOW_RESTART: str = 'restart_from_scratch'
WORKFLOW_PARK: str = 'park_kill_block_keep_l2_open'
WORKFLOW_ABANDON: str = 'abandon_kill_cancel'
WORKFLOW_NONE: str = 'no_effect'

WORKFLOW_DISPOSITIONS: frozenset[str] = frozenset(
    {
        WORKFLOW_RESUME,
        WORKFLOW_RESTART,
        WORKFLOW_PARK,
        WORKFLOW_ABANDON,
        WORKFLOW_NONE,
    }
)

# The dispositions that tear down a task's workflow and write its status.
TEARDOWN_DISPOSITIONS: frozenset[str] = frozenset({WORKFLOW_RESTART, WORKFLOW_PARK, WORKFLOW_ABANDON})


class RecordDisposition(StrEnum):
    """Where a resolve_issue action leaves the escalation record.

    KEEP_OPEN_AT_L2 is ``escalation/src/escalation/queue.py::EscalationQueue.park``'s
    write, and park stamps ``resolution_action='park'`` whatever the row's action. A
    held record is known by that stamp (park's own idempotency guard,
    ``escalation/src/escalation/sweep.py::backfill_record_facts``), and the resolve
    callback's event carries it as the action. So a row other than ``park`` that
    declares KEEP_OPEN_AT_L2 resolves as a park, as
    ``escalation/tests/test_resolve_issue_record_disposition.py::TestAnInjectedRow``
    pins; giving such a row its own action is a change to ``park`` and its readers.
    """

    KEEP_OPEN_AT_L2 = 'keep_open_at_l2'
    ARCHIVE_RESOLVED = 'archive_resolved'
    ARCHIVE_DISMISSED = 'archive_dismissed'

    @property
    def archives(self) -> bool:
        """Whether the action moves the record to the archive (closes it)."""
        return self is not RecordDisposition.KEEP_OPEN_AT_L2

    @property
    def dismisses(self) -> bool:
        """Whether the action archives the record dismissed rather than resolved."""
        return self is RecordDisposition.ARCHIVE_DISMISSED


class ActionPrecondition(StrEnum):
    """A condition the record must meet for a resolve_issue action to be legal."""

    # park keeps the record open at L2 as a gate; an info record never gates.
    NOT_INFO_SEVERITY = 'not_info_severity'


@dataclass(frozen=True)
class TaskEffect:
    """The task and record effects of a resolve_issue action.

    ``target_status`` is a plain lowercase status string (kept in parity
    with ``shared.task_statuses.TaskStatus`` by test, not by import) or
    ``None`` when the action has no task-status effect (``close_only``).
    ``record_disposition`` is required: every row states its record side.
    """

    target_status: str | None
    workflow_disposition: str
    record_disposition: RecordDisposition
    preconditions: frozenset[ActionPrecondition] = frozenset()


# ---------------------------------------------------------------------------
# Table B. Keyed on (action, level_class, category) per contract C5's
# declared shape, but every entry today is wildcarded on level_class and
# category (see module docstring / G6 verification) — current semantics are
# action-only. Exactly the members of escalation.models.ResolveAction; any
# other action is illegal (effect_for returns None).
# ---------------------------------------------------------------------------
ACTION_EFFECTS: dict[tuple[ResolveAction, object, object], TaskEffect] = {
    (ResolveAction.RESUME, ANY, ANY): TaskEffect(
        'pending', WORKFLOW_RESUME, RecordDisposition.ARCHIVE_RESOLVED,
    ),
    (ResolveAction.RESTART, ANY, ANY): TaskEffect(
        'pending', WORKFLOW_RESTART, RecordDisposition.ARCHIVE_RESOLVED,
    ),
    (ResolveAction.PARK, ANY, ANY): TaskEffect(
        'blocked', WORKFLOW_PARK, RecordDisposition.KEEP_OPEN_AT_L2,
        frozenset({ActionPrecondition.NOT_INFO_SEVERITY}),
    ),
    (ResolveAction.ABANDON, ANY, ANY): TaskEffect(
        'cancelled', WORKFLOW_ABANDON, RecordDisposition.ARCHIVE_DISMISSED,
    ),
    (ResolveAction.CLOSE_ONLY, ANY, ANY): TaskEffect(
        None, WORKFLOW_NONE, RecordDisposition.ARCHIVE_DISMISSED,
    ),
}

# The legal resolve_issue actions, in declaration order.
RESOLVE_ACTIONS: tuple[ResolveAction, ...] = tuple(ResolveAction)


def actions_whose_rows_all(
    holds: Callable[[RecordDisposition], bool],
    effects: Mapping[tuple[ResolveAction, object, object], TaskEffect] = ACTION_EFFECTS,
) -> tuple[ResolveAction, ...]:
    """The actions with a row in *effects*, every row of which has a record disposition *holds* admits.

    Every row counts, not only the wildcard one: :func:`effect_for` prefers a specific
    row, so an action is only safe to classify by what all its rows say. An action with
    no row at all is left out. The answer is in ``ResolveAction`` declaration order.
    """
    dispositions: dict[ResolveAction, list[RecordDisposition]] = {}
    for (action, _level_class, _category), effect in effects.items():
        dispositions.setdefault(action, []).append(effect.record_disposition)
    return tuple(
        action for action in RESOLVE_ACTIONS
        if action in dispositions and all(holds(d) for d in dispositions[action])
    )


# The actions that always archive the record, in declaration order.
CLOSING_ACTIONS: tuple[ResolveAction, ...] = actions_whose_rows_all(lambda d: d.archives)

# The actions that always dismiss the record, in declaration order: the only ones
# that may name a duplicate_of survivor (S2 PRD C5).
DISMISSING_ACTIONS: tuple[ResolveAction, ...] = actions_whose_rows_all(lambda d: d.dismisses)

# The action a bare close implies, keyed over models.TERMINAL_STATUSES.
_DEFAULT_ACTION_BY_TERMINAL_STATUS: dict[EscalationStatus, ResolveAction] = {
    EscalationStatus.RESOLVED: ResolveAction.RESUME,
    EscalationStatus.DISMISSED: ResolveAction.CLOSE_ONLY,
}


def default_action(status: str) -> ResolveAction:
    """The action a close to terminal *status* implies when none is named.

    Raises ``ValueError`` for a status outside the vocabulary
    (``UnknownEscalationValue``) or an open one, which has no close action.
    """
    parsed = parse_status(status)
    action = _DEFAULT_ACTION_BY_TERMINAL_STATUS.get(parsed)
    if action is None:
        raise ValueError(f'default_action: status {status!r} is not terminal; no close action')
    return action


def level_class(level: int) -> int:
    """Return the level-class used as the Table B lookup key for *level*.

    Faithful and non-lossy today (the identity function): ``ACTION_EFFECTS``
    wildcards the level-class slot for every entry (see module docstring),
    so no information is currently thrown away by classifying. A future,
    more specific override may bucket levels more coarsely without
    changing this function's contract.
    """
    return level


def effect_for(action: str, level: int, category: str) -> TaskEffect | None:
    """Look up the :class:`TaskEffect` for *(action, level, category)*.

    Does a most-specific -> wildcard fallback lookup: first tries the exact
    ``(action, level_class(level), category)`` key, then falls back to the
    wildcarded ``(action, ANY, ANY)`` key. Returns ``None`` when *action*
    itself is not a recognised resolve_issue action — today, level and
    category never narrow legality (see the G6 verification in the module
    docstring), so ``None`` is returned if and only if *action* is illegal.
    An *action* outside ResolveAction answers ``None`` rather than raising.
    """
    try:
        parsed = parse_action(action)
    except UnknownEscalationValue:
        return None
    lc = level_class(level)
    specific = ACTION_EFFECTS.get((parsed, lc, category))
    if specific is not None:
        return specific
    return ACTION_EFFECTS.get((parsed, ANY, ANY))
