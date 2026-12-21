"""Escalation classification helpers.

Single site (INV-5) for six related but distinct classification concerns.
The first two are described in plans/escalation-lifecycle-dashboard-prd.md
Contract Seam 1; the third in plans/info-l0-disposition-router-prd.md D8; the
fourth in that PRD's D2; the fifth has no design doc, and its docstring is its
contract:

- ``classify_resolver_tier`` — maps a ``resolved_by`` attribution string to a
  coarse resolver *tier* (human / cascade / auto-watcher / steward /
  reaper-sweep / unknown / other-auto). A legacy ``l2-cascade:`` attribution
  still reads as cascade, through ``models.cascade_parent_id``.
- ``closing_seat`` / ``record_seat`` — the seat of a close being made (the
  caller states whether it is a cascade) and of a stored close (the record's
  ``cascade_parent_id`` field first). Every record-level tier question below,
  and the per-path benign default, is expressed through these two.
- ``resolver_tier`` — maps a closed record to its tier in ``RESOLVER_TIERS``:
  a cascade member is ``cascade`` first, then the human tier splits by the
  record's ``ruled_by_human`` flag into human-ruled and attended-seat
  (plans/instruments-honesty-prd.md decision 10;
  plans/review-all-s2-typed-escalation-record-facts-prd.md β1).
- ``effective_benign`` — the stamp-first-with-proxy-fallback predicate that
  turns a resolved/dismissed ``Escalation`` record into a
  ``(class, provenance)`` pair, so aggregators can report the stamped-vs-
  inferred split.
- ``info_l0_mechanical_class`` — which mechanical info-L0 class a record
  belongs to, if any: a registered filer role (``INFO_L0_MECHANICAL_ROLES``)
  or the discriminated done-step-commit orphan (``is_done_step_commit_orphan``).
- ``is_harness_filed`` — whether a record was filed by the harness (the bare
  ``HARNESS_ROLE`` or a sentinel-prefixed role) rather than by an agent.
- ``closed_by_non_sweep_resolver`` — whether a record was closed by something
  that carries a finding (an agent, a human, a cascade) rather than by an
  automated sweep.

All helpers are pure functions with no I/O — callers (queue.py, server.py,
and future dashboard aggregators) import them rather than re-deriving the
same resolver membership or benign/actionable logic independently.
"""

from __future__ import annotations

from collections.abc import Set as AbstractSet
from enum import StrEnum

from escalation.authority import COORDINATOR_IDENTITY
from escalation.models import (
    HARNESS_SENTINEL_ROLE_PREFIXES,
    OPEN_STATUSES,
    TERMINAL_STATUSES,
    WATCHER_AUTO_IDENTITY,
    Escalation,
    EscalationStatus,
    parse_status,
)
from escalation.models import cascade_parent_id as attributed_cascade_parent

# Resolver→tier classification table (plans/escalation-lifecycle-dashboard-prd.md
# Contract Seam 1). Exact-membership frozensets for the tiers whose
# resolved_by values are fixed literals; 'cascade' and 'steward' are matched
# by their parsers/prefix-suffix instead since they're parameterised by
# escalation id / task id.
# The coordinator is a human sitting, so its closes count in the human tier
# (plans/decision-stream-prd.md §3 decision 3).
_HUMAN_RESOLVERS: frozenset[str] = frozenset({
    'interactive', 'escalation-watcher', COORDINATOR_IDENTITY,
})
_AUTO_WATCHER_RESOLVERS: frozenset[str] = frozenset(
    {'escalation-watcher-auto', WATCHER_AUTO_IDENTITY}
)
_REAPER_SWEEP_RESOLVERS: frozenset[str] = frozenset({
    'harness-orphan-reaper',
    'auto-dismissed',
    'harness-escalation-revalidation-sweep',
    'orchestrator-starvation-watchdog',
})

_STEWARD_PREFIX = 'claude-task-'
_STEWARD_SUFFIX = '-steward'


class SeatTier(StrEnum):
    """The tier of the seat a ``resolved_by`` names, in display order."""

    HUMAN = 'human'
    CASCADE = 'cascade'
    AUTO_WATCHER = 'auto-watcher'
    STEWARD = 'steward'
    REAPER_SWEEP = 'reaper-sweep'
    UNKNOWN = 'unknown'
    OTHER_AUTO = 'other-auto'


def classify_resolver_tier(resolved_by: str | None) -> SeatTier:
    """Classify a ``resolved_by`` attribution string into a resolver tier.

    Order matters: exact human/auto-watcher/reaper-sweep membership checks
    run before the prefix/suffix checks and the ``other-auto`` fallthrough,
    so a literal match always wins. Unknown non-None values fall to
    ``'other-auto'`` (never silently dropped — INV-4: growth in this bucket
    is surfaced as its own chart segment).
    """
    if resolved_by is None:
        return SeatTier.UNKNOWN
    if resolved_by in _HUMAN_RESOLVERS:
        return SeatTier.HUMAN
    if attributed_cascade_parent(resolved_by) is not None:
        return SeatTier.CASCADE
    if resolved_by in _AUTO_WATCHER_RESOLVERS:
        return SeatTier.AUTO_WATCHER
    if resolved_by.startswith(_STEWARD_PREFIX) and resolved_by.endswith(_STEWARD_SUFFIX):
        return SeatTier.STEWARD
    if resolved_by in _REAPER_SWEEP_RESOLVERS:
        return SeatTier.REAPER_SWEEP
    return SeatTier.OTHER_AUTO


def closing_seat(resolved_by: str | None, *, via_cascade: bool) -> SeatTier:
    """The seat of a close being made: a cascade's whatever its resolver string, else that string's tier."""
    if via_cascade:
        return SeatTier.CASCADE
    return classify_resolver_tier(resolved_by)


def record_seat(record: Escalation) -> SeatTier:
    """The seat of *record*'s stored close: its ``cascade_parent_id`` field first, then ``resolved_by``."""
    return closing_seat(record.resolved_by, via_cascade=record.cascade_parent_id is not None)


# resolver_tier splits the human seat tier by the record's ruled_by_human flag.
HUMAN_RULED = 'human-ruled'
ATTENDED_SEAT = 'attended-seat'

# The record-tier vocabulary resolver_tier returns, in display order: the human
# split, then every other seat tier. The dashboard's frontend tier whitelists
# mirror this tuple.
RESOLVER_TIERS: tuple[str, ...] = (
    HUMAN_RULED,
    ATTENDED_SEAT,
    *(tier.value for tier in SeatTier if tier is not SeatTier.HUMAN),
)


def resolver_tier(record: Escalation) -> str:
    """The resolver tier of *record*: its cascade first, then a human ruling, then its seat.

    A cascade member is answered by its cascade, ahead of a human ruling it
    inherited: the ruling is scored once, on the L2
    (plans/review-all-s2-typed-escalation-record-facts-prd.md β1, ruling OQ-8).
    """
    seat = record_seat(record)
    if seat is SeatTier.CASCADE:
        return SeatTier.CASCADE.value
    if record.ruled_by_human is True:
        return HUMAN_RULED
    if seat is SeatTier.HUMAN:
        return ATTENDED_SEAT
    return seat.value


def effective_benign(record: Escalation) -> tuple[str | None, str]:
    """Return the (class, provenance) pair for *record* — stamp-first, proxy-fallback.

    - Stamped (``record.resolution_class`` is not None) -> the stamp itself,
      provenance ``'stamped'``. This covers both a direct explicit stamp and a
      cascade-inherited stamp (the member's ``resolution_class`` field is
      physically set either way).
    - Unstamped and ``status == 'dismissed'`` -> ``('benign', 'inferred')``.
    - Unstamped and ``status == 'resolved'`` -> ``('actionable', 'inferred')``.
    - Unstamped and ``status == 'pending'`` -> ``(None, 'excluded')`` — an open
      escalation has no resolution to classify yet.

    The status is re-parsed here (construction already parsed it, but the
    record is mutable): a value outside EscalationStatus raises
    ``UnknownEscalationValue`` rather than being silently folded into
    ``'excluded'`` (no-silent-fail-soft).
    """
    if record.resolution_class is not None:
        return record.resolution_class, 'stamped'
    status = parse_status(record.status, record_id=record.id)
    if status in OPEN_STATUSES:
        return None, 'excluded'
    return _INFERRED_CLASS_BY_TERMINAL_STATUS[status], 'inferred'


# The read-time proxy class of an unstamped terminal record, keyed over
# TERMINAL_STATUSES: a dismissal reads as benign, a resolution as actionable.
_INFERRED_CLASS_BY_TERMINAL_STATUS: dict[EscalationStatus, str] = {
    EscalationStatus.DISMISSED: 'benign',
    EscalationStatus.RESOLVED: 'actionable',
}


def closed_by_non_sweep_resolver(record: Escalation) -> bool:
    """Is *record* terminal, and closed by a resolver outside the reaper-sweep tier?

    An agent, a human, a cascade or another non-sweep actor decided it; a
    record naming its cascade parent was closed by that cascade, whatever its
    resolver string (``record_seat``). Both
    terminal states count, because ``resolve_issue``'s ``close_only`` and
    ``abandon`` actions dismiss rather than resolve.

    A steward's hand-off dismissal (``resolved_by='steward'``, filed with an
    L1) also passes, though it hands the record to a human rather than
    resolving it: the stamp is shared with the back-fill of an unattributed
    agent close, so the predicate cannot tell the two apart.
    """
    if record.status not in TERMINAL_STATUSES:
        return False
    return record_seat(record) is not SeatTier.REAPER_SWEEP


def default_resolution_class_for_resolver(
    resolved_by: str | None, *, via_cascade: bool = False,
) -> str | None:
    """Return the per-path benign default for *resolved_by*, or None.

    Reuses ``closing_seat`` (single site, INV-5 — the reaper-sweep resolver
    membership lives only in ``classify_resolver_tier``); a cascade close
    (*via_cascade*) never takes the sweep default. Automated sweep closes
    (age-out dismiss, orphan-reaper drop, starvation-watchdog self-clear,
    revalidation sweep) are definitionally benign: nothing actionable happens
    beyond closing a stale record. Every other tier — including human,
    auto-watcher, steward, and cascade — defaults to None, leaving the record
    unstamped so ``effective_benign``'s read-time proxy applies unless the
    caller passes an explicit ``resolution_class``.
    """
    seat = closing_seat(resolved_by, via_cascade=via_cascade)
    return 'benign' if seat is SeatTier.REAPER_SWEEP else None


# The orchestrator filer roles whose info-severity L0s are mechanical notices,
# closed per class as status-info (plans/info-l0-disposition-router-prd.md D8).
# Fail-loud rule: a role missing here routes to the curator leg, never to a
# silent status-info close, so a filer that renames its role degrades loudly.
INFO_L0_MECHANICAL_ROLES: frozenset[str] = frozenset({
    'orchestrator-starvation-watchdog',
    'orchestrator-merge-skew-tripwire',
    'orchestrator-no-landings-breaker',
    'orchestrator-warm-base-hard-down',
    'orchestrator-verify-host-monitor',
})

DONE_STEP_COMMIT_ORPHAN_CLASS = 'done-step-commit-orphan'

# The structured identities of the two harness-filed infra_issue classes whose
# remedy is the subject task's content landing (task 3587). Each is set by
# exactly one filing site in orchestrator/src/orchestrator/workflow.py:
# TaskWorkflow._escalate_unreconciled_done_step and
# TaskWorkflow._escalate_scope_invariant_violation. Matching on them, never on
# summary prose, is what lets the moot judge recognise the class.
DONE_STEP_COMMIT_SUGGESTED_ACTION = 'verify_wip_reconciliation'
SCOPE_DIVERGENCE_SUGGESTED_ACTION = 'reconcile_lock_scope'

# The bare role in-process harness code files under (workflow, merge worker,
# exit contract); sentinel-prefixed roles are the rest of the harness namespace.
HARNESS_ROLE = 'orchestrator'


def is_harness_filed(record: Escalation) -> bool:
    """Was *record* filed by the harness rather than by an agent?"""
    role = record.agent_role or ''
    return role == HARNESS_ROLE or role.startswith(HARNESS_SENTINEL_ROLE_PREFIXES)


def is_done_step_commit_orphan(esc: Escalation) -> bool:
    """Return True iff *esc* is the done-step-commit orphan class filed by
    ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._escalate_unreconciled_done_step``.

    Task 2725: this is the sole, stable, machine-readable discriminator for
    the one orphan-L0 class that is a false positive when its subject task
    was requeue-rebased — the step's recorded ``commit`` SHA is a
    pre-rebase intermediate no longer reachable from main, but the step's
    content landed on main under a new SHA via the merge.
    ``suggested_action='verify_wip_reconciliation'`` is set only by that
    one filing site (grep-confirmed sole occurrence repo-wide), so matching
    on it (plus ``agent_role``/``category``) is robust to summary-wording
    changes, unlike a fragile summary-substring match.
    """
    return (
        esc.agent_role == HARNESS_ROLE
        and esc.category == 'infra_issue'
        and esc.suggested_action == DONE_STEP_COMMIT_SUGGESTED_ACTION
    )


def info_l0_mechanical_class(
    record: Escalation,
    mechanical_roles: AbstractSet[str] = INFO_L0_MECHANICAL_ROLES,
) -> str | None:
    """The status-info class key for *record* (the D8 status-info leg), or None."""
    if record.agent_role in mechanical_roles:
        return record.agent_role
    if is_done_step_commit_orphan(record):
        return DONE_STEP_COMMIT_ORPHAN_CLASS
    return None
