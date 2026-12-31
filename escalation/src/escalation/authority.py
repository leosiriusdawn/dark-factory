"""Server-side identity-derived escalation authority policy.

PRD ``plans/task-status-authority-prd.md`` contract C8 / decision D7
(findings 10.1/10.2). Closes the general-case hole left by 2041's
header-opt-in capability guard: without this module, ANY caller other than
the patched auto-watcher could resolve/promote at any level simply by
omitting the X-Escalation-Levels header (default-open).

These tables constrain ONLY identified callers whose identity is a key of
``ROLE_LEVEL_ALLOWLIST`` / a member of ``PROMOTE_ALLOWED``. A header-less
connection (no X-Escalation-Identity) was the esc-2087-2 human-channel
guarantee. Since S2 ε (``plans/review-all-s2-typed-escalation-record-facts-prd.md``
ε, C6, D11) a header-less HTTP connection is UNIDENTIFIED: it keeps its
authority, but every successful authority-bearing act (:data:`AUTHORITY_BEARING`)
is warned with :class:`IdentityRequired`'s text and recorded in the record's
``unidentified_acts`` (INV-11), until ο refuses it.
Policy is DATA at module scope (mirrors
``escalation/src/escalation/action_effects.py::ACTION_EFFECTS`` and
``escalation/models.py::HARNESS_SENTINEL_ROLE_PREFIXES``), not an
``if resolved_by == watcher`` fork.

Layer direction: ``escalation`` is the lower fleet-wide package and must NOT
module-level import ``orchestrator`` (the existing orchestrator imports in
``escalation.server`` are deliberately lazy/in-function, optional). A string
both layers need and that only the orchestrator defines is therefore
duplicated here and pinned by a cross-layer TEST import in
``tests/test_authority.py``. The supervised watcher's identity is not one of
them: it lives in ``escalation/src/escalation/models.py::WATCHER_AUTO_IDENTITY``,
which the orchestrator imports, and :func:`watcher_connection_headers` builds
the headers the harness sends from it and the watcher's ceiling below.

Task 2630 adds a second, narrower policy on top of the above: an
above-ceiling ``close_only`` carve-out for the auto-watcher at L2 (see
:func:`l2_auto_close_class` below). The ceiling above remains the PRIMARY
gate — ``escalation/src/escalation/ladder_gates.py::capability_ceiling`` only consults the carve-out when
the ceiling would otherwise deny the call (``rec.level not in effective``),
so a non-``close_only`` action, a non-watcher identity, or a level other
than 2 never reaches it. Two of its classes enforce STRUCTURAL evidence
presence — case-insensitive regex markers required in the resolution text —
not semantic verification: the escalation server cannot itself run a git
merge-base or probe live infra, so for those it can only require that the
watcher QUOTED the proof, trusting the read-only watcher to have done the
check. The third, ``stale_task_scoped``, is decided by the server's own read
of the task store (task 9765, :func:`corroboration_refusal`). The denylist
(``L2_AUTO_CLOSE_DENY_CATEGORIES`` / ``L2_AUTO_CLOSE_DENY_ROLES``) is applied
BEFORE the allowlist, guaranteeing
the born-at-L2 human gates (the design_concern / milestone_gate /
milestone_check_failed / milestone_check_stalled / curator_adjudication_missing
/ review_due categories, and the ``orchestrator-deterministic`` sentinel role)
are never auto-closable even when a class predicate would otherwise match. That guarantee belongs to the
MCP ``resolve_issue`` path. Direct-queue paths also auto-close L2s, gated by
MEMBERSHIP rather than by class, so the category denylist does not bind them:

- ``orchestrator/src/orchestrator/sentinel_alarm_wrappers.py::discharge_sentinel_wrappers``,
  called by ``recovery_emission.py::resolve_recovery_veto_streak_escalation``,
  ``zero_progress_requeue.py::resolve_zero_progress_requeue_alert`` and
  ``progress_age.py::ProgressAgeDetector``, resolves an L2 of ANY category whose every member is an already-resolved
  alarm of the resolving detector's own class;
- ``orchestrator/src/orchestrator/offline_lane_escalations.py::release_lane_record``
  resolves an L2 whose only member is the lane's own released record.

Such a wrapper holds nothing the detector has not itself stood down.

Task 4541 adds ``PROMOTE_SENTINEL_BOUND_ROLES``, keyed on the agent_role of
the records being PROMOTED rather than on the caller's identity, so unlike
the tables above it binds header-less callers too. Tasks 6861 and 5880 bind
the offline lane's records and the zero-progress requeue alarm by the same
rule, and task 3171 the progress-age alarm.

Task 8422 adds ``POLICY_TABLE`` (PRD ``plans/decision-stream-prd.md`` §5.1):
the ONE enumeration of escalation policy classes. Each :class:`PolicyRow`
names the records it applies to, the acts it authorises, and the
presence-only evidence the resolution must quote or the task-store fact
that must hold, exactly as the 2630 carve-out above does; the carve-out's
three classes are rows of that table rather than a second copy of them.
Whether a class may act on a
given queue is a per-queue :class:`ClassSwitch` held outside this module.
Two more identified callers read it: ``EXECUTOR_IDENTITY`` (levels {0,1,2},
every act gated by :func:`executor_refusal`) and ``COORDINATOR_IDENTITY``
(full levels, denied only by :func:`coordinator_denied`: a fresh executor claim
on a class live on that queue).

Task 12940 adds ``RESIDUE_CLOSE_FORBIDDEN`` and :func:`residue_close_blockers`: the
auto-watcher and executor may not archive a pending record carrying ``cancel_children``,
directly or through an L2's cascade, enforced by
``escalation/src/escalation/policy_gate.py::RESIDUE_CLOSE_POLICY`` from ``resolve_issue`` and,
for the executor's claim, ``claim_policy_class``. Task 14655 adds ``MERGE_HALT_CATEGORIES``,
``HALT_CLOSE_FORBIDDEN`` and :func:`halt_close_blockers`, the same rule for a pending
merge-halt record, enforced by ``escalation/src/escalation/policy_gate.py::MERGE_HALT_CLOSE_POLICY``.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import ClassVar

from escalation.action_effects import RESOLVE_ACTIONS
from escalation.categories import EscalationCategory, require_registered_category
from escalation.models import (
    IDENTITY_HEADER,
    LEVELS_HEADER,
    WATCHER_AUTO_IDENTITY,
    CallerChannel,
    CallerIdentity,
    Escalation,
)
from escalation.store_identity import QueueKind
from escalation.task_status import (
    CORROBORATION_BUDGET_S,
    TERMINAL_TASK_STATUSES,
    TaskStatusLookup,
    within_budget,
)
from escalation.triage_ack import TRIAGE_ACK_STALENESS

logger = logging.getLogger(__name__)

# The escalation executor rotation (PRD plans/decision-stream-prd.md §3
# decision 3): levels {0,1,2}, every act class-gated by executor_refusal below.
EXECUTOR_IDENTITY = 'orchestrator-escalation-executor'

# The human sitting: full levels, denied only on a record carrying a fresh
# executor claim on a class live on that queue (coordinator_denied below).
COORDINATOR_IDENTITY = 'interactive:coordinator'

# Identity -> the set of escalation levels that identity may resolve/park.
# A present X-Escalation-Levels header may only NARROW within this ceiling,
# never widen it (see escalation/src/escalation/ladder_gates.py::capability_ceiling). Identities absent
# from this mapping fall back to the 2041 header-opt-in behaviour.
ROLE_LEVEL_ALLOWLIST: dict[str, frozenset[int]] = {
    WATCHER_AUTO_IDENTITY: frozenset({0, 1}),
    EXECUTOR_IDENTITY: frozenset({0, 1, 2}),
}


def effective_levels(caller: CallerIdentity) -> frozenset[int] | None:
    """The one ceiling: the levels *caller* may change, None for unrestricted (decision D7).

    A role in ROLE_LEVEL_ALLOWLIST is authoritative and a levels header only narrows it. Any
    other caller gets its header's levels, and one with no levels header is never default-denied.
    """
    identity, levels = caller.identity, caller.levels
    role_ceiling = ROLE_LEVEL_ALLOWLIST.get(identity) if identity is not None else None
    if role_ceiling is None:
        return levels
    return role_ceiling & levels if levels is not None else role_ceiling


def watcher_connection_headers() -> Mapping[str, str]:
    """The supervised escalation watcher's connection headers, derived from its ceiling."""
    return MappingProxyType({
        LEVELS_HEADER: ','.join(
            str(level) for level in sorted(ROLE_LEVEL_ALLOWLIST[WATCHER_AUTO_IDENTITY])
        ),
        IDENTITY_HEADER: WATCHER_AUTO_IDENTITY,
    })

# The identified automated seats. The policies below that refuse them are
# denylists and fail open, so a new rotation identity must join this set.
AUTOMATED_SEATS: frozenset[str] = frozenset({WATCHER_AUTO_IDENTITY, EXECUTOR_IDENTITY})

# Identities refused when they assert ruled_by_human=True: no automated seat is
# a human (plans/instruments-honesty-prd.md decision 9).
RULED_BY_HUMAN_FORBIDDEN: frozenset[str] = AUTOMATED_SEATS

# No automated seat can run `/cancel-with-children <parent> --late`, the only disposition
# of a residue record's children (plans/cancel-with-children-prd.md §4.11, D8).
RESIDUE_CLOSE_FORBIDDEN: frozenset[str] = AUTOMATED_SEATS


def residue_close_blockers(identity: str | None, records: Iterable[Escalation]) -> tuple[Escalation, ...]:
    """The pending cancel-children residue records among *records* that *identity* may not archive.

    The caller passes the resolve or claim target plus its readable cascade members; order is kept.
    """
    if identity not in RESIDUE_CLOSE_FORBIDDEN:
        return ()
    return tuple(record for record in records if record.status == 'pending' and record.cancel_children)


# The categories that own (or, after a restart, rehydrate) the merge-queue halt. Must equal
# orchestrator/src/orchestrator/merge_halt_escalation.py::MERGE_HALT_CATEGORIES; duplicated per
# the module docstring's layer rule and pinned in lockstep by tests/test_authority.py.
MERGE_HALT_CATEGORIES: frozenset[str] = frozenset({
    EscalationCategory.WIP_CONFLICT,
    EscalationCategory.UNMERGED_STATE,
    EscalationCategory.STASH_FAILED,
})

# Resolving a halt record unhalts the merge queue
# (orchestrator/src/orchestrator/harness.py::Harness._on_escalation_resolved): a human ruling.
HALT_CLOSE_FORBIDDEN: frozenset[str] = AUTOMATED_SEATS


def halt_close_blockers(identity: str | None, records: Iterable[Escalation]) -> tuple[Escalation, ...]:
    """The pending merge-halt records among *records* that *identity* may not archive.

    The caller passes the resolve or claim target plus its readable cascade members; order is kept.
    """
    if identity not in HALT_CLOSE_FORBIDDEN:
        return ()
    return tuple(
        record for record in records
        if record.status == 'pending' and record.category in MERGE_HALT_CATEGORIES
    )

# The human identities, the one human set (S2 PRD D11): the identity header
# names the channel, and these channels are human. classify.py's human tier
# and PROMOTE_ALLOWED read it.
HUMAN_IDENTITIES: frozenset[str] = frozenset({
    'interactive', 'escalation-watcher', COORDINATOR_IDENTITY,
})

# Identities permitted to mint a new L2 via promote_to_l2: the auto-watcher,
# the executor (plans/decision-stream-prd.md §3 decision 3) and every human
# identity (D11; the coordinator's "full levels" would be contradicted by a
# refused promote). An identified caller outside this set is refused. Since
# S2 ε a header-less caller is admitted but warned and stamped unidentified;
# ο will refuse it.
PROMOTE_ALLOWED: frozenset[str] = frozenset({WATCHER_AUTO_IDENTITY, EXECUTOR_IDENTITY}) | HUMAN_IDENTITIES

# The authority-bearing escalation acts (S2 PRD ε, row 18a), one row per
# (tool, action). The resolve_issue rows are derived from the action table, so
# a new action is authority-bearing by construction; the other tools have one
# tool-level row (action None). Filings and reads are never authority-bearing.
AUTHORITY_BEARING: frozenset[tuple[str, str | None]] = frozenset(
    {('resolve_issue', str(action)) for action in RESOLVE_ACTIONS}
    | {
        (tool, None)
        for tool in (
            'promote_to_l2', 'stamp_triage', 'amend_escalation', 'claim_policy_class',
            'release_policy_class', 'declare_pin',
        )
    }
)

# The wire code of the identity refusal (S2 PRD ε / ο).
IDENTITY_REQUIRED_CODE = 'identity_required'


@dataclass(frozen=True)
class IdentityRequired:
    """An authority-bearing act by an UNIDENTIFIED connection, and the text that explains the fix.

    Before ο the text is returned beside a successful answer under ``identity_warning``
    (``escalation/src/escalation/policy_gate.py::note_unidentified_act``); from ο it is
    returned as ``{'error': message(), 'code': code}``. The text therefore never claims
    the call was allowed.
    """

    tool: str
    action: str | None
    level: int | None

    code: ClassVar[str] = IDENTITY_REQUIRED_CODE

    def message(self) -> str:
        return (
            f'{self.tool}(action={self.action!r}, level={self.level!r}) is an authority-bearing '
            f'escalation act, and this connection sent no {IDENTITY_HEADER} header. Add the '
            "header to the escalation server's entry in the MCP configuration this session was "
            "launched with (the project's .mcp.json, or the file passed to --mcp-config): "
            f'"headers": {{"{IDENTITY_HEADER}": "<your identity>"}}'
        )


def identity_required_refusal(
    caller: CallerIdentity, *, tool: str, action: str | None, level: int | None,
) -> IdentityRequired | None:
    """The identity refusal for an UNIDENTIFIED authority-bearing act, else None."""
    if caller.channel is not CallerChannel.UNIDENTIFIED or (tool, action) not in AUTHORITY_BEARING:
        return None
    return IdentityRequired(tool=tool, action=action, level=level)


@dataclass(frozen=True)
class Attribution:
    """Who a resolve or park is stamped as: ``resolved_by`` and a human's own ``resolver_detail``."""

    resolved_by: str | None
    resolver_detail: str | None


def resolve_attribution(caller: CallerIdentity, claimed: str | None) -> Attribution:
    """D11: an asserted identity names the resolver; a human identity keeps a differing claim as detail.

    With no identity the *claimed* ``resolved_by`` argument is kept as sent.
    """
    identity = caller.identity
    if identity is None:
        return Attribution(resolved_by=claimed, resolver_detail=None)
    detail = (
        claimed
        if identity in HUMAN_IDENTITIES and claimed is not None and claimed != identity
        else None
    )
    return Attribution(resolved_by=identity, resolver_detail=detail)

# MEMBER agent_roles (not caller identities — disjoint from PROMOTE_ALLOWED)
# whose records live under a SYNTHETIC sentinel task id. An L2 clustering only
# such records must be minted under one of its members' own task ids: minted
# under a caller-chosen REAL id, it becomes a record every veto predicate reads
# on that task, so the alarm about a hold becomes part of the hold
# (esc-5469-11).
# Must equal orchestrator.recovery_emission.RECOVERY_VETO_STREAK_ROLE,
# orchestrator.offline_lane_escalations.LANE_ESCALATION_ROLE,
# orchestrator.zero_progress_requeue.ZERO_PROGRESS_REQUEUE_ROLE and
# orchestrator.progress_age.PROGRESS_AGE_ROLE; the full WHY is
# at orchestrator/src/orchestrator/recovery_emission.py::
# RECOVERY_VETO_STREAK_SENTINEL_PREFIX. Duplicated (not imported) to preserve
# the escalation -> orchestrator layer direction; each member is pinned in
# lockstep by its own test in tests/test_authority.py.
PROMOTE_SENTINEL_BOUND_ROLES: frozenset[str] = frozenset({
    'orchestrator-recovery-veto-streak',
    'orchestrator-offline-lane',
    'orchestrator-zero-progress-requeue',
    'orchestrator-progress-age',
})


# ---------------------------------------------------------------------------
# L2 auto-close carve-out (task 2630) — a narrow exception, gated by quoted
# evidence or by the task store (task 9765), ABOVE the {0,1} ceiling above,
# scoped to the auto-watcher identity only.
# ---------------------------------------------------------------------------

# The only resolve_issue action ever carved out above the ceiling. Every
# other action (resume/restart/park/abandon) stays level_forbidden at L2.
L2_AUTO_CLOSE_ACTION: str = 'close_only'

# Categories that are NEVER auto-closable regardless of class match — the
# born-at-L2 human-judgment categories (design decisions, and the THREE milestone
# categories the deterministic runner files: 'milestone_gate' — the gate
# itself — 'milestone_check_failed' — a failed predicate check — and
# 'milestone_check_stalled' — a re-arming predicate still "not yet" at its stall
# cap. The latter two are also covered by L2_AUTO_CLOSE_DENY_ROLES below (all
# file under agent_role='orchestrator-deterministic'), but are listed here too
# for defense-in-depth so a future filing under a different role stays blocked.
# 'curator_adjudication_missing' (filed by ``orchestrator.deterministic_runner``)
# is the re-ask raised when a 'human_curator_gate' task resumes with no
# 'human_curator_adjudicated_at' stamp; auto-closing it re-opens the task-3181
# incident verbatim (esc-3181-1 was auto-resolved by the watcher whose own
# resolution text said the curator work was "deliberately NOT executed"). Like
# 'milestone_check_failed' it is ALSO covered today by L2_AUTO_CLOSE_DENY_ROLES
# (it files under agent_role='orchestrator-deterministic'), and is listed here
# for that same defense-in-depth reason. 'review_due' is the runner-filed human
# gate of a trigger chain, held for the same reason.
#
# Every member is spelled through the registry, so a misspelling fails at
# import instead of silently ending the denial. The five RUNNER-FILED members
# are additionally held in lockstep with their named constants in
# ``orchestrator.deterministic_runner`` by the function-local orchestrator
# imports in ``tests/test_authority.py``, per the layer-direction rule in this
# module's docstring.
# Checked BEFORE the allowlist (denylist-first).
L2_AUTO_CLOSE_DENY_CATEGORIES: frozenset[str] = frozenset({
    EscalationCategory.DESIGN_CONCERN,
    EscalationCategory.MILESTONE_GATE,
    EscalationCategory.MILESTONE_CHECK_FAILED,
    # The stall escalation of a re-arming predicate (PRD completion-driven-triggers C1).
    EscalationCategory.MILESTONE_CHECK_STALLED,
    EscalationCategory.CURATOR_ADJUDICATION_MISSING,
    # The human gate of a trigger chain (PRD completion-driven-triggers C4).
    EscalationCategory.REVIEW_DUE,
})

# Agent roles that are NEVER auto-closable regardless of category/evidence —
# the born-at-L2 human-gate sentinel role (deterministic always_escalates /
# operator / acceptance / milestone predicate gates all file under this role
# per CLAUDE.md's "Deterministic task kind" section). Checked BEFORE the
# allowlist (denylist-first).
L2_AUTO_CLOSE_DENY_ROLES: frozenset[str] = frozenset({'orchestrator-deterministic'})

# The roles a host alarm files under. 'harness-dashboard-watchdog' is the role
# scripts/dashboard-watchdog.py::ESCALATION_AGENT_ROLE files under (the PRD's
# bare 'dashboard-watchdog' is not a role any filer writes);
# tests/test_authority.py pins it in lockstep. 'orchestrator-watchdog' (PRD
# boundary row 3) has no filer yet: it reserves the role for the task-8270
# host alarm.
HOST_FILER_ROLES: frozenset[str] = frozenset({
    'orchestrator-watchdog', 'harness-dashboard-watchdog',
})

# The roles a rotation supervisor's alarms file under. The watcher role's home is
# orchestrator/src/orchestrator/watcher_rotation_exit.py::WATCHER_SUPERVISOR_ROLE,
# which every watcher-supervisor alarm files under, the outage alarm
# Harness._WATCHER_OUTAGE_ALARM included; the executor role is task 8423's
# orchestrator/src/orchestrator/executor_rotation.py::executor_outage_alarm.
# The executor must never claim an alarm saying its own or a sibling rotation's
# supervisor is down: the host resolves each on recovery. Like
# 'orchestrator-watchdog', the executor role is reserved until its filer lands;
# tests/test_authority.py pins the watcher role in lockstep.
SUPERVISOR_OUTAGE_ROLES: frozenset[str] = frozenset({
    'orchestrator-watcher-supervisor', 'orchestrator-executor-supervisor',
})

# The executor's deny roles: the sentinel role above, the host alarms and the
# supervisor outage alarms. Its deny categories ARE L2_AUTO_CLOSE_DENY_CATEGORIES.
EXECUTOR_DENY_ROLES: frozenset[str] = (
    L2_AUTO_CLOSE_DENY_ROLES | HOST_FILER_ROLES | SUPERVISOR_OUTAGE_ROLES
)

# How long an executor claim stays fresh: it expires with the triage-ack
# freshness window (plans/decision-stream-prd.md §3 decision 4).
CLAIM_TTL = TRIAGE_ACK_STALENESS


# ---------------------------------------------------------------------------
# The policy table (task 8422; PRD plans/decision-stream-prd.md §5.1).
# ---------------------------------------------------------------------------


class ClassSwitch(StrEnum):
    """A policy class's per-queue switch (PRD §3 decision 2).

    ``shadow`` only measures; ``live`` lets the class act; ``off`` withdraws it.
    """

    OFF = 'off'
    SHADOW = 'shadow'
    LIVE = 'live'


class PolicyAction(StrEnum):
    """Every act a policy row may authorise.

    ``close_only`` and ``resume`` are ``resolve_issue`` actions; the rest are
    task-side or infra acts the executor performs before it resolves.
    ``park``, ``restart`` and ``abandon`` are absent on purpose: no class is
    ever granted them. ``update_task_amendment`` is the shadow codec's existing
    spelling of "amend the task record", reused rather than re-coined.
    """

    CLOSE_ONLY = 'close_only'
    RESUME = 'resume'
    DONE_FLIP = 'done_flip'
    UPDATE_TASK_AMENDMENT = 'update_task_amendment'
    ADD_DEPENDENCY = 'add_dependency'
    FILE_TASK = 'file_task'
    RECOVER_MAIN = 'recover_main'
    B3_APPLY = 'b3_apply'
    REPLAY_DEAD_LETTERS = 'replay_dead_letters'
    REPROBE_QUARANTINE = 'reprobe_quarantine'


# The acts the ratified skeleton counts as reversible
# (docs/escalation-standing-policy.md '## Reversible actions').
REVERSIBLE_POLICY_ACTIONS: frozenset[PolicyAction] = frozenset({
    PolicyAction.CLOSE_ONLY,
    PolicyAction.RESUME,
    PolicyAction.ADD_DEPENDENCY,
    PolicyAction.UPDATE_TASK_AMENDMENT,
    PolicyAction.FILE_TASK,
})

# Not reversible, but stampable under a named waiver (Leo, 2026-11-04;
# plans/decision-stream-prd.md §3 decision 7).
REVERSIBILITY_WAIVED_ACTIONS: frozenset[PolicyAction] = frozenset({PolicyAction.DONE_FLIP})


_RESOLVE_ACTIONS: frozenset[str] = frozenset(RESOLVE_ACTIONS)

# A file-writing or main-moving class is audited at 100% until it has this
# many closes (PRD §3 decisions 5 and 6).
FULL_AUDIT_MIN_N = 20

_POLICY_CLASS_SLUG = re.compile(r'[a-z0-9_]+')


@dataclass(frozen=True)
class PolicyMatch:
    """Which records a row applies to.

    ``categories`` must contain the record's category, and ``agent_role``
    must FULL-match its agent_role; the two are ANDed. ``None`` leaves that
    dimension unconstrained, so an all-``None`` match is any record outside
    the deny lists.
    """

    categories: frozenset[EscalationCategory] | None = None
    agent_role: re.Pattern[str] | None = None

    def __post_init__(self) -> None:
        for category in self.categories or ():
            require_registered_category(category)

    def matches(self, category: str, agent_role: str) -> bool:
        if self.categories is not None and category not in self.categories:
            return False
        return self.agent_role is None or self.agent_role.fullmatch(agent_role) is not None


@dataclass(frozen=True)
class PolicyRow:
    """One policy class: the records it covers, its acts, and what authorises them.

    Every evidence pattern must search-match the resolution text; that is
    presence of quoted proof, not verification of it (see the 2630 paragraph
    in this module's docstring). A ``corroborate`` predicate is a fact read
    from the task store instead, and a row with one authorises only when it
    holds (:func:`corroboration_refusal`). A row needs evidence or a predicate.
    ``corroborated_fact`` says what the predicate needs of a record, for the
    refusal to name; a row has one exactly when it has a predicate.
    """

    policy_class: str
    match: PolicyMatch
    actions: frozenset[PolicyAction]
    evidence: tuple[re.Pattern[str], ...]
    file_writing: bool = False
    queue_kind: QueueKind = 'project'
    initial_state: ClassSwitch = ClassSwitch.SHADOW
    corroborate: Callable[[Escalation, TaskStatusLookup], bool] | None = None
    corroborated_fact: str = ''

    def __post_init__(self) -> None:
        slug = self.policy_class
        if not _POLICY_CLASS_SLUG.fullmatch(slug):
            raise ValueError(f'policy_class {slug!r} must match ^[a-z0-9_]+$')
        if not self.actions:
            raise ValueError(f'policy row {slug!r} allows no action: {self.actions!r}')
        if _RESOLVE_ACTIONS.isdisjoint(self.actions):
            raise ValueError(
                f'policy row {slug!r} allows no resolve_issue action; '
                f'got {sorted(map(str, self.actions))}'
            )
        if not self.evidence and self.corroborate is None:
            raise ValueError(
                f'policy row {slug!r} requires evidence or a corroborate predicate; '
                f'got evidence={self.evidence!r} and no corroborate'
            )
        if (self.corroborate is None) != (not self.corroborated_fact):
            raise ValueError(
                f'policy row {slug!r} needs a corroborated_fact exactly when it has a corroborate '
                f'predicate; got corroborate={self.corroborate!r} and '
                f'corroborated_fact={self.corroborated_fact!r}'
            )
        for pattern in self.evidence:
            if not isinstance(pattern, re.Pattern):
                raise ValueError(
                    f'policy row {slug!r} evidence entry {pattern!r} is '
                    f'{type(pattern).__name__}, not a compiled re.Pattern'
                )

    @property
    def reversible(self) -> bool:
        """True iff every act the row allows is reversible; a waived act does not make a row reversible."""
        return self.actions <= REVERSIBLE_POLICY_ACTIONS

    @property
    def audit_full_until(self) -> int:
        """How many closes this class is audited at 100% for before random draw."""
        touches_files = self.file_writing or PolicyAction.RECOVER_MAIN in self.actions
        return FULL_AUDIT_MIN_N if touches_files else 0

    def missing_evidence(self, resolution: str) -> tuple[str, ...]:
        """The source of each evidence pattern *resolution* fails to match, in row order."""
        return tuple(pattern.pattern for pattern in self.evidence if not pattern.search(resolution))

    def evidence_present(self, resolution: str) -> bool:
        return not self.missing_evidence(resolution)


def _any_of(*alternatives: str) -> re.Pattern[str]:
    """One case-insensitive evidence pattern satisfied by any of *alternatives*."""
    return re.compile('|'.join(f'(?:{a})' for a in alternatives), re.IGNORECASE)


def _role(*agent_roles: str) -> re.Pattern[str]:
    """An agent_role pattern that full-matches exactly one of *agent_roles*."""
    return re.compile('|'.join(map(re.escape, agent_roles)))


def _categories(*members: EscalationCategory) -> PolicyMatch:
    return PolicyMatch(categories=frozenset(members))


def _actions(*members: PolicyAction) -> frozenset[PolicyAction]:
    return frozenset(members)


def subject_task_terminal(record: Escalation, task_status: TaskStatusLookup) -> bool:
    """True iff the task store reads *record*'s own task done or cancelled."""
    return task_status(record.task_id) in TERMINAL_TASK_STATUSES


# What subject_task_terminal needs of a record, as a refusal names it.
SUBJECT_TASK_TERMINAL_FACT = f"the record's task to read one of {sorted(TERMINAL_TASK_STATUSES)}"


_C = EscalationCategory
_A = PolicyAction
_ANY_RECORD = PolicyMatch()

_SHA = r'\b[0-9a-f]{7,40}\b'
_ANCESTOR = (r'is[- ]ancestor', r'merge-base')
_TASK_CITE = r'task\s+#?\d+'
_ESC_ID = r'\besc-[\w-]*\d'
# A quoted liveness-probe token from a known key allowlist, NOT an arbitrary
# "word=word" token, so incidental '='s in prose ('note=ok') cannot satisfy it.
# Admits the '>' comparison harness.py itself emits (MainPID>0).
_PROBE_TOKEN = r'\b(?:paused|ActiveState|MainPID|ActiveEnterTimestamp)\b\s*[=:>]\s*\S+'

_FOUND_ON_MAIN_EVIDENCE = (_any_of(r'found_on_main'), _any_of(_SHA), _any_of(*_ANCESTOR))
_FOUND_ON_MAIN_ACTIONS = _actions(_A.DONE_FLIP, _A.CLOSE_ONLY)

# Moved classes (PRD §3 decision 7): acts already granted to the interactive
# session, moving to the executor after a shadow period that only measures.
_MOVED_ROWS: tuple[PolicyRow, ...] = (
    # Class 1b.
    PolicyRow(
        'landing_provenance', _categories(_C.PROVENANCE_UNATTRIBUTED),
        _FOUND_ON_MAIN_ACTIONS, _FOUND_ON_MAIN_EVIDENCE,
    ),
    # Class 3, self-execute item 12: a disposition, not a category.
    PolicyRow('found_on_main', _ANY_RECORD, _FOUND_ON_MAIN_ACTIONS, _FOUND_ON_MAIN_EVIDENCE),
    # Class 2's update_task half.
    PolicyRow(
        'delivered_check_repath', _categories(_C.DEPENDENCY_CAPABILITY),
        _actions(_A.UPDATE_TASK_AMENDMENT, _A.RESUME),
        (_any_of(r'delivered_checks?'), _any_of(rf'pass(?:es|ed)?\s+at\s+(?:main|{_SHA})')),
    ),
    # Item 1.
    PolicyRow(
        'read_only_probe_answered', _ANY_RECORD, _actions(_A.CLOSE_ONLY),
        (
            _any_of(r'\bprobe\b'),
            _any_of(r'->', r'=>', r'\brc\s*=', r'exit(?:ed)?\s*(?:code\s*)?\d'),
        ),
    ),
    # Item 3.
    PolicyRow(
        'premature_gate_followup', _ANY_RECORD,
        _actions(_A.FILE_TASK, _A.ADD_DEPENDENCY, _A.CLOSE_ONLY),
        (_any_of(_TASK_CITE), _any_of(r'\bdelayed\b'), _any_of(r'\bdepend')),
    ),
    # Item 4.
    PolicyRow(
        'preserved_payload_recovered', _ANY_RECORD,
        _actions(_A.UPDATE_TASK_AMENDMENT, _A.CLOSE_ONLY),
        (_any_of(r'\brecovered\b'), _any_of(_TASK_CITE)),
    ),
    # Item 5.
    PolicyRow(
        'owner_finding_appended', _ANY_RECORD,
        _actions(_A.UPDATE_TASK_AMENDMENT, _A.CLOSE_ONLY),
        (_any_of(_TASK_CITE), _any_of(r'status\s*[=:]\s*pending'), _any_of(r'\bappend')),
    ),
    # The three task-2630 carve-out classes; L2_AUTO_CLOSE_ALLOWLIST below
    # orders them for the auto-watcher.
    #
    # superseded_main_sweep serves only orchestrator-main-sweep records
    # already superseded by a newer sweep escalation: it requires BOTH that
    # newer sweep-escalation id (``esc-...``) AND proof the failing tip is an
    # ancestor of a now-green main.
    PolicyRow(
        'superseded_main_sweep', PolicyMatch(agent_role=_role('orchestrator-main-sweep')),
        _actions(_A.CLOSE_ONLY),
        (
            _any_of(r'esc-\S+'),
            _any_of(
                r'is[- ]ancestor', r'merge-base', r'ancestor of', r'verifies clean', r'gate re-run',
            ),
        ),
    ),
    # self_cleared_infra mirrors harness._revalidate_open_deterministic_escalation:
    # it requires a quoted liveness-probe token (see _PROBE_TOKEN).
    PolicyRow(
        'self_cleared_infra', _categories(_C.INFRA_ISSUE), _actions(_A.CLOSE_ONLY),
        (_any_of(_PROBE_TOKEN),),
    ),
    # stale_task_scoped — category-agnostic modulo L2_AUTO_CLOSE_DENY_CATEGORIES /
    # _ROLES, and authorised only by the task store reading the task of every
    # record the close archives done or cancelled
    # (plans/review-all-s2-typed-escalation-record-facts-prd.md D10, sitting ruling
    # S2-1; task 9765). The close text, a re-scoped / re-dispatched citation and
    # resolve_issue's cited_task_id are audit annotations: none authorises it.
    # Still open, deliberately: it gates categories with a denylist while the
    # harness moot sweep (orchestrator/src/orchestrator/escalation_moot_sweep.py::MootSweep)
    # gates with an allowlist (the 2026-08-12 operator ruling scoped that out of task 4192).
    PolicyRow(
        'stale_task_scoped', _ANY_RECORD, _actions(_A.CLOSE_ONLY), (),
        corroborate=subject_task_terminal, corroborated_fact=SUBJECT_TASK_TERMINAL_FACT,
    ),
    # Item 6's carve-out half and item 7: the PRD's "applies a named ruling"
    # key. A ruling citation lives in the resolution text, so it is evidence
    # on a match-anything row rather than a record match.
    PolicyRow(
        'applies_named_ruling', _ANY_RECORD, _actions(_A.CLOSE_ONLY, _A.RESUME),
        (
            _any_of(r'\b(?:Leo|ruled|ruling)\b[^\n]*\b20\d{2}-\d{2}-\d{2}\b'),
            _any_of(_ESC_ID, r'x_ruling'),
        ),
    ),
)

# New delegations (PRD §3 decision 7): start shadow, flip live per class at the
# η gate.
_NEW_DELEGATION_ROWS: tuple[PolicyRow, ...] = (
    # Class 5.
    PolicyRow(
        'curator_cause_cleared',
        _categories(
            _C.CURATOR_FAILURE, _C.CURATOR_CONSECUTIVE_DEGRADED, _C.CURATOR_ZERO_OUTPUT_HANG,
            _C.TICKET_FAILURE, _C.MCP_MARKUP_RESIDUE,
        ),
        _actions(_A.CLOSE_ONLY),
        (
            _any_of(r'get_curator_state', r'\bprobe\b'),
            _any_of(r'\bcleared\b', r'\brecovered\b', r'false positive'),
        ),
    ),
    # Class 1a's false-positive arm.
    PolicyRow(
        'completion_claim_false_positive', _categories(_C.UNVERIFIED_COMPLETION_CLAIM),
        _actions(_A.CLOSE_ONLY),
        (
            _any_of(r'status\s*[=:]\s*\w+'), _any_of(r'false positive'),
            _any_of(r'not an assertion', r'imperative'),
        ),
    ),
    # Detector-close confirmation.
    PolicyRow(
        'detector_stood_down',
        PolicyMatch(agent_role=_role(
            'orchestrator-recovery-veto-streak',
            'orchestrator-verify-host-monitor',
            'orchestrator-zero-progress-requeue',
        )),
        _actions(_A.CLOSE_ONLY),
        (_any_of(r'stood down', r'alarm (?:has )?cleared'), _any_of(_ESC_ID)),
    ),
    PolicyRow(
        'dead_letter_replayed', _categories(_C.DURABLE_WRITE_DEAD_LETTER),
        _actions(_A.REPLAY_DEAD_LETTERS, _A.CLOSE_ONLY),
        (_any_of(r'replay_dead_letters'), _any_of(r'replayed\s*[=:]\s*\d+')),
    ),
    # Quarantine re-probe.
    PolicyRow(
        'verify_host_reprobed', _categories(_C.VERIFY_HOST_UNREACHABLE),
        _actions(_A.REPROBE_QUARANTINE, _A.CLOSE_ONLY),
        (_any_of(r'\bprobe\b'), _any_of(r'\breachable\b', r'\brc\s*=\s*0\b')),
    ),
    # B3.
    PolicyRow(
        'b3_low_risk_unblock', _categories(_C.TASK_FAILURE, _C.REVIEW_ISSUES),
        _actions(_A.B3_APPLY, _A.RESUME, _A.CLOSE_ONLY),
        (_any_of(r'b3_gate'), _any_of(r'request_id\s*[=:]\s*\S+')),
        file_writing=True,
    ),
    # Red main (PRD §3 decision 6). File-writing because recover_main moves the
    # main checkout, which must be clean.
    PolicyRow(
        'red_main_recovery', _categories(_C.PREEXISTING_MAIN_BREAK),
        _actions(_A.RECOVER_MAIN, _A.CLOSE_ONLY),
        (
            _any_of(r'\bgate\b'), _any_of(r'\bsweep\b', r're-run'),
            _any_of(r'recover_main'), _any_of(_SHA),
        ),
        file_writing=True,
    ),
)

# Recon self-clears (PRD §3 decision 10): the only row the shared
# reconciliation queue serves.
_RECON_ROWS: tuple[PolicyRow, ...] = (
    PolicyRow(
        'recon_run_self_cleared', _categories(_C.RECON_STALE_RUN), _actions(_A.CLOSE_ONLY),
        (_any_of(r'(?:later|subsequent) run'), _any_of(r'run[_ -]?id\s*[=:]\s*\S+')),
        queue_kind='reconciliation',
    ),
)

# The four first-tranche classes the ratified skeleton shadowed before this
# table existed; their slugs are frozen by the shadow-stamp archive.
# design_concern_semantic_collision is executor-unreachable, because
# design_concern is a deny category; only the interactive arm measures it.
_LEGACY_FIRST_TRANCHE_ROWS: tuple[PolicyRow, ...] = (
    PolicyRow(
        'risk_identified_branch_behind_main', _categories(_C.RISK_IDENTIFIED),
        _actions(_A.FILE_TASK, _A.CLOSE_ONLY),
        (_any_of(*_ANCESTOR, r'behind main'),),
    ),
    PolicyRow(
        'risk_identified_recovery_veto_streak',
        PolicyMatch(
            categories=frozenset({_C.RISK_IDENTIFIED}),
            agent_role=_role('orchestrator-recovery-veto-streak'),
        ),
        _actions(_A.CLOSE_ONLY),
        (_any_of(r'4541', r'veto[- ]streak'),),
    ),
    PolicyRow(
        'design_concern_semantic_collision', _categories(_C.DESIGN_CONCERN),
        _actions(_A.UPDATE_TASK_AMENDMENT, _A.CLOSE_ONLY),
        (_any_of(r'collision', r'reconcil'),),
    ),
    PolicyRow(
        'infra_issue_transient_self_cleared', _categories(_C.INFRA_ISSUE),
        _actions(_A.CLOSE_ONLY), (_any_of(_PROBE_TOKEN),),
    ),
)

POLICY_TABLE: tuple[PolicyRow, ...] = (
    _MOVED_ROWS + _NEW_DELEGATION_ROWS + _RECON_ROWS + _LEGACY_FIRST_TRANCHE_ROWS
)


def _index_by_class(rows: Iterable[PolicyRow]) -> Mapping[str, PolicyRow]:
    by_class: dict[str, PolicyRow] = {}
    for row in rows:
        if row.policy_class in by_class:
            raise ValueError(f'duplicate policy_class {row.policy_class!r} in POLICY_TABLE')
        by_class[row.policy_class] = row
    return MappingProxyType(by_class)


_ROWS_BY_CLASS: Mapping[str, PolicyRow] = _index_by_class(POLICY_TABLE)


def policy_row(policy_class: str) -> PolicyRow | None:
    """The table row named *policy_class*, or ``None`` when there is none."""
    return _ROWS_BY_CLASS.get(policy_class)


# The task-2630 carve-out classes, ordered MOST-SPECIFIC-FIRST: a record can
# satisfy more than one row's match (an infra_issue filed by
# orchestrator-main-sweep satisfies both superseded_main_sweep's and
# self_cleared_infra's) — first-match-wins picks the sharpest attribution when
# its stricter evidence is present, falling back to the more general class
# otherwise.
L2_AUTO_CLOSE_ALLOWLIST: tuple[PolicyRow, ...] = tuple(
    _ROWS_BY_CLASS[slug]
    for slug in ('superseded_main_sweep', 'self_cleared_infra', 'stale_task_scoped')
)


def l2_auto_close_class(
    *,
    identity: str | None,
    action: str,
    record: Escalation,
    candidates: Sequence[Escalation],
    resolution: str | None,
    task_status: TaskStatusLookup,
) -> str | None:
    """Return the allowlisted auto-close class name matched by this close of *record*, or ``None``.

    Re-gates on ``identity``/``action`` and the record's level even though
    ``escalation/src/escalation/ladder_gates.py::capability_ceiling`` only consults this
    function when the ceiling would deny: a header-less human connection
    (``identity is None``) or any identity/level/action combination outside
    the narrow watcher/L2/close_only triple returns ``None`` immediately, so
    such callers are unaffected byte-for-byte by this carve-out.

    The denylist (``L2_AUTO_CLOSE_DENY_CATEGORIES`` / ``L2_AUTO_CLOSE_DENY_ROLES``)
    is applied BEFORE the allowlist, so a born-at-L2 human gate is never
    auto-closable even when a class predicate would otherwise match (e.g. an
    ``orchestrator-deterministic``-filed ``infra_issue`` is blocked by the
    role denylist despite matching ``self_cleared_infra``'s category), and
    the task store is never read for it. A row is admitted when it matches the
    record, its evidence is present in *resolution*, and
    :func:`corroboration_refusal` finds its predicate holding over *record* and
    the pending cascade *candidates* (read through *task_status*). The rows'
    ``queue_kind`` is ignored here, exactly as before the table existed.

    Returns the matched row's ``policy_class`` (for the caller's audit trail /
    rotation-digest line) or ``None`` when no class matches — the caller
    (``ladder_gates.py::capability_ceiling``) treats ``None`` as "stay forbidden".
    """
    if identity != WATCHER_AUTO_IDENTITY or record.level != 2 or action != L2_AUTO_CLOSE_ACTION:
        return None
    category, agent_role = record.category, record.agent_role
    if category in L2_AUTO_CLOSE_DENY_CATEGORIES or agent_role in L2_AUTO_CLOSE_DENY_ROLES:
        return None
    text = resolution or ''
    for row in L2_AUTO_CLOSE_ALLOWLIST:
        if (
            row.match.matches(category, agent_role)
            and row.evidence_present(text)
            and corroboration_refusal(row, record, candidates, task_status) is None
        ):
            return row.policy_class
    return None


# ---------------------------------------------------------------------------
# Executor and coordinator gates over POLICY_TABLE (task 8422; PRD §5.1).
# ---------------------------------------------------------------------------


class RefusalCode(StrEnum):
    """Why an executor act or claim was refused."""

    DENIED_RECORD = 'denied_record'
    NO_FRESH_CLAIM = 'no_fresh_claim'
    UNKNOWN_CLASS = 'unknown_class'
    ROW_MISMATCH = 'row_mismatch'
    ACTION_NOT_ALLOWED = 'action_not_allowed'
    CLASS_NOT_LIVE = 'class_not_live'
    EVIDENCE_MISSING = 'evidence_missing'
    CLASS_OFF = 'class_off'
    ALREADY_CLAIMED = 'already_claimed'
    PROJECT_ROOT_DIRTY = 'project_root_dirty'
    NOT_CORROBORATED = 'not_corroborated'
    CORROBORATION_UNAVAILABLE = 'corroboration_unavailable'


@dataclass(frozen=True)
class PolicyRefusal:
    code: RefusalCode
    detail: str


def corroboration_refusal(
    row: PolicyRow,
    record: Escalation,
    candidates: Sequence[Escalation],
    task_status: TaskStatusLookup,
    *,
    budget_s: float = CORROBORATION_BUDGET_S,
) -> PolicyRefusal | None:
    """Why *row*'s corroborate predicate does not hold for a close of *record*, or ``None``.

    The one enforcement of a row's task-store fact; both closing doors call it
    (:func:`l2_auto_close_class`, :func:`executor_refusal`). A row with no predicate is
    never refused. The predicate is applied to *record*, then to every other pending
    cascade candidate, since the close archives them all; *record* is always judged, so
    a cascade with no pending candidates is never corroborated vacuously. Each task is
    read once, no read starts once *budget_s* is spent, and the first failure answers.
    A predicate that raises (no lookup wired, a timeout, a spent budget, a call off a
    worker thread, a bug in the predicate) is CORROBORATION_UNAVAILABLE, logged at
    WARNING since it can be systemic; one that does not hold is NOT_CORROBORATED,
    naming the row's ``corroborated_fact`` and what the predicate read.
    """
    predicate = row.corroborate
    if predicate is None:
        return None
    budgeted = within_budget(task_status, budget_s=budget_s)
    cache: dict[str, str | None] = {}
    asked: list[tuple[str, str | None]] = []

    def read_once(task_id: str) -> str | None:
        if task_id not in cache:
            cache[task_id] = budgeted(task_id)
        asked.append((task_id, cache[task_id]))
        return cache[task_id]

    for subject in (record, *(c for c in candidates if c.id != record.id)):
        first_read = len(asked)
        try:
            holds = predicate(subject, read_once)
        except Exception as exc:
            logger.warning(
                'corroboration unavailable: %r could not corroborate %s (task %r): %s: %s',
                row.policy_class, subject.id, subject.task_id, type(exc).__name__, exc,
                exc_info=True,
            )
            return PolicyRefusal(
                RefusalCode.CORROBORATION_UNAVAILABLE,
                f'{row.policy_class!r} could not corroborate {subject.id} '
                f'(task {subject.task_id!r}): {type(exc).__name__}: {exc}',
            )
        if not holds:
            return PolicyRefusal(
                RefusalCode.NOT_CORROBORATED,
                f'{row.policy_class!r} is not corroborated for {subject.id}: it needs '
                f'{row.corroborated_fact}; the task store read {dict(asked[first_read:])!r}',
            )
    return None


def _claim_is_fresh(record: Escalation, now: datetime) -> bool:
    """True iff the executor claimed *record* less than CLAIM_TTL before *now*.

    An unparsable ``claimed_at`` is never fresh: the executor is refused and
    the human is not blocked, which is the safe reading on both sides.
    """
    if record.claimed_by != EXECUTOR_IDENTITY or record.claimed_at is None:
        return False
    try:
        age = now - datetime.fromisoformat(record.claimed_at)
    except (TypeError, ValueError):
        return False
    return timedelta(0) <= age < CLAIM_TTL


def _switch_of(row: PolicyRow, state: Mapping[str, ClassSwitch]) -> ClassSwitch:
    """*row*'s switch on a queue whose class states are *state*; a class absent from it is at its initial state."""
    return state.get(row.policy_class, row.initial_state)


def _denied(record: Escalation) -> PolicyRefusal | None:
    if record.category in L2_AUTO_CLOSE_DENY_CATEGORIES:
        return PolicyRefusal(
            RefusalCode.DENIED_RECORD,
            f'category {record.category!r} is on the executor deny list',
        )
    if record.agent_role in EXECUTOR_DENY_ROLES:
        return PolicyRefusal(
            RefusalCode.DENIED_RECORD,
            f'agent_role {record.agent_role!r} is on the executor deny list',
        )
    return None


def _row_or_refusal(
    record: Escalation, policy_class: str | None, queue_kind: QueueKind,
) -> PolicyRow | PolicyRefusal:
    row = None if policy_class is None else policy_row(policy_class)
    if row is None:
        return PolicyRefusal(RefusalCode.UNKNOWN_CLASS, f'no policy row named {policy_class!r}')
    if row.queue_kind != queue_kind:
        return PolicyRefusal(
            RefusalCode.ROW_MISMATCH,
            f'{row.policy_class!r} serves {row.queue_kind!r} queues, not {queue_kind!r}',
        )
    if not row.match.matches(record.category, record.agent_role):
        return PolicyRefusal(
            RefusalCode.ROW_MISMATCH,
            f'{row.policy_class!r} does not cover category {record.category!r} '
            f'with agent_role {record.agent_role!r}',
        )
    return row


def executor_refusal(
    record: Escalation,
    action: str,
    resolution: str | None,
    state: Mapping[str, ClassSwitch],
    *,
    now: datetime,
    queue_kind: QueueKind,
    candidates: Sequence[Escalation],
    task_status: TaskStatusLookup,
) -> PolicyRefusal | None:
    """Why the executor may not resolve *record* with *action*, or ``None``.

    Checked in PRD §5.1 order: deny lists, a fresh executor claim, the claimed
    row's match and queue kind, the row's actions, the class being live on
    this queue (*state*; a class absent from it is at its row's initial
    state), every evidence pattern present in *resolution*, and last the row's
    corroborate predicate over *record* and the pending cascade *candidates*
    (:func:`corroboration_refusal`, read through *task_status*).
    """
    if (denied := _denied(record)) is not None:
        return denied
    if not _claim_is_fresh(record, now):
        return PolicyRefusal(
            RefusalCode.NO_FRESH_CLAIM,
            f'no executor claim younger than {CLAIM_TTL}: '
            f'claimed_by={record.claimed_by!r}, claimed_at={record.claimed_at!r}',
        )
    row = _row_or_refusal(record, record.policy_class, queue_kind)
    if isinstance(row, PolicyRefusal):
        return row
    if action not in row.actions:
        return PolicyRefusal(
            RefusalCode.ACTION_NOT_ALLOWED,
            f'{row.policy_class!r} does not allow {action!r}; '
            f'it allows {sorted(map(str, row.actions))}',
        )
    switch = _switch_of(row, state)
    if switch != ClassSwitch.LIVE:
        return PolicyRefusal(
            RefusalCode.CLASS_NOT_LIVE, f'{row.policy_class!r} is {switch}, not live',
        )
    if missing := row.missing_evidence(resolution or ''):
        return PolicyRefusal(
            RefusalCode.EVIDENCE_MISSING,
            f'{row.policy_class!r} resolution lacks required evidence: ' + '; '.join(missing),
        )
    return corroboration_refusal(row, record, candidates, task_status)


def executor_policy_class(
    record: Escalation,
    action: str,
    resolution: str | None,
    state: Mapping[str, ClassSwitch],
    *,
    now: datetime,
    queue_kind: QueueKind,
    candidates: Sequence[Escalation],
    task_status: TaskStatusLookup,
) -> str | None:
    """The class the executor acts under, or ``None`` meaning level_forbidden (PRD §5.1)."""
    refusal = executor_refusal(
        record, action, resolution, state, now=now, queue_kind=queue_kind,
        candidates=candidates, task_status=task_status,
    )
    return record.policy_class if refusal is None else None


def claim_refusal(
    record: Escalation,
    policy_class: str,
    state: Mapping[str, ClassSwitch],
    *,
    now: datetime,
    clean: bool,
    queue_kind: QueueKind,
) -> PolicyRefusal | None:
    """Why the executor may not claim *record* as *policy_class*, or ``None``.

    A shadow class is claimable, so the executor can act out its shadow
    measurement. *clean* is the executor's report that ``project_root`` has
    no uncommitted changes; a file-writing class needs it (PRD §3 decision 5).
    """
    if (denied := _denied(record)) is not None:
        return denied
    row = _row_or_refusal(record, policy_class, queue_kind)
    if isinstance(row, PolicyRefusal):
        return row
    if _switch_of(row, state) == ClassSwitch.OFF:
        return PolicyRefusal(RefusalCode.CLASS_OFF, f'{row.policy_class!r} is off on this queue')
    if _claim_is_fresh(record, now):
        return PolicyRefusal(
            RefusalCode.ALREADY_CLAIMED,
            f'already claimed as {record.policy_class!r} at {record.claimed_at}',
        )
    if row.file_writing and not clean:
        return PolicyRefusal(
            RefusalCode.PROJECT_ROOT_DIRTY,
            f'{row.policy_class!r} writes files and needs clean=True',
        )
    return None


def coordinator_denied(record: Escalation, state: Mapping[str, ClassSwitch], *, now: datetime) -> bool:
    """True iff *record* carries a fresh executor claim on a class *state* holds live.

    A claim on a shadow or off class leaves the coordinator free: the executor
    cannot close under it, and ``shadow_ruling.agreement_report`` scores the human
    close (``plans/decision-stream-prd.md`` §5.1).
    """
    if not _claim_is_fresh(record, now) or record.policy_class is None:
        return False
    row = policy_row(record.policy_class)
    return row is not None and _switch_of(row, state) == ClassSwitch.LIVE


def release_refusal(record: Escalation, *, now: datetime) -> PolicyRefusal | None:
    """Why the executor may not release the claim on *record*, or ``None``.

    Only a fresh executor claim is releasable. An expired claim is already void
    for both gates, so there is nothing to release.
    """
    if _claim_is_fresh(record, now):
        return None
    return PolicyRefusal(
        RefusalCode.NO_FRESH_CLAIM,
        f'no executor claim younger than {CLAIM_TTL} to release: '
        f'claimed_by={record.claimed_by!r}, claimed_at={record.claimed_at!r}',
    )


# The only moves a class switch may make (PRD §5.1): off -> shadow -> live ->
# shadow. No writer moves a class to off.
CLASS_SWITCH_TRANSITIONS: frozenset[tuple[ClassSwitch, ClassSwitch]] = frozenset({
    (ClassSwitch.OFF, ClassSwitch.SHADOW),
    (ClassSwitch.SHADOW, ClassSwitch.LIVE),
    (ClassSwitch.LIVE, ClassSwitch.SHADOW),
})


class IllegalClassTransition(ValueError):
    """A class switch move outside :data:`CLASS_SWITCH_TRANSITIONS`."""


def check_class_transition(policy_class: str, current: ClassSwitch, target: ClassSwitch) -> None:
    if (current, target) not in CLASS_SWITCH_TRANSITIONS:
        raise IllegalClassTransition(
            f'policy class {policy_class!r} cannot move {current} -> {target}'
        )


def storm_escape_target(current: ClassSwitch, closes: int, cap: int) -> ClassSwitch | None:
    """SHADOW when a live class closed more than *cap* records in one rotation, else ``None``."""
    if current == ClassSwitch.LIVE and closes > cap:
        return ClassSwitch.SHADOW
    return None


# The audit flip rule (PRD §3 decision 8): below AUDIT_RATE_MIN_N audited
# closes any wrong one drops a live class; from there on, a wrong rate above
# the ceiling does.
AUDIT_RATE_MIN_N = 20
AUDIT_WRONG_RATE_CEILING = 0.05


def audit_escape_target(current: ClassSwitch, audited: int, wrong: int) -> ClassSwitch | None:
    """SHADOW when a live class's audited closes of one queue run wrong, else ``None``."""
    if not 0 <= wrong <= audited:
        raise ValueError(
            f'audit counts must satisfy 0 <= wrong <= audited; got audited={audited}, wrong={wrong}'
        )
    if current != ClassSwitch.LIVE:
        return None
    if audited < AUDIT_RATE_MIN_N:
        return ClassSwitch.SHADOW if wrong >= 1 else None
    return ClassSwitch.SHADOW if wrong / audited > AUDIT_WRONG_RATE_CEILING else None
