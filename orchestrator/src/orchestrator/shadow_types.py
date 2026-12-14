"""The closed column vocabularies of a shadow-eval cell (plans/live-shadow-eval-prd.md C1).

Each member IS the value stored in its ``shadow_cells`` TEXT column and is
read back with ``Enum(raw)``. Stdlib-only, so ``run_store``, ``config`` and
``orchestrator.evals`` all import it downward.
"""

from __future__ import annotations

from enum import StrEnum

__all__ = [
    'CostBasis',
    'PlanSource',
    'ReferenceKind',
    'ShadowCellState',
    'ShadowShape',
    'ShadowStormCause',
    'ShadowSubject',
    'StewardAction',
]


class ShadowShape(StrEnum):
    """The closed vocabulary of shadow-cell shapes (C1, ``shadow_cells.shape``).

    A ``StrEnum`` rather than a bare ``str`` parameter: the vocabulary is
    closed, so a member IS the value stored in the TEXT column and read back
    with ``ShadowShape(raw)``, while the plan rule below lives beside the
    vocabulary it constrains instead of being re-derived at each call site.

    The vocabulary lives here so run_store, config and evals all import it downward.
    """

    IMPLEMENTER = 'implementer'
    ARCHITECT = 'architect'
    ARCHITECT_CONSEQUENCE = 'architect-consequence'
    END_TO_END = 'end-to-end'
    STEWARD = 'steward'

    @property
    def subject(self) -> ShadowSubject:
        """What a cell of this shape shadows: a workflow phase, or one production L0."""
        return ShadowSubject.L0 if self is ShadowShape.STEWARD else ShadowSubject.PHASE

    @property
    def requires_plan(self) -> bool:
        """Whether a cell of this shape must be built with a plan.

        Tracks C1's ``plan_source`` column: ``'production'`` for
        ``implementer`` (the cell runs production's own accepted plan),
        ``'candidate'`` for ``architect-consequence`` (consequence leg 2, the
        incumbent implementer run over the candidate architect's plan), and
        NULL for the two shapes whose architect is live — ``architect`` (the
        leg-1 architect cell) and ``end-to-end`` — neither of whose runners
        reads a plan at all.

        Plan presence is therefore a total function of shape, which is what
        lets ``build_live_fixture`` refuse in both directions rather than
        letting a stray plan be silently ignored.
        """
        return self in (ShadowShape.IMPLEMENTER, ShadowShape.ARCHITECT_CONSEQUENCE)


class CostBasis(StrEnum):
    """How an arm is billed: the closed cost-basis vocabulary of live-shadow PRD decision 16."""

    METERED = 'metered'
    SUBSCRIPTION = 'subscription'

    @property
    def imputes_dollars(self) -> bool:
        """Whether cost_usd is a list price modelled onto credits, not measured (PRD decision 16)."""
        return self is CostBasis.SUBSCRIPTION


class ShadowCellState(StrEnum):
    """C1's cell lifecycle, in order (``shadow_cells.state``)."""

    SAMPLED = 'sampled'
    OPENED = 'opened'
    RUNNING = 'running'
    AWAITING_REFERENCE = 'awaiting_reference'
    SETTLED = 'settled'
    CAP_EXCLUDED = 'cap_excluded'
    EXPIRED = 'expired'
    FAILED = 'failed'

    @property
    def is_terminal(self) -> bool:
        return self in _TERMINAL_STATES

    @property
    def requires_reason(self) -> bool:
        """A cell that ended without settling must say why (C1)."""
        return self.is_terminal and self is not ShadowCellState.SETTLED

    def may_become(self, target: ShadowCellState) -> bool:
        """Whether a cell in this state may transition to *target*.

        The table only moves forward through the declaration order, so a cell
        can never revisit a state, and a terminal state has no successor.
        """
        return target in _SUCCESSORS[self]

    @property
    def held_by_run(self) -> bool:
        """The states a live coordinator run owns, so its exit writes the successor."""
        return self in _HELD_BY_RUN_STATES

    @property
    def stamps_settled_at(self) -> bool:
        """The states whose entry writes ``settled_at``: the cell is closed for scoring."""
        return self in _SETTLED_AT_STATES

    @property
    def stamps_run_ended_at(self) -> bool:
        """The states whose entry writes ``run_ended_at``: a held state leaves into them."""
        return self in _RUN_ENDED_AT_STATES


_TERMINAL_STATES = frozenset({
    ShadowCellState.SETTLED,
    ShadowCellState.CAP_EXCLUDED,
    ShadowCellState.EXPIRED,
    ShadowCellState.FAILED,
})

_SUCCESSORS: dict[ShadowCellState, frozenset[ShadowCellState]] = {
    ShadowCellState.SAMPLED: frozenset({ShadowCellState.OPENED, ShadowCellState.FAILED}),
    ShadowCellState.OPENED: frozenset({ShadowCellState.RUNNING, ShadowCellState.FAILED}),
    ShadowCellState.RUNNING: frozenset({
        ShadowCellState.AWAITING_REFERENCE,
        ShadowCellState.CAP_EXCLUDED,
        ShadowCellState.FAILED,
    }),
    ShadowCellState.AWAITING_REFERENCE: frozenset({
        ShadowCellState.SETTLED,
        ShadowCellState.EXPIRED,
    }),
    **{state: frozenset() for state in _TERMINAL_STATES},
}

_HELD_BY_RUN_STATES = frozenset({
    ShadowCellState.SAMPLED,
    ShadowCellState.OPENED,
    ShadowCellState.RUNNING,
})

_SETTLED_AT_STATES = frozenset({ShadowCellState.SETTLED, ShadowCellState.EXPIRED})

_RUN_ENDED_AT_STATES = frozenset(
    target
    for held in _HELD_BY_RUN_STATES
    for target in _SUCCESSORS[held]
    if target not in _HELD_BY_RUN_STATES
)


class StewardAction(StrEnum):
    """What a steward did with one L0, the axis a steward pair is compared on."""

    RESOLVE = 'resolve'
    DISMISS = 'dismiss'
    ESCALATE = 'escalate'
    NONE = 'none'


class ReferenceKind(StrEnum):
    """What production outcome a cell is scored against (``shadow_cells.reference_kind``).

    A phase cell settles against production's landing (or its absence); a
    steward cell settles against what production's steward did with the L0.
    """

    LANDED = 'landed'
    NONE = 'none'
    L0_RESOLVED = 'l0_resolved'
    L0_DISMISSED = 'l0_dismissed'
    L0_ESCALATED = 'l0_escalated'
    L0_ABANDONED = 'l0_abandoned'

    @property
    def carries_sha(self) -> bool:
        """Whether a reference of this kind names the commit it was scored against."""
        return self is ReferenceKind.LANDED

    @property
    def steward_action(self) -> StewardAction | None:
        """Production's steward action for an l0 kind; None for a phase kind."""
        return _STEWARD_ACTIONS.get(self)


_STEWARD_ACTIONS: dict[ReferenceKind, StewardAction] = {
    ReferenceKind.L0_RESOLVED: StewardAction.RESOLVE,
    ReferenceKind.L0_DISMISSED: StewardAction.DISMISS,
    ReferenceKind.L0_ESCALATED: StewardAction.ESCALATE,
    ReferenceKind.L0_ABANDONED: StewardAction.NONE,
}


class ShadowSubject(StrEnum):
    """What a shadow cell shadows: the axis every steward-specific behaviour reads.

    A PHASE cell re-runs a workflow phase and settles on production's landing;
    an L0 cell re-handles one production escalation and settles on what
    production's steward concluded.
    """

    PHASE = 'phase'
    L0 = 'l0'

    @property
    def reference_kinds(self) -> frozenset[ReferenceKind]:
        """The reference kinds a cell of this subject may settle against."""
        if self is ShadowSubject.L0:
            return frozenset(_STEWARD_ACTIONS)
        return frozenset({ReferenceKind.LANDED, ReferenceKind.NONE})

    @property
    def cost_ratio_guarded(self) -> bool:
        """Whether this subject's spend feeds the shadow/production cost-ratio storm guard."""
        return self is ShadowSubject.PHASE


class PlanSource(StrEnum):
    """Whose plan a plan-consuming cell executed (``shadow_cells.plan_source``)."""

    PRODUCTION = 'production'
    CANDIDATE = 'candidate'


class ShadowStormCause(StrEnum):
    """Which storm guard paused shadow evaluation (C2 storm escape, ``shadow_storm.cause``)."""

    DAILY_BUDGET = 'daily_budget'
    FAILURE_STREAK = 'failure_streak'
    COST_RATIO = 'cost_ratio'
    COST_UNREADABLE = 'cost_unreadable'
