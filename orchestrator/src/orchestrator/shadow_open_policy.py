"""Which phase moves open which shadow shapes, and whether a block of cells opens.

The pure open policy of the live shadow eval: deterministic sampling, the
host-load verdict, a candidate's credentials (a codex candidate's being the
ChatGPT login, read by the caller) and cost basis, the phase triggers, and
two ordered gate walks. Its one read of the world is an agy candidate's
credential check, delegated to ``agents/agy_backend.py::agy_signin_present``.
The block walk over a ``BlockInputs``
snapshot decides once whether a sampled task's block opens, for every arm;
the arm walk over one ``ArmInputs`` per candidate then drops only the arm
whose own facts refuse it. The coordinator
(``shadow_eval.py::ShadowCoordinator``) gathers the snapshots and records the
decisions. Design: plans/live-shadow-eval-prd.md C2.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol

from shared.backends import Backend
from shared.psi import PsiSample
from shared.task_statuses import TaskStatus

from orchestrator.agents.agy_backend import agy_signin_present
from orchestrator.config import PsiAdmissionConfig, ShadowEvalConfig
from orchestrator.evals.configs import CANDIDATE_ENDPOINT_PRICES, EvalConfig
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.shadow_chatgpt_login import needs_chatgpt_login
from orchestrator.event_store import ShadowSkipReason
from orchestrator.shadow_types import CostBasis, ShadowShape
from orchestrator.workflow_types import STATE_TO_STATUS, WorkflowState

__all__ = [
    'ARM_SKIP_REASONS',
    'SHAPE_TRIGGERS',
    'ArmInputs',
    'BlockInputs',
    'HostVerdict',
    'OpenDecision',
    'ReopenInputs',
    'budget_exhausted',
    'candidate_has_credentials',
    'cost_basis_of',
    'decide_arm',
    'decide_block',
    'decide_reopen',
    'enabled_shapes_opened',
    'host_verdict',
    'phase_edges',
    'sample_point',
    'sampled_in',
    'shape_admits',
    'shape_enabled',
    'shape_refused',
    'shapes_triggered_by',
]


# --------------------------------------------------------------------------- #
# Sampling: one deterministic draw per task (PRD decision 8)                   #
# --------------------------------------------------------------------------- #


def sample_point(task_id: str, seed: int) -> float:
    """The task's one fixed point in ``[0, 1)``: one draw per task.

    The same in every process and on every re-dispatch of the task, so a
    sampled task runs every candidate of each triggered shape. sha256 rather
    than ``hash()``, which is salted per process, so both projects'
    coordinators cut the same set.
    """
    canonical = json.dumps([task_id, seed], separators=(',', ':'))
    digest = hashlib.sha256(canonical.encode()).digest()
    return int.from_bytes(digest[:8], 'big') / 2**64


def sampled_in(point: float, rate: float) -> bool:
    """Threshold sampling: raising *rate* only ever adds cells to the cut."""
    return point < rate


# --------------------------------------------------------------------------- #
# Host load, credentials and cost basis                                        #
# --------------------------------------------------------------------------- #


class HostVerdict(StrEnum):
    """What the host-load gate read; ``unreadable`` is the explicit fail-open arm."""

    CLEAR = 'clear'
    SATURATED = 'saturated'
    UNREADABLE = 'unreadable'


def host_verdict(sample: PsiSample, cfg: PsiAdmissionConfig) -> HostVerdict:
    """Mirror ``scheduler.py::Scheduler._phase_psi_gate`` for an optional cell.

    A disabled gate is clear; an unreadable sample never holds but is named,
    so a cell opened blind is told apart from one opened on a calm host. No
    in-flight floor applies: a cell is optional work.
    """
    if not cfg.enabled:
        return HostVerdict.CLEAR
    if not sample.read_ok:
        return HostVerdict.UNREADABLE
    if sample.saturated(cfg):
        return HostVerdict.SATURATED
    return HostVerdict.CLEAR


_CREDENTIAL_ENV_KEYS = ('ANTHROPIC_AUTH_TOKEN', 'ANTHROPIC_API_KEY')


def candidate_has_credentials(config: EvalConfig, *, chatgpt_login: bool) -> bool:
    """False when the candidate's credential is missing.

    A 'gemini' (Antigravity CLI) candidate signs in from the operator's
    provisioned token file, not an env key, so it has credentials only when
    ``agents/agy_backend.py::agy_signin_present`` finds that file. A codex
    candidate needs the ChatGPT login, so it lacks credentials when
    *chatgpt_login* is False. Every candidate also lacks credentials when it
    names a credential key whose value is blank.
    """
    if config.backend == Backend.GEMINI:
        return agy_signin_present(os.environ)
    if needs_chatgpt_login(config) and not chatgpt_login:
        return False
    return not any(
        key in config.env_overrides and not config.env_overrides[key].strip()
        for key in _CREDENTIAL_ENV_KEYS
    )


def cost_basis_of(config: EvalConfig) -> CostBasis:
    price = CANDIDATE_ENDPOINT_PRICES.get(config.model)
    return CostBasis.METERED if price is None else price.cost_basis


# --------------------------------------------------------------------------- #
# Triggers and the open decision                                               #
# --------------------------------------------------------------------------- #

# The consequence leg 2 is never phase-triggered: it opens from leg 1's run.
SHAPE_TRIGGERS: Mapping[tuple[WorkflowState, bool], frozenset[ShadowShape]] = MappingProxyType({
    (WorkflowState.PLAN, True): frozenset({ShadowShape.ARCHITECT, ShadowShape.END_TO_END}),
    (WorkflowState.PLAN, False): frozenset({ShadowShape.IMPLEMENTER}),
})


def shapes_triggered_by(phase: WorkflowState, entering: bool) -> frozenset[ShadowShape]:
    return SHAPE_TRIGGERS.get((phase, entering), frozenset())


# A move out of these exits no phase, as the workflow's phase_exit emit rule has it.
_NEVER_EXITED = frozenset({WorkflowState.DONE, WorkflowState.BLOCKED})


def phase_edges(
    prev: WorkflowState, new: WorkflowState,
) -> tuple[tuple[WorkflowState, bool], ...]:
    """The ``(phase, entering)`` edges of one raw workflow move.

    The new phase is always entered. *prev* is exited, which means completed,
    only when the workflow moved on to work: a self-move re-enters a phase and
    ends nothing (the task-start PLAN -> PLAN), and leaving for a stop (BLOCKED,
    CANCELLED, ESCALATED, DONE) completes nothing.
    """
    entered = ((new, True),)
    moved_on_to_work = prev is not new and STATE_TO_STATUS[new] is TaskStatus.IN_PROGRESS
    if not moved_on_to_work or prev in _NEVER_EXITED:
        return entered
    return ((prev, False), *entered)


def shape_enabled(shape: ShadowShape, enabled_shapes: frozenset[ShadowShape]) -> bool:
    """Whether *shape* is on; the architect cell is also consequence leg 1."""
    if shape is ShadowShape.ARCHITECT:
        return bool(enabled_shapes & {ShadowShape.ARCHITECT, ShadowShape.ARCHITECT_CONSEQUENCE})
    return shape in enabled_shapes


def enabled_shapes_opened(
    config: ShadowEvalConfig, phase: WorkflowState, entering: bool,
) -> tuple[ShadowShape, ...]:
    """The enabled shapes an edge opens under *config*, in ShadowShape order; none while shadow eval is off."""
    if not config.enabled:
        return ()
    enabled = frozenset(config.shapes)
    triggered = shapes_triggered_by(phase, entering)
    return tuple(shape for shape in ShadowShape if shape in triggered and shape_enabled(shape, enabled))


# The candidate roles each shape measures; leg 2's implementer is the
# incumbent. An end-to-end cell confirms survivors of either screen.
_ADMITTED_ROLES: Mapping[ShadowShape, frozenset[RoleUnderTest]] = MappingProxyType({
    ShadowShape.IMPLEMENTER: frozenset({RoleUnderTest.IMPLEMENTER}),
    ShadowShape.ARCHITECT: frozenset({RoleUnderTest.ARCHITECT}),
    ShadowShape.ARCHITECT_CONSEQUENCE: frozenset({RoleUnderTest.ARCHITECT}),
    ShadowShape.END_TO_END: frozenset({RoleUnderTest.IMPLEMENTER, RoleUnderTest.ARCHITECT}),
    ShadowShape.STEWARD: frozenset({RoleUnderTest.STEWARD}),
})


def shape_admits(shape: ShadowShape, role: RoleUnderTest) -> bool:
    """Whether a candidate of *role* is measured by a *shape* cell."""
    return role in _ADMITTED_ROLES[shape]


def budget_exhausted(spent_usd: float, cap_usd: float) -> bool:
    """The daily USD cap rule, shared by the open gate and the storm guard."""
    return spent_usd >= cap_usd


@dataclass(frozen=True)
class BlockInputs:
    """The task and host facts one block decision reads, gathered as one snapshot."""

    task_id: str
    shape: ShadowShape
    base_sha: str | None
    seed: int
    sample_rate: float
    enabled: bool
    enabled_shapes: frozenset[ShadowShape]
    paused: bool
    already_open: bool
    isolation_available: bool
    spent_usd: float
    daily_budget_usd: float
    host: HostVerdict
    parent_cell_id: str | None = None


@dataclass(frozen=True)
class ReopenInputs:
    """The facts a re-open after a restart reads: a block's, less its per-task ones.

    A re-opened cell was already sampled and has its base, so it skips the
    per-task gates. It still respects the operator's switch, the pause,
    isolation, the daily budget and the host.
    """

    shape: ShadowShape
    enabled: bool
    enabled_shapes: frozenset[ShadowShape]
    paused: bool
    isolation_available: bool
    spent_usd: float
    daily_budget_usd: float
    host: HostVerdict


class _SharedFacts(Protocol):
    """The facts both a block and a re-open decision read; each gate over them has one home."""

    @property
    def shape(self) -> ShadowShape: ...
    @property
    def enabled(self) -> bool: ...
    @property
    def enabled_shapes(self) -> frozenset[ShadowShape]: ...
    @property
    def paused(self) -> bool: ...
    @property
    def isolation_available(self) -> bool: ...
    @property
    def spent_usd(self) -> float: ...
    @property
    def daily_budget_usd(self) -> float: ...
    @property
    def host(self) -> HostVerdict: ...


@dataclass(frozen=True)
class ArmInputs:
    """The candidate facts that can drop one arm of an open block."""

    candidate: str
    has_credentials: bool
    credits_exhausted_recently: bool


@dataclass(frozen=True)
class OpenDecision:
    """Open, or a skip with its reason (INV-11); ``host`` records what the load gate read."""

    open: bool
    reason: ShadowSkipReason | None
    host: HostVerdict

    def __post_init__(self) -> None:
        if self.open is not (self.reason is None):
            raise ValueError(
                f'OpenDecision: an open decision has no reason and a skip names one '
                f'(got open={self.open!r}, reason={self.reason!r})'
            )


def shape_refused(
    shape: ShadowShape,
    *,
    enabled: bool,
    enabled_shapes: frozenset[ShadowShape],
) -> bool:
    """Whether shadow eval's config alone refuses every *shape* cell."""
    return not enabled or not shape_enabled(shape, enabled_shapes)


def _shape_disabled(inputs: _SharedFacts) -> bool:
    return shape_refused(
        inputs.shape, enabled=inputs.enabled, enabled_shapes=inputs.enabled_shapes,
    )


def _paused(inputs: _SharedFacts) -> bool:
    return inputs.paused


def _isolation_unavailable(inputs: _SharedFacts) -> bool:
    return not inputs.isolation_available


def _over_budget(inputs: _SharedFacts) -> bool:
    return budget_exhausted(inputs.spent_usd, inputs.daily_budget_usd)


def _host_saturated(inputs: _SharedFacts) -> bool:
    return inputs.host is HostVerdict.SATURATED


def _already_open(inputs: BlockInputs) -> bool:
    return inputs.already_open


def _no_base_sha(inputs: BlockInputs) -> bool:
    return not (inputs.base_sha or '').strip()


def _sampled_out(inputs: BlockInputs) -> bool:
    """A child block was sampled with its parent; sampling it again would compound the rate."""
    if inputs.parent_cell_id is not None:
        return False
    return not sampled_in(sample_point(inputs.task_id, inputs.seed), inputs.sample_rate)


# The gates over facts a re-open also has, and those only a sampled task's block has.
_SHARED_GATES: Mapping[ShadowSkipReason, Callable[[_SharedFacts], bool]] = MappingProxyType({
    ShadowSkipReason.SHAPE_DISABLED: _shape_disabled,
    ShadowSkipReason.PAUSED: _paused,
    ShadowSkipReason.ISOLATION_UNAVAILABLE: _isolation_unavailable,
    ShadowSkipReason.BUDGET_EXHAUSTED: _over_budget,
    ShadowSkipReason.HOST_SATURATED: _host_saturated,
})
_PER_TASK_GATES: Mapping[ShadowSkipReason, Callable[[BlockInputs], bool]] = MappingProxyType({
    ShadowSkipReason.ALREADY_OPEN: _already_open,
    ShadowSkipReason.SAMPLED_OUT: _sampled_out,
    ShadowSkipReason.NO_BASE_SHA: _no_base_sha,
})
_PER_TASK_REASONS = frozenset(_PER_TASK_GATES)

# Walked in order: the first refusing gate is the block's reason, for every
# arm. Sampling precedes every resource gate, so a sampled-out task never
# reports a load reason.
_BLOCK_GATE_ORDER = (
    ShadowSkipReason.SHAPE_DISABLED,
    ShadowSkipReason.PAUSED,
    ShadowSkipReason.ALREADY_OPEN,
    ShadowSkipReason.SAMPLED_OUT,
    ShadowSkipReason.NO_BASE_SHA,
    ShadowSkipReason.ISOLATION_UNAVAILABLE,
    ShadowSkipReason.BUDGET_EXHAUSTED,
    ShadowSkipReason.HOST_SATURATED,
)
_BLOCK_GATES: tuple[tuple[ShadowSkipReason, Callable[[BlockInputs], bool]], ...] = tuple(
    (reason, _PER_TASK_GATES[reason] if reason in _PER_TASK_REASONS else _SHARED_GATES[reason])
    for reason in _BLOCK_GATE_ORDER
)
# The block walk minus its per-task gates, in the same order.
_REOPEN_GATES: tuple[tuple[ShadowSkipReason, Callable[[_SharedFacts], bool]], ...] = tuple(
    (reason, _SHARED_GATES[reason])
    for reason in _BLOCK_GATE_ORDER
    if reason not in _PER_TASK_REASONS
)

# Walked in order for each arm of an open block: a refusal drops that arm alone.
_ARM_GATES: tuple[tuple[ShadowSkipReason, Callable[[ArmInputs], bool]], ...] = (
    (ShadowSkipReason.NO_CREDENTIALS, lambda i: not i.has_credentials),
    (ShadowSkipReason.CREDITS_EXHAUSTED, lambda i: i.credits_exhausted_recently),
)
ARM_SKIP_REASONS: frozenset[ShadowSkipReason] = frozenset(reason for reason, _ in _ARM_GATES)
"""The reasons that drop one arm of an OPEN block, as against every arm of a refused one."""


def decide_block(inputs: BlockInputs) -> OpenDecision:
    """Whether a block opens; a refusal's reason applies to every arm of the block."""
    reason = next((reason for reason, refuses in _BLOCK_GATES if refuses(inputs)), None)
    return OpenDecision(open=reason is None, reason=reason, host=inputs.host)


def decide_reopen(inputs: ReopenInputs) -> OpenDecision:
    """Whether a cell a restart interrupted may re-run: the block walk minus its per-task gates."""
    reason = next((reason for reason, refuses in _REOPEN_GATES if refuses(inputs)), None)
    return OpenDecision(open=reason is None, reason=reason, host=inputs.host)


def decide_arm(inputs: ArmInputs) -> ShadowSkipReason | None:
    """The reason one arm of an open block is dropped, or ``None`` when it opens."""
    return next((reason for reason, refuses in _ARM_GATES if refuses(inputs)), None)
