"""A test leg's per-test outcomes, shipped by a runner host as ``VerifyResult.leg_outcomes`` and recorded by its dispatcher.

Imports only ``verify_outcome_store`` and the stdlib, so verify imports it without a cycle.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from orchestrator import verify_outcome_store
from orchestrator.verify_outcome_store import (
    NON_PASSING_OUTCOMES,
    NodeExecution,
    Outcome,
    RunIdentity,
)

__all__ = ['LegOutcomes', 'leg_outcomes_from_wire', 'record_remote_leg_outcomes']

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LegOutcomes:
    """One leg's executions under its store leg and segment: passes and skips as (node id, seconds) pairs, the rest as rows."""

    leg: str
    segment: str | None
    passed: tuple[tuple[str, float], ...]
    skipped: tuple[tuple[str, float], ...]
    non_passing: tuple[NodeExecution, ...]

    def __post_init__(self) -> None:
        if not self.leg:
            raise ValueError(f'leg outcomes.leg = {self.leg!r}: expected a non-empty leg name')
        stray = next((e for e in self.non_passing if e.outcome not in NON_PASSING_OUTCOMES), None)
        if stray is not None:
            raise ValueError(f'leg outcomes.non_passing holds {stray!r}: expected only fail and error executions')
        _pair_executions(self)  # refuses a pair no NodeExecution could hold

    @classmethod
    def of(cls, leg: str, segment: str | None, executions: Iterable[NodeExecution]) -> LegOutcomes:
        passed: list[tuple[str, float]] = []
        skipped: list[tuple[str, float]] = []
        non_passing: list[NodeExecution] = []
        for execution in executions:
            if execution.outcome is Outcome.PASS:
                passed.append((execution.node_id, execution.seconds))
            elif execution.outcome is Outcome.SKIP:
                skipped.append((execution.node_id, execution.seconds))
            else:
                non_passing.append(execution)
        return cls(leg, segment, tuple(passed), tuple(skipped), tuple(non_passing))

    def executions(self) -> tuple[NodeExecution, ...]:
        return (*_pair_executions(self), *self.non_passing)

    @classmethod
    def from_wire(cls, raw: object) -> LegOutcomes:
        """The outcomes ``dataclasses.asdict`` shaped as *raw*; TypeError or ValueError naming the field it refuses."""
        if not isinstance(raw, Mapping):
            raise TypeError(f'leg outcomes = {raw!r}: expected a mapping')
        leg = _present(raw, 'leg')
        if not isinstance(leg, str):
            raise TypeError(f'leg outcomes.leg = {leg!r}: expected a string')
        return cls(
            leg=leg,
            segment=_optional_str('segment', _present(raw, 'segment')),
            passed=_pairs(raw, 'passed'),
            skipped=_pairs(raw, 'skipped'),
            non_passing=tuple(_execution_from_wire(row) for row in _sequence(raw, 'non_passing')),
        )


def leg_outcomes_from_wire(raw: object) -> tuple[LegOutcomes, ...] | None:
    """The outcomes *raw* encodes; None, with one warning, when it is malformed.

    Never raises, as ``leg_timings.case_timings_from_wire`` never does: a bad
    outcomes payload is not worth a ``RunnerUnavailable`` and a local re-verify.
    """
    try:
        if not isinstance(raw, list):
            raise TypeError(f'expected a list of leg outcomes, got {type(raw).__name__}')
        return tuple(LegOutcomes.from_wire(leg) for leg in raw)
    except (TypeError, ValueError) as exc:
        logger.warning('leg_outcomes: dropped malformed leg_outcomes from the wire: %s: %s', type(exc).__name__, exc)
        return None


def record_remote_leg_outcomes(
    db_path: Path,
    run: RunIdentity,
    outcomes: Iterable[LegOutcomes] | None,
    *,
    recorded_at: datetime,
) -> None:
    """Record each of *outcomes* under *run* through ``verify_outcome_store.record_leg``; never raises.

    () records nothing quietly: no leg wrote a junit report, as a local verify
    records nothing then. None warns: the host predates task 12335, or its
    junit reports were written and none parsed (``verify.leg_outcomes_of``).
    """
    if outcomes is None:
        logger.warning(
            'leg_outcomes: remote verify run %s on %s at %s carries no per-test outcomes (a host predating '
            'task 12335, or junit reports that were written and none parsed), so nothing is recorded',
            run.run_key, run.runner, run.sha,
        )
        return
    try:
        for leg in outcomes:
            verify_outcome_store.record_leg(
                db_path, run, leg=leg.leg, segment=leg.segment, executions=leg.executions(),
                recorded_at=recorded_at,
            )
    except Exception:  # observability may not fail a verify
        logger.warning('leg_outcomes: recording remote verify run %s into %s failed', run.run_key, db_path, exc_info=True)


def _pair_executions(outcomes: LegOutcomes) -> tuple[NodeExecution, ...]:
    executions: list[NodeExecution] = []
    for field_name, outcome, pairs in (
        ('passed', Outcome.PASS, outcomes.passed),
        ('skipped', Outcome.SKIP, outcomes.skipped),
    ):
        for node_id, seconds in pairs:
            try:
                executions.append(NodeExecution(node_id, outcome, seconds))
            except ValueError as exc:
                raise ValueError(f'leg outcomes.{field_name} = ({node_id!r}, {seconds!r}): {exc}') from None
    return tuple(executions)


def _present(raw: Mapping[str, object], key: str) -> object:
    if key not in raw:
        raise ValueError(f'leg outcomes.{key} is missing')
    return raw[key]


def _optional_str(key: str, value: object) -> str | None:
    if value is not None and not isinstance(value, str):
        raise TypeError(f'leg outcomes.{key} = {value!r}: expected a string or null')
    return value


def _sequence(raw: Mapping[str, object], key: str) -> list[object] | tuple[object, ...]:
    value = _present(raw, key)
    if not isinstance(value, list | tuple):
        raise TypeError(f'leg outcomes.{key} = {value!r}: expected a list')
    return value


def _seconds(value: object, where: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError(f'{where} = {value!r}: expected a number of seconds')
    return float(value)


def _pairs(raw: Mapping[str, object], key: str) -> tuple[tuple[str, float], ...]:
    pairs: list[tuple[str, float]] = []
    for pair in _sequence(raw, key):
        if not isinstance(pair, list | tuple) or len(pair) != 2 or not isinstance(pair[0], str):
            raise TypeError(f'leg outcomes.{key} holds {pair!r}: expected a [node id, seconds] pair')
        pairs.append((pair[0], _seconds(pair[1], f'leg outcomes.{key}[{pair[0]!r}]')))
    return tuple(pairs)


def _execution_from_wire(row: object) -> NodeExecution:
    if not isinstance(row, Mapping):
        raise TypeError(f'leg outcomes.non_passing holds {row!r}: expected a mapping')
    node_id = _present(row, 'node_id')
    outcome = _present(row, 'outcome')
    if not isinstance(node_id, str) or not isinstance(outcome, str):
        raise TypeError(f'leg outcomes.non_passing holds {row!r}: expected a string node_id and outcome')
    return NodeExecution(
        node_id,
        Outcome(outcome),
        _seconds(_present(row, 'seconds'), f'leg outcomes.non_passing[{node_id!r}].seconds'),
        _optional_str('non_passing.exc_type', _present(row, 'exc_type')),
        _optional_str('non_passing.message', _present(row, 'message')),
    )
