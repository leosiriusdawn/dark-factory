"""orchestrator.abandon_cascade: an abandoned cascade's cancels, driven through its own seam.

run_cascade's layers and bounds run on a virtual clock; cascade_steps reads views from a
stub scheduler; file_abandon_refusal files into a real queue. The harness-level rows of
plans/cancel-with-children-prd.md §4.12 are orchestrator/tests/test_harness_action_dispatch.py.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Coroutine, Mapping
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from escalation.abandon_children import TaskCancelArgs, ViewUnavailable, child_row_evidence
from escalation.queue import EscalationQueue
from shared.cancel_dispositions import (
    CANCEL_CHILDREN_SKILL,
    CancelChildrenRefusalCode,
    CancelChildrenView,
    ChildRow,
    rows_to_json,
)
from shared.testing_cancel_children import PROJECT, child_row, family_view
from shared.testing_virtual_clock import virtual_clock_test

from orchestrator.abandon_cascade import (
    ABANDON_REFUSAL_ROLE,
    CascadeLayer,
    CascadeStep,
    cascade_steps,
    file_abandon_refusal,
    run_cascade,
)
from orchestrator.scheduler import CancelChildrenRejection

P, C1, C2, Q, G1 = 5100, 5110, 5101, 5200, 5111
KEEP = {'action': 'keep', 'reason': None}
BOUND = 5.0


def _step(task_id: int, **args: Any) -> CascadeStep:
    return CascadeStep(str(task_id), TaskCancelArgs(**args))


class _Cancels:
    """cancel_one for run_cascade: records starts and ends, holds or raises on request."""

    def __init__(self) -> None:
        self.started: list[str] = []
        self.ended: list[str] = []
        self.held: dict[str, asyncio.Event] = {}
        self.raising: set[str] = set()

    async def __call__(self, step: CascadeStep) -> None:
        self.started.append(step.task_id)
        if step.task_id in self.raising:
            raise RuntimeError(f'cancel of {step.task_id} failed')
        if step.task_id in self.held:
            await self.held[step.task_id].wait()
        self.ended.append(step.task_id)


def _spawn(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
    return asyncio.get_running_loop().create_task(coro)


async def _run(
    layers: list[CascadeLayer], cancels: _Cancels, bound: Callable[[int], float] = lambda _: BOUND,
) -> None:
    await run_cascade(layers, cancel_one=cancels, bound=bound, spawn=_spawn)


class TestRunCascade:
    @virtual_clock_test
    async def test_a_parent_starts_after_every_child_in_the_layer_before(self) -> None:
        cancels = _Cancels()

        await _run([(_step(C1), _step(C2)), (_step(P),)], cancels)

        assert cancels.started == [str(C1), str(C2), str(P)]
        assert cancels.ended.index(str(P)) == 2

    @virtual_clock_test
    async def test_a_layer_runs_its_cancels_at_once(self) -> None:
        cancels = _Cancels()
        cancels.held[str(C1)] = asyncio.Event()

        async def release_after_c2(step: CascadeStep) -> None:
            await cancels(step)
            cancels.held[str(C1)].set()

        await run_cascade(
            [(_step(C1), _step(C2))], cancel_one=release_after_c2, bound=lambda _: BOUND,
            spawn=_spawn,
        )

        assert cancels.ended == [str(C2), str(C1)]
        assert asyncio.get_running_loop().time() < BOUND

    @virtual_clock_test
    async def test_a_cancel_past_its_bound_does_not_hold_the_next_layer(self, caplog) -> None:
        cancels = _Cancels()
        release = cancels.held[str(C1)] = asyncio.Event()

        with caplog.at_level(logging.WARNING, logger='orchestrator.abandon_cascade'):
            await _run([(_step(C1),), (_step(P, co_cancelled=[C1]),)], cancels)

        assert cancels.ended == [str(P)]
        assert asyncio.get_running_loop().time() >= BOUND
        assert any(
            str(C1) in record.getMessage() and 'still running' in record.getMessage()
            for record in caplog.records
        )
        release.set()

    @virtual_clock_test
    async def test_a_raising_cancel_is_logged_with_its_task_and_the_parent_still_runs(
        self, caplog,
    ) -> None:
        cancels = _Cancels()
        cancels.raising.add(str(C1))

        with caplog.at_level(logging.WARNING, logger='orchestrator.abandon_cascade'):
            await _run([(_step(C1),), (_step(P),)], cancels)
            await asyncio.sleep(0)

        assert cancels.ended == [str(P)]
        [raised] = [record for record in caplog.records if 'raised' in record.getMessage()]
        assert str(C1) in raised.getMessage()
        assert raised.exc_info is not None
        assert isinstance(raised.exc_info[1], RuntimeError)

    @virtual_clock_test
    async def test_each_step_is_bounded_by_its_own_map_size(self) -> None:
        sizes: list[int] = []

        def bound(size: int) -> float:
            sizes.append(size)
            return BOUND

        await _run(
            [(_step(C1),), (_step(P, children={str(C2): KEEP}, co_cancelled=[C1]),)],
            _Cancels(),
            bound,
        )

        assert sizes == [0, 2]


def _scheduler(views: Mapping[int, CancelChildrenView | ViewUnavailable]) -> MagicMock:
    scheduler = MagicMock()
    scheduler.get_cancel_children = AsyncMock(
        side_effect=lambda task_id, *, superseded_by: views[task_id],
    )
    return scheduler


def _task_ids(layers: list[CascadeLayer]) -> list[tuple[str, ...]]:
    return [tuple(step.task_id for step in layer) for layer in layers]


def _args(layers: list[CascadeLayer], task_id: int) -> TaskCancelArgs:
    (args,) = [step.args for layer in layers for step in layer if step.task_id == str(task_id)]
    return args


@pytest.mark.asyncio
class TestCascadeSteps:
    async def test_children_before_parents_each_with_its_own_keys(self) -> None:
        scheduler = _scheduler({
            P: family_view(P, child_row(C1), child_row(C2)),
            C1: family_view(C1, child_row(G1)),
            G1: family_view(G1),
        })

        layers = await cascade_steps(
            scheduler, [str(P), str(C1), str(G1)],
            children_json={str(C2): KEEP}, superseded_by=[30],
        )

        assert _task_ids(layers) == [(str(G1),), (str(C1),), (str(P),)]
        assert _args(layers, P) == TaskCancelArgs(
            children={str(C2): KEEP}, superseded_by=[30], co_cancelled=[C1],
        )
        assert _args(layers, C1) == TaskCancelArgs(superseded_by=[30], co_cancelled=[G1])

    async def test_an_unreadable_view_carries_the_whole_map_for_the_gate(self, caplog) -> None:
        children_json = {str(C2): KEEP, str(G1): KEEP}
        scheduler = _scheduler({
            P: family_view(P, child_row(C2)),
            Q: ViewUnavailable(Q, 'fused-memory restarting'),
        })

        with caplog.at_level(logging.WARNING, logger='orchestrator.abandon_cascade'):
            layers = await cascade_steps(
                scheduler, [str(P), str(Q)], children_json=children_json, superseded_by=None,
            )

        assert _args(layers, Q) == TaskCancelArgs(children=children_json)
        assert _args(layers, P) == TaskCancelArgs(children={str(C2): KEEP})
        assert any(
            str(Q) in record.getMessage() and 'fused-memory restarting' in record.getMessage()
            for record in caplog.records
        )

    async def test_an_id_the_task_store_cannot_name_is_the_last_layer_bare(self) -> None:
        scheduler = _scheduler({P: family_view(P)})

        layers = await cascade_steps(
            scheduler, [str(P), 'not-a-task'],
            children_json={str(C2): KEEP}, superseded_by=[30],
        )

        assert _task_ids(layers) == [(str(P),), ('not-a-task',)]
        assert _args(layers, P) == TaskCancelArgs(superseded_by=[30])
        assert layers[-1][0].args == TaskCancelArgs()
        assert [call.args[0] for call in scheduler.get_cancel_children.await_args_list] == [P]


def _rejection(payload: dict[str, Any]) -> CancelChildrenRejection:
    code = CancelChildrenRefusalCode(payload['error'])
    return CancelChildrenRejection(
        str(P), code, payload, json.dumps(payload), target_status='cancelled',
    )


def _undispositioned(*rows: ChildRow) -> dict[str, Any]:
    code = CancelChildrenRefusalCode.UNDISPOSITIONED
    return {
        'success': False, 'error': code.value, 'error_type': code.error_type,
        'task_id': str(P), 'children': rows_to_json(rows),
        'undispositioned': [row.key for row in rows], 'defaulted_keep': [],
        'external_dependents_checked': True, 'skill': CANCEL_CHILDREN_SKILL,
        'hint': f'Run {CANCEL_CHILDREN_SKILL} {P}.',
    }


def _file(queue: EscalationQueue, rejection: CancelChildrenRejection) -> None:
    file_abandon_refusal(
        queue, rejection, task_id=str(P), escalation_id='esc-5100-7',
        event_store=None, filing_claimant_run_id=None,
    )


class TestFileAbandonRefusal:
    def test_each_refused_row_is_one_evidence_entry(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        rows = (child_row(C1), child_row(C2))

        _file(queue, _rejection(_undispositioned(*rows)))

        (refiled,) = queue.get_pending()
        assert (refiled.task_id, refiled.level, refiled.agent_role) == (
            str(P), 2, ABANDON_REFUSAL_ROLE,
        )
        assert refiled.summary == 'abandon refused: 2 undispositioned children'
        assert refiled.cancel_children == rows_to_json(rows)
        assert [(entry['observation'], entry['ref']) for entry in refiled.evidence] == [
            (child_row_evidence(row, measured_at='unused')['observation'], f'task:{PROJECT}:{row.id}')
            for row in rows
        ]

    def test_a_refusal_without_rows_is_one_entry_carrying_its_fields(
        self, tmp_path: Path,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        code = CancelChildrenRefusalCode.INVALID
        payload = {
            'success': False, 'error': code.value, 'error_type': code.error_type,
            'task_id': str(P), 'field': 'children.12', 'reason_code': 'target_cancelled',
            'value': 30, 'hint': 'pick a live target',
        }

        _file(queue, _rejection(payload))

        (refiled,) = queue.get_pending()
        assert refiled.cancel_children is None
        (entry,) = refiled.evidence
        assert entry['ref'] == 'escalation:esc-5100-7'
        assert code.value in entry['observation']
        assert "field='children.12'" in entry['observation']
        assert 'hint' not in entry['observation']
