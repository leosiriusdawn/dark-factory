"""resolve_issue takes its record write from the action row, not the action name (S2 C2, row 15).

``escalation/src/escalation/action_effects.py::ACTION_EFFECTS`` declares where each action
leaves the record (``record_disposition``) and what the record must satisfy
(``preconditions``). The tool reads both from the row it looks up, so a row injected into
the public table changes the write with no edit to resolve_issue.

Driven only through the public tool surface against a real ``EscalationQueue``; observed
through ``queue.get``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation
from _resolve_issue_call import call_resolve_issue

from escalation.action_effects import (
    ACTION_EFFECTS,
    WORKFLOW_NONE,
    WORKFLOW_PARK,
    WORKFLOW_RESUME,
    RecordDisposition,
    TaskEffect,
)
from escalation.models import Escalation, ResolveAction
from escalation.queue import EscalationQueue
from escalation.server import create_server

pytestmark = [pytest.mark.medium]

# Where each record disposition leaves a level-1 record, written out independently of
# the code that performs the write: (status, level).
_EXPECTED_OUTCOME: dict[RecordDisposition, tuple[str, int]] = {
    RecordDisposition.KEEP_OPEN_AT_L2: ('pending', 2),
    RecordDisposition.ARCHIVE_RESOLVED: ('resolved', 1),
    RecordDisposition.ARCHIVE_DISMISSED: ('dismissed', 1),
}


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def server(queue: EscalationQueue):
    return create_server(queue, startup_sweep=False)


def _seed(queue: EscalationQueue, task_id: str, **kw: Any) -> Escalation:
    return seed_escalation(
        queue, level=1, task_id=task_id,
        summary='record-disposition test escalation', **kw,
    )


async def _resolve(server: Any, rec: Escalation, action: str) -> dict[str, Any]:
    return await call_resolve_issue(
        server, escalation_id=rec.id, resolution=f'{action} it', action=action,
    )


def _stored(queue: EscalationQueue, rec: Escalation) -> Escalation:
    stored = queue.get(rec.id)
    assert stored is not None, f'{rec.id} is in neither tier'
    return stored


def test_the_expectation_covers_every_disposition() -> None:
    assert set(_EXPECTED_OUTCOME) == set(RecordDisposition)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('key', 'effect'),
    [pytest.param(key, effect, id=str(key[0])) for key, effect in ACTION_EFFECTS.items()],
)
async def test_each_row_writes_its_record_disposition(queue, server, key, effect) -> None:
    action = key[0]
    rec = _seed(queue, '9758-row')

    result = await _resolve(server, rec, str(action))

    assert 'code' not in result, result
    stored = _stored(queue, rec)
    assert (stored.status, stored.level) == _EXPECTED_OUTCOME[effect.record_disposition]
    assert stored.resolution_action == action


@pytest.mark.asyncio
class TestAnInjectedRow:
    """A specific (action, level, category) row wins over the wildcard row in effect_for."""

    async def test_a_close_only_row_that_archives_resolved(self, queue, server, monkeypatch) -> None:
        rec = _seed(queue, '9758-i')
        monkeypatch.setitem(
            ACTION_EFFECTS, (ResolveAction.CLOSE_ONLY, 1, rec.category),
            TaskEffect(None, WORKFLOW_NONE, RecordDisposition.ARCHIVE_RESOLVED),
        )

        result = await _resolve(server, rec, 'close_only')

        assert 'code' not in result, result
        assert _stored(queue, rec).status == 'resolved'

    async def test_a_park_row_without_preconditions_parks_an_info_record(
        self, queue, server, monkeypatch,
    ) -> None:
        rec = _seed(queue, '9758-ii', severity='info')
        monkeypatch.setitem(
            ACTION_EFFECTS, (ResolveAction.PARK, 1, rec.category),
            TaskEffect('blocked', WORKFLOW_PARK, RecordDisposition.KEEP_OPEN_AT_L2),
        )

        result = await _resolve(server, rec, 'park')

        assert 'code' not in result, result
        stored = _stored(queue, rec)
        assert (stored.status, stored.level) == ('pending', 2)

    async def test_a_resume_row_that_keeps_the_record_open(self, queue, server, monkeypatch) -> None:
        """KEEP_OPEN_AT_L2 is queue.park's write, and it records the park action whatever the row's.

        A held record is known by its park stamp, so a non-park row that keeps the record
        open resolves as a park; see action_effects.py::RecordDisposition.
        """
        rec = _seed(queue, '9758-iii')
        monkeypatch.setitem(
            ACTION_EFFECTS, (ResolveAction.RESUME, 1, rec.category),
            TaskEffect('pending', WORKFLOW_RESUME, RecordDisposition.KEEP_OPEN_AT_L2),
        )

        result = await _resolve(server, rec, 'resume')

        assert 'code' not in result, result
        stored = _stored(queue, rec)
        assert (stored.status, stored.level) == ('pending', 2)
        assert stored.resolution_action == ResolveAction.PARK
