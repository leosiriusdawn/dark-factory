"""A red review Phase 1 that no reviewer verdict carries is filed as one level-1 escalation, kept current."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from _review_phase1 import RED_TEST, RED_VERIFY, phase1_result
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.review_phase1_escalation import UnheardPhase1, file_unheard_phase1
from orchestrator.reviewer_failure import ReviewerFailure, ReviewerFailureKind

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_COMMIT = 'd' * 40
_LOG_DIR = Path('/srv/logs/review-phase1/stamp-dddddddddddd')
_UNHEARD = UnheardPhase1(
    review_id='20261230T000000',
    phase1=phase1_result(RED_VERIFY, commit=_COMMIT, log_dir=_LOG_DIR),
    reviewer_failure=ReviewerFailure(ReviewerFailureKind.TURN_CAP, 'hit max_turns (turns=180)'),
    reviewer_session_id='rv-1',
)


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _open(queue: EscalationQueue) -> list[Escalation]:
    return queue.get_by_task('review-phase1', status='pending')


async def test_it_files_one_level_1_record(queue: EscalationQueue) -> None:
    await file_unheard_phase1(queue, _UNHEARD)

    [filed] = _open(queue)
    assert (filed.level, filed.agent_role, filed.category, filed.severity) == (
        1, 'review-checkpoint', 'risk_identified', 'blocking',
    )
    assert _COMMIT[:12] in filed.summary
    assert '\n' not in filed.summary


async def test_the_detail_says_what_failed_and_where_to_look(queue: EscalationQueue) -> None:
    await file_unheard_phase1(queue, _UNHEARD)

    [filed] = _open(queue)
    needles = [
        RED_TEST, _COMMIT, _UNHEARD.review_id, _UNHEARD.reviewer_failure.describe(), 'rv-1', str(_LOG_DIR),
        'metadata.review_id',
    ]
    assert [needle for needle in needles if needle not in filed.detail] == []


async def test_a_review_whose_reviewer_returned_no_result_says_so(queue: EscalationQueue) -> None:
    await file_unheard_phase1(queue, replace(_UNHEARD, reviewer_session_id=''))

    [filed] = _open(queue)
    assert 'Reviewer session: none recorded' in filed.detail
    assert 'metadata.review_id' not in filed.detail


async def test_a_later_red_phase1_refreshes_the_open_record(queue: EscalationQueue) -> None:
    await file_unheard_phase1(queue, _UNHEARD)
    [first] = _open(queue)
    newer_verify = replace(RED_VERIFY, test_output='FAILED tests/z.py::test_newer - boom\n')

    await file_unheard_phase1(queue, replace(
        _UNHEARD, review_id='20261231T000000', phase1=phase1_result(newer_verify, commit='e' * 40),
    ))

    [refreshed] = _open(queue)
    assert refreshed.id == first.id
    assert 'e' * 12 in refreshed.summary
    assert 'tests/z.py::test_newer' in refreshed.detail
    assert _COMMIT not in refreshed.detail


async def test_a_red_phase1_after_the_record_was_resolved_is_filed_anew(queue: EscalationQueue) -> None:
    await file_unheard_phase1(queue, _UNHEARD)
    [first] = _open(queue)
    queue.resolve(first.id, 'a flake', resolved_by='test')

    await file_unheard_phase1(queue, _UNHEARD)

    [second] = _open(queue)
    assert second.id != first.id
