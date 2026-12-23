"""Tests for orchestrator.stranded_landing_git_error (task 12921).

A stranded task whose landing check answers ``git_error`` on every sweep gets
one deduplicated blocking L1 on the task once the failure persists.  Exercised
through the public surface only, against a real EscalationQueue.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.merge_lane.landing_evidence import LandingMethod, LandingReason, LandingVerdict
from orchestrator.stranded_landing_git_error import (
    CONSECUTIVE_GIT_ERRORS_TO_ESCALATE,
    StrandedGitErrorQueue,
    StrandedLandingGitErrorEscalator,
)

pytestmark = pytest.mark.medium

_TID = '4242'
_SHA = 'c0ffee' + 'e' * 34
_CATEGORY = 'stranded_landing_git_error'


def _verdict(reason: LandingReason, **probe: Any) -> LandingVerdict:
    return LandingVerdict(
        accepted=reason in (LandingReason.landed, LandingReason.ok),
        evidence_sha=None,
        reason=reason,
        probe={'task_id': _TID, **probe},
        method=LandingMethod.merge_marker,
    )


def _git_error(**overrides: Any) -> LandingVerdict:
    probe: dict[str, Any] = {
        'effect_check_sha': _SHA,
        'citation': _SHA,
        'git_error_stage': 'net_diff_is_empty',
    }
    probe.update(overrides)
    return _verdict(LandingReason.git_error, **probe)


def _observe(
    escalator: StrandedLandingGitErrorEscalator,
    verdict: LandingVerdict,
    queue: StrandedGitErrorQueue | None,
) -> str | None:
    return escalator.observe(
        verdict, task_id=_TID, task_status='in-progress', escalation_queue=queue,
    )


def _observe_git_errors(
    escalator: StrandedLandingGitErrorEscalator, count: int,
    queue: StrandedGitErrorQueue | None,
) -> list[str | None]:
    return [_observe(escalator, _git_error(), queue) for _ in range(count)]


def _pending(queue: EscalationQueue) -> list[Escalation]:
    return queue.get_by_task(_TID, status='pending')


def _submit_l1(queue: EscalationQueue, category: str) -> Escalation:
    esc = Escalation(
        id=queue.make_id(_TID),
        task_id=_TID,
        agent_role='test-preexisting',
        severity='blocking',
        category=category,
        summary='pre-existing L1',
        level=1,
    )
    queue.submit(esc)
    return esc


class _RaisingQueue:
    def has_open_l1(self, task_id: str, *, category: str) -> bool:
        return False

    def make_id(self, key: str) -> str:
        return 'esc-x-1'

    def submit(self, escalation: Escalation) -> object:
        raise OSError('disk full')


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def escalator() -> StrandedLandingGitErrorEscalator:
    return StrandedLandingGitErrorEscalator(main_branch='main')


def test_below_the_threshold_files_nothing(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
) -> None:
    results = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1, queue)

    assert results == [None] * (CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1)
    assert _pending(queue) == []


def test_the_threshold_git_error_files_one_blocking_l1_on_the_task(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
) -> None:
    results = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE, queue)

    pending = _pending(queue)
    assert len(pending) == 1
    filed = pending[0]
    assert results[-1] == filed.id
    assert filed.task_id == _TID
    assert filed.level == 1
    assert filed.severity == 'blocking'
    assert filed.category == _CATEGORY
    assert _SHA in filed.detail
    assert 'net_diff_is_empty' in filed.detail
    assert 'in-progress' in filed.detail
    assert str(CONSECUTIVE_GIT_ERRORS_TO_ESCALATE) in filed.detail


def test_the_probe_exception_is_named_in_the_detail(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
) -> None:
    verdict = _git_error(
        git_error_stage='unexpected_exception', exception="OSError('index.lock exists')",
    )
    for _ in range(CONSECUTIVE_GIT_ERRORS_TO_ESCALATE):
        _observe(escalator, verdict, queue)

    (filed,) = _pending(queue)
    assert "OSError('index.lock exists')" in filed.detail
    assert 'unexpected_exception' in filed.detail


def test_the_check_hint_names_the_configured_main_branch(queue: EscalationQueue) -> None:
    escalator = StrandedLandingGitErrorEscalator(main_branch='trunk')

    _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE, queue)

    (filed,) = _pending(queue)
    assert f'git merge-base --is-ancestor {_SHA} trunk' in filed.detail
    assert 'main' not in filed.detail


def test_a_release_restarts_the_count(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
) -> None:
    _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1, queue)
    escalator.release(_TID)
    results = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1, queue)

    assert results == [None] * (CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1)
    assert _pending(queue) == []
    assert _observe(escalator, _git_error(), queue) is not None


@pytest.mark.parametrize(
    'interrupting',
    [
        pytest.param(_verdict(LandingReason.not_landed), id='not_landed'),
        pytest.param(_verdict(LandingReason.landed), id='accepted_landed'),
    ],
)
def test_any_other_verdict_restarts_the_count(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
    interrupting: LandingVerdict,
) -> None:
    _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1, queue)
    assert _observe(escalator, interrupting, queue) is None
    results = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1, queue)

    assert results == [None] * (CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1)
    assert _pending(queue) == []


def test_an_open_l1_of_the_same_category_suppresses_the_filing(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
) -> None:
    existing = _submit_l1(queue, _CATEGORY)

    results = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE, queue)

    assert results[-1] is None
    assert [e.id for e in _pending(queue)] == [existing.id]


def test_an_open_l1_of_an_unrelated_category_does_not_suppress_the_filing(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
) -> None:
    unrelated = _submit_l1(queue, 'infra_issue')

    results = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE, queue)

    pending = _pending(queue)
    assert len(pending) == 2
    filed = [e for e in pending if e.id != unrelated.id]
    assert [e.id for e in filed] == [results[-1]]
    assert filed[0].category == _CATEGORY


def test_a_resolved_filing_needs_a_fresh_run_before_it_refiles(
    escalator: StrandedLandingGitErrorEscalator, queue: EscalationQueue,
) -> None:
    first = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE, queue)[-1]
    assert first is not None
    queue.resolve(first, 'repo repaired', resolution_class='actionable')

    assert _observe(escalator, _git_error(), queue) is None
    assert _pending(queue) == []

    second = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE - 1, queue)[-1]

    pending = _pending(queue)
    assert len(pending) == 1
    assert second == pending[0].id
    assert second != first


def test_no_queue_files_nothing_and_raises_nothing(
    escalator: StrandedLandingGitErrorEscalator,
) -> None:
    results = _observe_git_errors(escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE, None)

    assert results == [None] * CONSECUTIVE_GIT_ERRORS_TO_ESCALATE


def test_a_raising_submit_is_logged_and_swallowed(
    escalator: StrandedLandingGitErrorEscalator, caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING):
        results = _observe_git_errors(
            escalator, CONSECUTIVE_GIT_ERRORS_TO_ESCALATE, _RaisingQueue(),
        )

    assert results[-1] is None
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any(
        r.exc_info and r.exc_info[0] is OSError for r in warnings if _TID in r.getMessage()
    )
