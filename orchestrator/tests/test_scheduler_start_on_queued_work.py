"""The Scheduler's claim of a start on queued work (plans/start-on-queued-work-prd.md T4).

Sections 5.3 and 5.4 and the boundary rows of section 8 at the scheduler
boundary: the claim creates the task's attempt and the release ends it, a
start is built on the sealed holders that refuse it, and a start that may
not be built on them is refused with a reason.  Driven through
``Scheduler.acquire_next`` on the rig of ``_queued_work_rig.py``, the switch
on unless a case says off.
"""

from __future__ import annotations

import copy
from enum import StrEnum
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _delivered_check_fixtures import (
    MARKER_TOKEN,
    MarkerRepo,
    grep_check,
    install_delivered_check_script,
    script_check,
)
from _park_test_helpers import make_task
from _queued_work_rig import (
    Rig,
    acquired_rows,
    build_rig,
    dispatch,
    offer,
    pending,
    running,
    store_rows,
)
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _stacked_repo import F_FILE, ReplayScene, build_conflicting_replay, commit_files, make_repo
from escalation.queue import EscalationQueue
from shared.task_read import TaskAbsent, TaskFound

from orchestrator import tip_checks
from orchestrator.attempt_register import AttemptId, AttemptState
from orchestrator.event_store import EventType
from orchestrator.lock_table import EdgeKind
from orchestrator.pin_reservation import Blocker, BlockerKind
from orchestrator.queued_work_claim import QueuedWorkRefusal, storm_escape_l1
from orchestrator.scheduler import BlastRadiusResult
from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

LOCK, DEPENDENCY = EdgeKind.LOCK, EdgeKind.DEPENDENCY
HELD, SEALED, PARKED = BlockerKind.HELD, BlockerKind.SEALED, BlockerKind.PARKED


def _built_on(rig: Rig, task_id: str) -> list[tuple[str, EdgeKind]]:
    return [(edge.built_on.task_id, edge.kind) for edge in rig.scheduler.lock_table.built_on_of(task_id)]


class TestAttemptLifecycle:
    @pytest.mark.parametrize('switch', [True, False], ids=['switch-on', 'switch-off'])
    async def test_a_dispatch_creates_a_working_attempt_and_the_release_ends_it(
        self, schedulers: Schedulers, tmp_path, monkeypatch, switch,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=switch)

        await dispatch(rig, pending('X', 'x.py'))

        attempts = rig.scheduler.attempts
        attempt = attempts.current('X')
        assert attempt is not None and attempts.state(attempt) is AttemptState.WORKING
        assert rig.scheduler.lock_table.built_on_of('X') == ()

        rig.scheduler.release('X')

        assert attempts.current('X') is None
        assert attempts.state(attempt) is AttemptState.ENDED

    async def test_a_released_task_is_claimed_again_with_a_new_attempt(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        await dispatch(rig, pending('X', 'x.py'))
        first = rig.scheduler.attempts.current('X')
        rig.scheduler.release('X')

        await dispatch(rig, pending('X', 'x.py'))

        second = rig.scheduler.attempts.current('X')
        assert first is not None and second is not None and second > first

    @pytest.mark.real_dispatch_row_refresh
    async def test_a_claim_refused_at_confirmation_ends_its_attempt_and_holds_nothing(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        offer(rig.scheduler, pending('X', 'x.py'))
        store_rows(rig.scheduler, {**pending('X', 'x.py'), 'status': 'in-progress'})
        before = rig.scheduler.attempts.moment

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.moment > before
        assert rig.scheduler.attempts.current('X') is None
        assert not rig.scheduler.lock_table.is_held('X')

    @pytest.mark.defect('explore:20261206T004203:4')
    async def test_a_claim_whose_acquire_raises_ends_its_attempt_and_holds_nothing(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        before = rig.scheduler.attempts.moment
        offer(rig.scheduler, pending('X', 'x.py'))

        def raising(*_args, **_kwargs):
            raise ValueError('injected')

        with monkeypatch.context() as faulty:
            faulty.setattr(rig.scheduler.lock_table, 'try_acquire', raising)
            with pytest.raises(ValueError, match='injected'):
                await rig.scheduler.acquire_next()

        assert rig.scheduler.attempts.moment > before
        assert rig.scheduler.attempts.current('X') is None
        assert not rig.scheduler.lock_table.is_held('X')

        await dispatch(rig, pending('X', 'x.py'))
        attempt = rig.scheduler.attempts.current('X')
        assert attempt is not None and rig.scheduler.attempts.state(attempt) is AttemptState.WORKING


class TestRow10TheFirstStartBuiltOnASealedHolder:
    async def test_the_higher_priority_task_starts_and_the_next_waits_on_it(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        offer(
            rig.scheduler,
            running('S', 'f.py'),
            pending('N', 'f.py', priority='high'),
            pending('L', 'f.py', priority='low'),
        )

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'N'
        assert _built_on(rig, 'N') == [('S', LOCK)]
        assert acquired_rows(rig.store, 'N')[-1]['built_on'] == [{'task_id': 'S', 'kind': 'lock'}]

        offer(rig.scheduler, running('S', 'f.py'), running('N', 'f.py'), pending('L', 'f.py', priority='low'))

        assert await rig.scheduler.acquire_next() is None
        assert not rig.scheduler.lock_table.is_held('L')
        assert Blocker('f.py', 'N', HELD) in rig.scheduler.lock_table.blockers('L', ['f.py'])


class TestTheAssignmentCarriesTheClaimsEdges:
    """The harness hands T5's launch exactly what the claim decided (plans/start-on-queued-work-prd.md 5.5)."""

    async def test_a_start_built_on_a_sealed_holder_carries_its_lock_edge(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'N'
        assert assignment.built_on == rig.scheduler.lock_table.built_on_of('N')
        [edge] = assignment.built_on
        assert edge.kind is LOCK
        assert edge.built_on == rig.scheduler.attempts.current('S')

    async def test_an_ordinary_start_carries_no_edges(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        offer(rig.scheduler, pending('N', 'f.py'))

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.built_on == ()


class TestRow11APinBuiltOnASealedHolder:
    async def test_the_pin_starts_and_reserves_nothing(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, pinned=('P',))
        rig.sealed('S', 'f.py')
        offer(rig.scheduler, running('S', 'f.py'), pending('P', 'f.py', priority='medium'))

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'P'
        assert _built_on(rig, 'P') == [('S', LOCK)]
        assert rig.scheduler.lock_table.snapshot_pin_reservations() == {}
        assert not rig.store.fetch_events_by_type(EventType.pin_blocked)


class TestRow12ASealedHolderUnderAPinReservation:
    """S is sealed on the key; pinned P declares it and w.py, which writer W holds, so P reserves both."""

    def _reserved(self, schedulers: Schedulers, tmp_path, monkeypatch, key: str) -> Rig:
        rig = build_rig(schedulers, tmp_path, monkeypatch, pinned=('P',))
        rig.sealed('S', key)
        rig.writer('W', 'w.py')
        return rig

    def _offer(self, rig: Rig, key: str, *more: dict) -> None:
        offer(
            rig.scheduler,
            running('S', key),
            running('W', 'w.py'),
            pending('P', key, 'w.py', priority='medium'),
            *more,
        )

    async def test_on_a_two_holder_key_a_third_task_starts_built_on_the_sealed_holder(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = self._reserved(schedulers, tmp_path, monkeypatch, 'two.py')
        self._offer(rig, 'two.py', pending('T', 'two.py', priority='low'))

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'T'
        assert _built_on(rig, 'T') == [('S', LOCK)]
        assert set(rig.scheduler.lock_table.snapshot_pin_reservations()) == {'P'}

    async def test_on_a_one_holder_key_the_reservation_refuses_a_third_task(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = self._reserved(schedulers, tmp_path, monkeypatch, 'a.py')
        self._offer(rig, 'a.py', pending('T', 'a.py', priority='low'))

        assert await rig.scheduler.acquire_next() is None

        assert not rig.scheduler.lock_table.is_held('T')
        assert Blocker('a.py', 'P', PARKED) in rig.scheduler.lock_table.blockers('T', ['a.py'])

    async def test_once_its_other_key_frees_the_pin_starts_built_on_the_sealed_holder(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = self._reserved(schedulers, tmp_path, monkeypatch, 'a.py')
        self._offer(rig, 'a.py')
        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.lock_table.snapshot_pin_reservations()

        rig.scheduler.release('W')
        offer(rig.scheduler, running('S', 'a.py'), pending('P', 'a.py', 'w.py', priority='medium'))
        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'P'
        assert _built_on(rig, 'P') == [('S', LOCK)]


class TestRow40AKeyThatNeverRefuses:
    async def test_the_start_is_ordinary(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'wide.py')

        await dispatch(rig, pending('N', 'wide.py'), running('S', 'wide.py'))

        assert rig.scheduler.lock_table.built_on_of('N') == ()


class TestRow25TheRequestersEarlierAttempt:
    async def test_a_task_reopened_beside_a_holder_built_on_it_is_refused(self, schedulers: Schedulers, tmp_path, monkeypatch):
        """S's attempt was sealed; N was built on it and is sealed; S's attempt ended and S is pending again."""
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'a.py')
        assert rig.built_on('N', 'a.py', on=('S',))
        rig.seal('N')
        rig.scheduler.release('S')
        offer(rig.scheduler, running('N', 'a.py'), pending('S', 'a.py'))

        assert await rig.scheduler.acquire_next() is None

        assert not rig.scheduler.lock_table.is_held('S')
        assert rig.scheduler.queued_work_refusal('S') is QueuedWorkRefusal.BUILT_ON_REQUESTER
        assert _built_on(rig, 'N') == [('S', LOCK)]


class TestTheRequestersOwnSealedAttempt:
    """N's own attempt is still live and sealed, as a restored hold's is while its merge is in flight, and N is pending."""

    def _sealed_leftover(self, rig: Rig) -> AttemptId:
        rig.claim('N')
        rig.seal('N')
        leftover = rig.scheduler.attempts.current('N')
        assert leftover is not None
        return leftover

    @pytest.mark.parametrize('beside_sealed_holder', [False, True], ids=['free-key', 'beside-a-sealed-holder'])
    async def test_it_is_refused_and_keeps_its_attempt(self, schedulers: Schedulers, tmp_path, monkeypatch, beside_sealed_holder):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        beside = ()
        if beside_sealed_holder:
            rig.sealed('S', 'f.py')
            beside = (running('S', 'f.py'),)
        leftover = self._sealed_leftover(rig)
        offer(rig.scheduler, *beside, pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        assert not rig.scheduler.lock_table.is_held('N')
        assert rig.scheduler.attempts.current('N') == leftover
        assert rig.scheduler.attempts.state(leftover) is AttemptState.SEALED
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.OWN_ATTEMPT_SEALED

    async def test_with_the_switch_off_it_starts_and_its_leftover_attempt_ends(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False)
        leftover = self._sealed_leftover(rig)

        await dispatch(rig, pending('N', 'f.py'))

        attempts = rig.scheduler.attempts
        current = attempts.current('N')
        assert attempts.state(leftover) is AttemptState.ENDED
        assert current is not None and current > leftover
        assert attempts.state(current) is AttemptState.WORKING
        assert rig.scheduler.queued_work_refusal('N') is None


class TestRow38TheSwitchOff:
    async def test_a_sealed_holder_refuses_as_a_writer(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False)
        rig.sealed('S', 'f.py')
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.lock_table.blockers('N', ['f.py']) == [Blocker('f.py', 'S', HELD)]
        assert rig.scheduler.queued_work_refusal('N') is None


ABSENT_TOKEN = 'EARLY_START_ABSENT_TOKEN_V1'


@pytest.fixture
def repo(tmp_path: Path) -> MarkerRepo:
    """``main`` plus ``task/P``, whose tip carries :data:`MARKER_TOKEN`."""
    return MarkerRepo(tmp_path / 'repo', 'task/P')


@pytest.fixture
def evaluations(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every commit a dependency's checks were evaluated at, through the real evaluation."""
    seen: list[str] = []
    real = tip_checks.evaluate_delivered_checks_at

    async def counting(metadata, *, commit, **kwargs):
        seen.append(commit)
        return await real(metadata, commit=commit, **kwargs)

    monkeypatch.setattr(tip_checks, 'evaluate_delivered_checks_at', counting)
    return seen


def _sealed_dependency(task_id: str, *files: str, checks: tuple[dict, ...] = ()) -> dict:
    task = running(task_id, *files)
    if checks:
        task['metadata']['delivered_checks'] = list(checks)
    return task


def _dependent(task_id: str, *files: str, on: tuple[str, ...], **metadata: object) -> dict:
    task = pending(task_id, *files)
    task['dependencies'] = list(on)
    task['metadata'].update(metadata)
    return task


class TestRows6And7AStartBuiltOnASealedDependency:
    async def test_row_6_the_only_unfinished_dependency_is_sealed(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')

        await dispatch(rig, _dependent('D', 'd.py', on=('P',)), _sealed_dependency('P', 'p.py'))

        assert _built_on(rig, 'D') == [('P', DEPENDENCY)]
        assert acquired_rows(rig.store, 'D')[-1]['built_on'] == [{'task_id': 'P', 'kind': 'dependency'}]

    async def test_row_7_a_sealed_dependency_and_a_sealed_holder(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        rig.sealed('S', 'f.py')

        await dispatch(
            rig,
            _dependent('D', 'f.py', on=('P',)),
            _sealed_dependency('P', 'p.py'),
            running('S', 'f.py'),
        )

        assert _built_on(rig, 'D') == [('P', DEPENDENCY), ('S', LOCK)]


class TestRow8EveryUnfinishedDependencySealed:
    async def test_a_working_dependency_holds_the_dependent_until_it_seals(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P1', 'p1.py')
        rig.writer('P2', 'p2.py')
        tasks = (_sealed_dependency('P1', 'p1.py'), _sealed_dependency('P2', 'p2.py'))
        offer(rig.scheduler, _dependent('D', 'd.py', on=('P1', 'P2')), *tasks)

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.attempts.current('D') is None

        rig.seal('P2')
        await dispatch(rig, _dependent('D', 'd.py', on=('P1', 'P2')), *tasks)

        assert _built_on(rig, 'D') == [('P1', DEPENDENCY), ('P2', DEPENDENCY)]


class TestRow9AScriptCheckOnASealedDependency:
    async def test_the_dependent_is_refused_and_the_script_never_runs(
        self, schedulers: Schedulers, tmp_path, monkeypatch, repo,
    ):
        ran = tmp_path / 'script-ran'
        install_delivered_check_script(repo.root, 'scripts/cap.sh', f'#!/bin/sh\ntouch {ran}\n')
        rig = build_rig(schedulers, tmp_path, monkeypatch, project_root=repo.root)
        rig.sealed('P', 'p.py')
        offer(
            rig.scheduler,
            _dependent('D', 'd.py', on=('P',)),
            _sealed_dependency('P', 'p.py', checks=(script_check('cap', 'scripts/cap.sh'),)),
        )

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.current('D') is None
        assert rig.scheduler.queued_work_refusal('D') is QueuedWorkRefusal.DEPENDENCY_SCRIPT_CHECK
        assert not ran.exists()


class TestRow43ADependencysChecksAtItsTip:
    def _offer(self, rig: Rig, check: dict, *dependents: str) -> None:
        offer(
            rig.scheduler,
            *(_dependent(task_id, f'{task_id.lower()}.py', on=('P',)) for task_id in dependents),
            _sealed_dependency('P', 'p.py', checks=(check,)),
        )

    async def test_a_check_failing_at_the_tip_refuses_until_the_tip_moves(
        self, schedulers: Schedulers, tmp_path, monkeypatch, repo, evaluations,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch, project_root=repo.root)
        rig.sealed('P', 'p.py')
        self._offer(rig, grep_check(ABSENT_TOKEN), 'D')

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.attempts.current('D') is None
        assert rig.scheduler.queued_work_refusal('D') is QueuedWorkRefusal.DEPENDENCY_CHECK_FAILED
        assert evaluations == [repo.tip_sha]

        moved = repo.commit_on('task/P', 'src/added.py', f'{ABSENT_TOKEN}\n')
        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'D'
        assert _built_on(rig, 'D') == [('P', DEPENDENCY)]
        assert evaluations == [repo.tip_sha, moved]
        assert rig.scheduler.queued_work_refusal('D') is None

    async def test_a_reloaded_check_timeout_reaches_the_next_tip_read(
        self, schedulers: Schedulers, tmp_path, monkeypatch, repo,
    ):
        timeouts: list[float] = []
        real = tip_checks.evaluate_delivered_checks_at

        async def recording(metadata, *, check_timeout_secs, **kwargs):
            timeouts.append(check_timeout_secs)
            return await real(metadata, check_timeout_secs=check_timeout_secs, **kwargs)

        monkeypatch.setattr(tip_checks, 'evaluate_delivered_checks_at', recording)
        rig = build_rig(schedulers, tmp_path, monkeypatch, project_root=repo.root)
        rig.sealed('P', 'p.py')
        self._offer(rig, grep_check(ABSENT_TOKEN), 'D')
        started_with = rig.scheduler.config.delivered_checks.check_timeout_secs

        assert await rig.scheduler.acquire_next() is None

        reloaded = started_with + 17.0
        rig.scheduler.config.delivered_checks.check_timeout_secs = reloaded
        repo.commit_on('task/P', 'src/added.py', f'{ABSENT_TOKEN}\n')
        await rig.scheduler.acquire_next()

        assert timeouts == [started_with, reloaded]

    async def test_a_check_passing_at_the_tip_starts_and_is_kept_for_that_tip(
        self, schedulers: Schedulers, tmp_path, monkeypatch, repo, evaluations,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch, project_root=repo.root)
        rig.sealed('P', 'p.py')
        self._offer(rig, grep_check(MARKER_TOKEN), 'D')

        first = await rig.scheduler.acquire_next()

        assert first is not None and first.task_id == 'D'
        assert _built_on(rig, 'D') == [('P', DEPENDENCY)]

        self._offer(rig, grep_check(MARKER_TOKEN), 'E')
        second = await rig.scheduler.acquire_next()

        assert second is not None and second.task_id == 'E'
        assert _built_on(rig, 'E') == [('P', DEPENDENCY)]
        assert evaluations == [repo.tip_sha]

    async def test_an_unreadable_tip_refuses_as_unread(self, schedulers: Schedulers, tmp_path, monkeypatch, repo):
        rig = build_rig(schedulers, tmp_path, monkeypatch, project_root=repo.root)
        rig.sealed('Q', 'q.py')
        offer(
            rig.scheduler,
            _dependent('D', 'd.py', on=('Q',)),
            _sealed_dependency('Q', 'q.py', checks=(grep_check(MARKER_TOKEN),)),
        )

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.queued_work_refusal('D') is QueuedWorkRefusal.DEPENDENCY_CHECK_UNREAD

    async def test_with_the_delivered_check_kill_switch_off_the_tip_is_not_read(
        self, schedulers: Schedulers, tmp_path, monkeypatch, repo, evaluations,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch, project_root=repo.root)
        rig.scheduler.config.delivered_checks.enabled = False
        rig.sealed('P', 'p.py')
        self._offer(rig, grep_check(ABSENT_TOKEN), 'D')

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'D'
        assert evaluations == []


class TestADependentThatMayNotStartOnASealedDependency:
    @pytest.mark.parametrize(
        ('metadata', 'reason'),
        [
            ({'milestone': {'mode': 'dated', 'at': '2026-01-01T00:00:00+00:00'}}, QueuedWorkRefusal.HAS_MILESTONE),
            ({'task_kind': 'deterministic'}, QueuedWorkRefusal.NOT_CODE_TASK),
            ({'train': {'id': 'train-1'}}, QueuedWorkRefusal.TRAIN_MEMBER),
        ],
        ids=['milestone', 'deterministic', 'train-member'],
    )
    async def test_it_is_refused_with_its_reason(self, schedulers: Schedulers, tmp_path, monkeypatch, metadata, reason):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        offer(rig.scheduler, _dependent('D', 'd.py', on=('P',), **metadata), _sealed_dependency('P', 'p.py'))

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.current('D') is None
        assert rig.scheduler.queued_work_refusal('D') is reason


@pytest.mark.real_dispatch_row_refresh
class TestTheConfirmationOfAStartOnASealedDependency:
    @pytest.mark.parametrize('sealed', [True, False], ids=['sealed', 'not-sealed'])
    async def test_a_dependency_the_row_gained_refuses_the_start(
        self, schedulers: Schedulers, tmp_path, monkeypatch, sealed,
    ):
        """The re-read row also depends on Q, which the claim did not build on."""
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        snapshot = [_dependent('D', 'd.py', on=('P',)), _sealed_dependency('P', 'p.py')]
        if sealed:
            rig.sealed('Q', 'q.py')
            snapshot.append(_sealed_dependency('Q', 'q.py'))
        offer(rig.scheduler, *snapshot)
        store_rows(
            rig.scheduler,
            _dependent('D', 'd.py', on=('P', 'Q')),
            statuses={'P': 'in-progress', 'Q': 'in-progress' if sealed else 'pending'},
        )
        before = rig.scheduler.attempts.moment

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.moment > before
        assert rig.scheduler.attempts.current('D') is None
        assert not rig.scheduler.lock_table.is_held('D')

    async def test_a_dependency_done_by_the_re_read_still_dispatches(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        offer(rig.scheduler, _dependent('D', 'd.py', on=('P',)), _sealed_dependency('P', 'p.py'))
        store_rows(rig.scheduler, _dependent('D', 'd.py', on=('P',)), statuses={'P': 'done'})

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'D'

    async def test_a_switch_reloaded_off_mid_scan_refuses_the_dependent_without_raising(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        """The reload lands while W's claim is confirmed; W has gone, and D is claimed next."""
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        dependent = {**_dependent('D', 'd.py', on=('P',)), 'priority': 'low'}
        offer(rig.scheduler, pending('W', 'w.py', priority='high'), dependent, _sealed_dependency('P', 'p.py'))
        store_rows(rig.scheduler, statuses={'P': 'in-progress'})

        async def read_task(task_id: str):
            if task_id == 'W':
                rig.scheduler.config.early_start.enabled = False
                return TaskAbsent()
            return TaskFound(copy.deepcopy(dependent))

        rig.scheduler.read_task = AsyncMock(side_effect=read_task)

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.current('D') is None
        assert not rig.scheduler.lock_table.is_held('D')
        assert rig.scheduler.queued_work_refusal('D') is QueuedWorkRefusal.EARLY_START_OFF


class TestTodaysDependencyAnswersKept:
    async def test_with_the_switch_off_a_dependent_waits_on_its_sealed_dependency(
        self, schedulers: Schedulers, tmp_path, monkeypatch, repo, evaluations,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False, project_root=repo.root)
        rig.sealed('P', 'p.py')
        offer(
            rig.scheduler,
            _dependent('D', 'd.py', on=('P',)),
            _sealed_dependency('P', 'p.py', checks=(grep_check(MARKER_TOKEN),)),
        )

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.current('D') is None
        assert rig.scheduler.queued_work_refusal('D') is None
        assert evaluations == []

    async def test_park_gc_expires_the_park_of_a_dependent_of_a_sealed_dependency(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        rig.scheduler.lock_table.install_parks('D', ['d.py'], 'high')
        offer(rig.scheduler, _dependent('D', 'd.py', on=('P',)), _sealed_dependency('P', 'p.py'))

        await rig.scheduler.acquire_next()

        expired = [
            event['data']
            for event in rig.store.fetch_events_by_type(EventType.reservation_expired)
            if event['task_id'] == 'D'
        ]
        assert [data['reason'] for data in expired] == ['deps_unsatisfied']


class _Clock:
    """A monotonic clock a test moves by hand."""

    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


async def _widen(rig: Rig, files: list[str], *onto: str) -> BlastRadiusResult:
    """N runs on *files* and its refined plan also needs *onto*."""
    rig.scheduler.get_task = AsyncMock(return_value=running('N', *files))
    rig.scheduler.update_task = AsyncMock(return_value=True)
    widened = [*files, *onto]
    return await rig.scheduler.handle_blast_radius_expansion('N', files, widened, persist_files=widened)


class TestRow33AWideningOntoAKeySealedAttemptsHold:
    """N runs on a.py and its refined plan also needs *onto*; what refuses *onto* decides whether the requeue counts."""

    async def test_a_key_only_sealed_attempts_hold_requeues_without_a_count(self, schedulers: Schedulers, tmp_path, monkeypatch):
        clock = _Clock()
        rig = build_rig(schedulers, tmp_path, monkeypatch, time_source=clock)
        rig.sealed('S', 'g.py')
        await dispatch(rig, pending('N', 'a.py'), running('S', 'g.py'))
        attempt = rig.scheduler.attempts.current('N')
        assert attempt is not None
        status_writes = AsyncMock()
        monkeypatch.setattr(rig.scheduler, 'set_task_status', status_writes)

        result = await _widen(rig, ['a.py'], 'g.py')

        assert result == BlastRadiusResult(applied=False, counts_against_requeue_cap=False)
        status_writes.assert_awaited_with('N', 'pending')
        assert not rig.scheduler.lock_table.is_held('N')
        assert rig.scheduler.attempts.state(attempt) is AttemptState.ENDED

        clock.now += 1_000_000
        await dispatch(rig, pending('N', 'a.py', 'g.py'), running('S', 'g.py'))

        assert _built_on(rig, 'N') == [('S', LOCK)]

    async def test_a_full_key_writers_hold_counts(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.writer('W', 'two.py')
        rig.writer('V', 'two.py')
        await dispatch(rig, pending('N', 'a.py'))

        result = await _widen(rig, ['a.py'], 'two.py')

        assert not result.applied
        assert result.counts_against_requeue_cap is True

    async def test_a_writer_among_the_refusers_counts(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'g.py')
        rig.writer('W', 'w.py')
        await dispatch(rig, pending('N', 'a.py'))

        result = await _widen(rig, ['a.py'], 'g.py', 'w.py')

        assert not result.applied
        assert result.counts_against_requeue_cap is True

    async def test_a_writer_that_leaves_room_beside_a_sealed_holder_does_not_count(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        """On a two-holder key only the sealed holder refuses: built on it, N would fit beside the writer."""
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.writer('W', 'two.py')
        rig.sealed('S', 'two.py')
        await dispatch(rig, pending('N', 'a.py'))

        result = await _widen(rig, ['a.py'], 'two.py')

        assert result == BlastRadiusResult(applied=False, counts_against_requeue_cap=False)

    async def test_with_the_switch_off_a_sealed_holders_key_counts(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch, switch=False)
        rig.sealed('S', 'g.py')
        await dispatch(rig, pending('N', 'a.py'))

        result = await _widen(rig, ['a.py'], 'g.py')

        assert not result.applied
        assert result.counts_against_requeue_cap is True

    async def test_an_applied_result_cannot_be_uncounted(self):
        with pytest.raises(ValueError, match='counts'):
            BlastRadiusResult(applied=True, counts_against_requeue_cap=False)

    async def test_a_live_slot_widen_takes_the_free_keys_and_names_the_sealed_one(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'g.py')
        await dispatch(rig, pending('N', 'a.py'))
        status_writes = AsyncMock()
        monkeypatch.setattr(rig.scheduler, 'set_task_status', status_writes)

        taken = await rig.scheduler.acquire_uncontested('N', ['a.py', 'f.py', 'g.py'], reason='execute_widen')

        assert 'f.py' in taken.acquired and 'g.py' not in taken.acquired
        assert taken.contested == (Blocker('g.py', 'S', SEALED),)
        assert rig.scheduler.lock_table.is_held('N')
        status_writes.assert_not_awaited()


STORM_SENTINEL = '__queued_work_requeue_storm__:N'


def _storm_escalations(rig: Rig) -> list:
    queue = rig.scheduler.escalation_queue
    assert queue is not None
    return [esc for esc in queue.get_pending() if esc.task_id == STORM_SENTINEL]


def _counted_requeue(rig: Rig, task_id: str) -> None:
    rig.scheduler.record_requeue(
        task_id, phase='execute', reason='verify failed', detail='', run_id='run-1', cost_usd=0.0,
    )


class TestRow15TheStormEscape:
    """N's requeues that do not count, three in a row, offer it only ordinary starts until it next starts."""

    def _rig(self, schedulers: Schedulers, tmp_path, monkeypatch) -> Rig:
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.scheduler.config.early_start.requeue_streak_alert = 3
        rig.scheduler.escalation_queue = EscalationQueue(tmp_path / 'escalations')
        rig.sealed('S', 'f.py')
        return rig

    async def test_an_escaped_task_waits_for_an_ordinary_start_with_one_escalation(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        for _ in range(3):
            rig.scheduler.note_uncounted_requeue('N')
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.current('N') is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.STORM_ESCAPE
        [escalation] = _storm_escalations(rig)
        assert escalation.level == 1 and escalation.category == 'risk_identified'
        assert 'N' in escalation.summary and '3' in escalation.summary

        rig.scheduler.note_uncounted_requeue('N')
        assert len(_storm_escalations(rig)) == 1

        rig.scheduler.release('S')
        await dispatch(rig, pending('N', 'f.py'))

        assert rig.scheduler.lock_table.built_on_of('N') == ()
        assert _storm_escalations(rig) == []

        rig.scheduler.note_uncounted_requeue('N')
        rig.scheduler.note_uncounted_requeue('N')
        assert _storm_escalations(rig) == []

    async def test_a_counted_requeue_breaks_the_row(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        rig.scheduler.note_uncounted_requeue('N')
        rig.scheduler.note_uncounted_requeue('N')
        _counted_requeue(rig, 'N')
        rig.scheduler.note_uncounted_requeue('N')

        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))

        assert _built_on(rig, 'N') == [('S', LOCK)]
        assert _storm_escalations(rig) == []

    async def test_a_requeue_that_does_not_count_keeps_the_row(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        rig.scheduler.note_uncounted_requeue('N')
        rig.scheduler.note_uncounted_requeue('N')
        rig.scheduler.record_requeue(
            'N', phase='plan', reason='lock conflict', detail='', run_id='run-1', cost_usd=0.0,
            counts_against_cap=False,
        )
        rig.scheduler.note_uncounted_requeue('N')

        assert len(_storm_escalations(rig)) == 1

    async def test_clearing_the_requeue_count_drops_the_row(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        rig.scheduler.note_uncounted_requeue('N')
        rig.scheduler.note_uncounted_requeue('N')
        await rig.scheduler.clear_requeue_count('N')
        rig.scheduler.note_uncounted_requeue('N')

        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))

        assert _built_on(rig, 'N') == [('S', LOCK)]
        assert _storm_escalations(rig) == []

    async def test_an_escaped_dependent_of_a_sealed_dependency_is_not_a_candidate(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        for _ in range(3):
            rig.scheduler.note_uncounted_requeue('D')
        offer(rig.scheduler, _dependent('D', 'd.py', on=('P',)), _sealed_dependency('P', 'p.py'))

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.attempts.current('D') is None
        assert rig.scheduler.queued_work_refusal('D') is QueuedWorkRefusal.STORM_ESCAPE


STORM_ESCAPE_DEFECT = 'explore:20261206T004203:3'


class TestEveryEndOfAStormEscapeResolvesItsEscalation:
    """An open storm escalation exists exactly while its task is escaped, whichever way the escape ends."""

    def _rig(self, schedulers: Schedulers, tmp_path, monkeypatch) -> Rig:
        rig = build_rig(schedulers, tmp_path, monkeypatch, escalations=tmp_path / 'escalations')
        rig.scheduler.config.early_start.requeue_streak_alert = 3
        rig.sealed('S', 'f.py')
        return rig

    def _escape(self, rig: Rig) -> None:
        for _ in range(3):
            rig.scheduler.note_uncounted_requeue('N')
        assert len(_storm_escalations(rig)) == 1

    @pytest.mark.defect(STORM_ESCAPE_DEFECT)
    async def test_a_fresh_scheduler_closes_the_storm_escalation_a_restart_orphaned(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        left = EscalationQueue(tmp_path / 'escalations')
        file_sentinel_l1(left, storm_escape_l1('N', 3))
        file_sentinel_l1(left, SentinelL1('__other__', 'infra_issue', 'another condition', 'Held.', 'none'))

        rig = build_rig(schedulers, tmp_path, monkeypatch, escalations=tmp_path / 'escalations')

        assert _storm_escalations(rig) == []
        queue = rig.scheduler.escalation_queue
        assert queue is not None
        assert [esc.task_id for esc in queue.get_pending()] == ['__other__']

    @pytest.mark.defect(STORM_ESCAPE_DEFECT)
    async def test_clearing_an_escaped_tasks_requeue_count_resolves_its_escalation(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        self._escape(rig)

        await rig.scheduler.clear_requeue_count('N')

        assert _storm_escalations(rig) == []
        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))
        assert _built_on(rig, 'N') == [('S', LOCK)]

    @pytest.mark.defect(STORM_ESCAPE_DEFECT)
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_an_escaped_task_the_store_reports_finished_has_its_escalation_resolved(
        self, schedulers: Schedulers, tmp_path, monkeypatch, status,
    ):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        self._escape(rig)
        store_rows(rig.scheduler, statuses={'N': status})
        offer(rig.scheduler, running('S', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        assert _storm_escalations(rig) == []
        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))
        assert _built_on(rig, 'N') == [('S', LOCK)]

    async def test_an_escaped_task_absent_but_not_finished_keeps_its_escalation(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        self._escape(rig)
        store_rows(rig.scheduler, statuses={'N': 'infra-hold'})
        offer(rig.scheduler, running('S', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        assert len(_storm_escalations(rig)) == 1


class TestAStartRefusedByItsPlanIsNotLockContention:
    """An escaped N beside sealed S is refused STORM_ESCAPE by its plan, which is not a top-skip."""

    def _rig(self, schedulers: Schedulers, tmp_path, monkeypatch, **kwargs) -> Rig:
        rig = build_rig(schedulers, tmp_path, monkeypatch, **kwargs)
        rig.scheduler.config.early_start.requeue_streak_alert = 3
        return rig

    def _escape(self, rig: Rig, task_id: str) -> None:
        for _ in range(3):
            rig.scheduler.note_uncounted_requeue(task_id)

    def _holder_refusing_n(self, rig: Rig, refused_by: str) -> dict:
        """The running holder of f.py: sealed S beside an escaped N (its plan refuses), or writer W (its locks refuse)."""
        if refused_by == 'plan':
            rig.sealed('S', 'f.py')
            self._escape(rig, 'N')
            return running('S', 'f.py')
        rig.writer('W', 'f.py')
        return running('W', 'f.py')

    def _assert_n_bumped_only_if_contended(self, rig: Rig, refused_by: str) -> None:
        skipped = [
            event for event in rig.store.fetch_events_by_type(EventType.task_skipped)
            if event['task_id'] == 'N'
        ]
        assert bool(skipped) is (refused_by == 'locks')

    @pytest.mark.parametrize('refused_by', ['plan', 'locks'])
    async def test_the_scored_scan_never_skips_a_plan_refusal(
        self, schedulers: Schedulers, tmp_path, monkeypatch, refused_by,
    ):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        offer(rig.scheduler, self._holder_refusing_n(rig, refused_by), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        self._assert_n_bumped_only_if_contended(rig, refused_by)

    @pytest.mark.parametrize('refused_by', ['plan', 'locks'])
    async def test_a_lower_ranked_winner_never_skips_a_plan_refused_top(
        self, schedulers: Schedulers, tmp_path, monkeypatch, refused_by,
    ):
        rig = self._rig(schedulers, tmp_path, monkeypatch)
        offer(
            rig.scheduler,
            self._holder_refusing_n(rig, refused_by),
            pending('N', 'f.py', priority='high'),
            pending('M', 'm.py', priority='low'),
        )

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'M'
        self._assert_n_bumped_only_if_contended(rig, refused_by)

    @pytest.mark.defect('review:9939:b644cbd35628')
    @pytest.mark.parametrize('winner', [False, True], ids=['no-winner', 'lower-ranked-winner'])
    @pytest.mark.parametrize('pin', ['own', 'inherited'])
    @pytest.mark.parametrize('refused_by', ['plan', 'locks'])
    async def test_a_pinned_tier_top_its_plan_refuses_is_never_skipped_by_a_later_phase(
        self, schedulers: Schedulers, tmp_path, monkeypatch, refused_by, pin, winner,
    ):
        """N, the pinned-tier score-top, is refused in the pin phase; the scored phase that ends the tick must not skip it for a plan refusal.

        A lock-refused N passed over still accrues its skip: a pin changes
        nobody's fairness (plans/priority-at-later-gates-prd.md D6, task 9939).
        """
        tasks = [pending('N', 'f.py', priority='high')]
        if pin == 'own':
            rig = self._rig(schedulers, tmp_path, monkeypatch, pinned=('N',))
        else:
            rig = self._rig(schedulers, tmp_path, monkeypatch, pinned=('B',))
            dependent = pending('B', 'b.py', priority='high')
            dependent['dependencies'] = ['N']
            tasks.append(dependent)
        if winner:
            tasks.append(pending('M', 'm.py', priority='low'))
        offer(rig.scheduler, self._holder_refusing_n(rig, refused_by), *tasks)

        assignment = await rig.scheduler.acquire_next()

        if winner:
            assert assignment is not None and assignment.task_id == 'M'
        else:
            assert assignment is None
        self._assert_n_bumped_only_if_contended(rig, refused_by)

    async def test_a_pin_refused_by_its_plan_neither_reserves_nor_reports_blocked(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = self._rig(schedulers, tmp_path, monkeypatch, pinned=('P',))
        rig.sealed('S', 'f.py')
        self._escape(rig, 'P')
        offer(rig.scheduler, running('S', 'f.py'), pending('P', 'f.py', priority='medium'))

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.queued_work_refusal('P') is QueuedWorkRefusal.STORM_ESCAPE
        assert rig.scheduler.lock_table.snapshot_pin_reservations() == {}
        assert not rig.store.fetch_events_by_type(EventType.pin_blocked)

    @pytest.mark.defect('review:12881:b52aa0334970')
    async def test_a_pin_its_plan_refuses_keeps_its_reservation_and_its_head(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = self._rig(schedulers, tmp_path, monkeypatch, pinned=('P1', 'P2'))
        rig.scheduler.config.pin_reservation_max_active = 1
        rig.writer('W', 'f.py')
        rig.writer('V', 'g.py')
        offer(
            rig.scheduler,
            running('W', 'f.py'),
            running('V', 'g.py'),
            pending('P1', 'f.py', priority='medium'),
            pending('P2', 'g.py', priority='medium'),
        )

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.lock_table.snapshot_pin_reservations().keys() == {'P1'}

        rig.seal('W')
        self._escape(rig, 'P1')
        for _ in range(3):
            assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.queued_work_refusal('P1') is QueuedWorkRefusal.STORM_ESCAPE
        assert rig.scheduler.lock_table.snapshot_pin_reservations().keys() == {'P1'}
        churned = [
            event
            for event_type in (EventType.reservation_installed, EventType.reservation_expired)
            for event in rig.store.fetch_events_by_type(event_type)
            if event['task_id'] == 'P2'
        ]
        assert churned == []


class TestRow15TheStormEscapeOverRealCycles:
    """Each uncounted requeue follows a start, so the starts between them must not break the row."""

    async def test_three_widenings_onto_sealed_keys_escape_the_task(self, schedulers: Schedulers, tmp_path, monkeypatch):
        clock = _Clock()
        rig = build_rig(schedulers, tmp_path, monkeypatch, time_source=clock)
        rig.scheduler.config.early_start.requeue_streak_alert = 3
        rig.scheduler.escalation_queue = EscalationQueue(tmp_path / 'escalations')
        sealed_keys = {'S1': 'g.py', 'S2': 'h.py', 'S3': 'i.py'}
        for holder, key in sealed_keys.items():
            rig.sealed(holder, key)
        holders = [running(holder, key) for holder, key in sealed_keys.items()]
        files = ['a.py']

        for earlier, key in enumerate(sealed_keys.values()):
            await dispatch(rig, pending('N', *files), *holders)
            assert _built_on(rig, 'N') == [(built_on, LOCK) for built_on in list(sealed_keys)[:earlier]]
            assert _storm_escalations(rig) == []

            result = await _widen(rig, files, key)

            assert result == BlastRadiusResult(applied=False, counts_against_requeue_cap=False)
            rig.scheduler.record_requeue(
                'N', phase='plan', reason='lock conflict', detail='', run_id='run-1', cost_usd=0.0,
                counts_against_cap=result.counts_against_requeue_cap,
            )
            clock.now += 1_000_000
            files = [*files, key]

        offer(rig.scheduler, pending('N', *files), *holders)
        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.STORM_ESCAPE
        [escalation] = _storm_escalations(rig)
        assert escalation.level == 1 and '3' in escalation.summary


class _BaseRefusal(StrEnum):
    """A refusal reason of T5's own, as its base step records one."""

    BASE_CONFLICT = 'base_conflict'


class TestRememberedStartRefusals:
    def _remember(self, rig: Rig, *built_on: str, retry_after_secs: float | None = None) -> None:
        live = [rig.scheduler.attempts.current(task_id) for task_id in built_on]
        attempts = frozenset(attempt for attempt in live if attempt is not None)
        assert len(attempts) == len(built_on), live
        rig.scheduler.remember_start_refusal(
            'N', attempts, _BaseRefusal.BASE_CONFLICT, retry_after_secs=retry_after_secs,
        )

    async def test_a_refused_start_waits_until_the_attempt_is_resubmitted(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        self._remember(rig, 'S')
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.REMEMBERED_REFUSAL

        attempt = rig.scheduler.attempts.current('S')
        assert attempt is not None
        rig.scheduler.attempts.work(attempt)
        rig.scheduler.attempts.seal(attempt)
        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))

        assert _built_on(rig, 'N') == [('S', LOCK)]

    async def test_a_transient_refusal_lapses_on_the_clock(self, schedulers: Schedulers, tmp_path, monkeypatch):
        clock = _Clock()
        rig = build_rig(schedulers, tmp_path, monkeypatch, time_source=clock)
        rig.sealed('S', 'f.py')
        self._remember(rig, 'S', retry_after_secs=60)
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None

        clock.now += 61
        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))

        assert _built_on(rig, 'N') == [('S', LOCK)]

    async def test_a_different_set_of_attempts_is_a_different_start(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        rig.sealed('S2', 'g.py')
        self._remember(rig, 'S')

        await dispatch(rig, pending('N', 'f.py', 'g.py'), running('S', 'f.py'), running('S2', 'g.py'))

        assert _built_on(rig, 'N') == [('S', LOCK), ('S2', LOCK)]

    async def test_a_start_forgets_the_tasks_refusals(self, schedulers: Schedulers, tmp_path, monkeypatch):
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        self._remember(rig, 'S')
        await dispatch(rig, pending('N', 'x.py'), running('S', 'f.py'))
        rig.scheduler.release('N')

        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))

        assert _built_on(rig, 'N') == [('S', LOCK)]


# ---------------------------------------------------------------------------
# A task whose own commits conflict with main alone (task 14698, PRD 5.4):
# task/N's own commit rewrites f.py, which main also rewrote.
# ---------------------------------------------------------------------------


async def _conflicting_rig(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **rig_fields,
) -> tuple[ReplayScene, Rig]:
    scene = await build_conflicting_replay(await make_repo(tmp_path / 'repo'), name='N')
    rig = build_rig(schedulers, tmp_path, monkeypatch, project_root=scene.root, **rig_fields)
    return scene, rig


def _lifted_rows(rig: Rig) -> list[dict]:
    return [
        event['data']
        for event in rig.store.fetch_events_by_type(EventType.early_start_main_conflict_lifted)
        if event['task_id'] == 'N'
    ]


class TestAConflictWithMainAlone:
    async def test_holder_churn_never_re_offers_the_speculative_start(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        _, rig = await _conflicting_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        await rig.scheduler.note_replay_conflict('N')
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.MAIN_REPLAY_CONFLICT

        rig.scheduler.release('S')
        rig.sealed('S2', 'f.py')
        offer(rig.scheduler, running('S2', 'f.py'), pending('N', 'f.py'))

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.attempts.current('N') is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.MAIN_REPLAY_CONFLICT

    async def test_the_verdict_is_readable(self, schedulers: Schedulers, tmp_path, monkeypatch):
        scene, rig = await _conflicting_rig(schedulers, tmp_path, monkeypatch)

        await rig.scheduler.note_replay_conflict('N')

        verdict = rig.scheduler.queued_work_main_conflict('N')
        assert verdict is not None
        assert (verdict.branch, verdict.commit, verdict.paths) == ('task/N', scene.tip, (F_FILE,))
        assert rig.scheduler.queued_work_main_conflict('M') is None

    async def test_an_ordinary_start_is_still_given(self, schedulers: Schedulers, tmp_path, monkeypatch):
        _, rig = await _conflicting_rig(schedulers, tmp_path, monkeypatch)
        await rig.scheduler.note_replay_conflict('N')
        offer(rig.scheduler, pending('N', 'f.py'))

        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'N'
        assert assignment.built_on == ()

    async def test_another_task_still_starts_built_on_the_sealed_holder(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        _, rig = await _conflicting_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('S', 'f.py')
        await rig.scheduler.note_replay_conflict('N')

        await dispatch(
            rig, pending('M', 'f.py', priority='low'), pending('N', 'f.py'), running('S', 'f.py'),
        )

        assert _built_on(rig, 'M') == [('S', LOCK)]
        assert rig.scheduler.attempts.current('N') is None

    async def test_a_sealed_dependency_is_not_built_on_and_a_done_one_starts_it_ordinarily(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        _, rig = await _conflicting_rig(schedulers, tmp_path, monkeypatch)
        rig.sealed('P', 'p.py')
        await rig.scheduler.note_replay_conflict('N')
        offer(rig.scheduler, _dependent('N', 'n.py', on=('P',)), _sealed_dependency('P', 'p.py'))

        assert await rig.scheduler.acquire_next() is None
        assert rig.scheduler.attempts.current('N') is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.MAIN_REPLAY_CONFLICT

        rig.scheduler.release('P')
        offer(
            rig.scheduler, _dependent('N', 'n.py', on=('P',)),
            make_task('P', 'medium', ['p.py'], status='done'),
        )
        assignment = await rig.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == 'N'
        assert assignment.built_on == ()

    async def test_main_reverting_the_conflict_lifts_it_after_the_poll_and_forgets_refusals(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        clock = _Clock()
        scene, rig = await _conflicting_rig(schedulers, tmp_path, monkeypatch, time_source=clock)
        rig.sealed('S', 'f.py')
        await rig.scheduler.note_replay_conflict('N')
        s_attempt = rig.scheduler.attempts.current('S')
        assert s_attempt is not None
        rig.scheduler.remember_start_refusal(
            'N', frozenset({s_attempt}), _BaseRefusal.BASE_CONFLICT, retry_after_secs=None,
        )
        offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))
        assert await rig.scheduler.acquire_next() is None

        await commit_files(scene.root, {F_FILE: 'a\n'}, 'main reverts f.py')
        assert await rig.scheduler.acquire_next() is None
        assert _lifted_rows(rig) == []

        clock.now += rig.scheduler.config.early_start.settle_poll_secs
        await dispatch(rig, pending('N', 'f.py'), running('S', 'f.py'))

        assert [row['reason'] for row in _lifted_rows(rig)] == ['resolved']
        assert _built_on(rig, 'N') == [('S', LOCK)]
        assert rig.scheduler.queued_work_main_conflict('N') is None

    async def test_with_the_switch_off_no_refresh_runs_and_the_ordinary_start_is_given(
        self, schedulers: Schedulers, tmp_path, monkeypatch,
    ):
        clock = _Clock()
        scene, rig = await _conflicting_rig(
            schedulers, tmp_path, monkeypatch, switch=False, time_source=clock,
        )
        rig.sealed('S', 's.py')
        await rig.scheduler.note_replay_conflict('N')
        await commit_files(scene.root, {F_FILE: 'a\n'}, 'main reverts f.py')
        clock.now += rig.scheduler.config.early_start.settle_poll_secs

        await dispatch(rig, pending('N', 'f.py'), running('S', 's.py'))

        assert _lifted_rows(rig) == []
        assert rig.scheduler.queued_work_main_conflict('N') is not None
        assert rig.scheduler.attempts.current('N') is not None
