"""One report per (owner, check) a landing flipped from DELIVERED to FAILED.

The landing is real git (a branch tip carrying the marker file, then a commit moving it away);
the task store is a recording fake and the escalation queue is a real one on tmp_path.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pytest
from _delivered_check_fixtures import MARKER_PATH, MARKER_TOKEN, MarkerRepo
from escalation.queue import EscalationQueue
from shared.task_statuses import ACTIVE, TERMINAL

from orchestrator import delivered_check_flip_report as flip_report
from orchestrator.delivered_check_flip_report import (
    owners_with_open_dependents,
    read_check_owners,
    report_check_flips,
)
from orchestrator.delivered_check_flips import CheckOwner
from orchestrator.delivered_check_owner import verify_check_owner

pytestmark = pytest.mark.medium

BRANCH = 'task/P'
CATEGORY = 'delivered_check_flipped'


def _scoped_grep(name: str = 'tree-check-variant') -> dict[str, Any]:
    return {'name': name, 'kind': 'grep', 'pattern': MARKER_TOKEN, 'paths': [MARKER_PATH], 'expect': 'present'}


_OPEN_TASKS = [
    {'id': 20, 'status': 'pending', 'dependencies': [8810]},
    {'id': 21, 'status': 'blocked', 'dependencies': ['8810', '9']},
    {'id': 22, 'status': 'deferred', 'dependencies': [{'id': 8810}]},
]


def _owner_rows(*checks: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {'id': 8810, 'status': 'done', 'metadata': {'delivered_checks': list(checks or (_scoped_grep(),))}},
        {'id': 9, 'status': 'done', 'metadata': {}},
    ]


class _Store:
    """A task store answering the two projected reads; *fail_call* makes that call fail."""

    def __init__(
        self,
        open_tasks: list[dict[str, Any]],
        owner_rows: list[dict[str, Any]],
        *,
        fail_call: int | None = None,
        raises: bool = False,
    ) -> None:
        self.open_tasks = open_tasks
        self.owner_rows = owner_rows
        self.fail_call = fail_call
        self.raises = raises
        self.calls: list[dict[str, Any]] = []

    async def get_tasks(
        self,
        *,
        statuses: Iterable[str] | None = None,
        ids: Iterable[str] | None = None,
        fields: Iterable[str] | None = None,
        distinguish_failure: bool = False,
    ) -> list[dict] | None:
        call = {
            'statuses': None if statuses is None else set(statuses),
            'ids': None if ids is None else list(ids),
            'fields': None if fields is None else list(fields),
            'distinguish_failure': distinguish_failure,
        }
        self.calls.append(call)
        if self.raises:
            raise RuntimeError('store down')
        if self.fail_call == len(self.calls):
            return None
        if call['ids'] is None:
            return list(self.open_tasks)
        return [row for row in self.owner_rows if str(row['id']) in call['ids']]


@pytest.fixture
def repo(tmp_path: Path) -> MarkerRepo:
    return MarkerRepo(tmp_path / 'repo', branch=BRANCH)


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _move(repo: MarkerRepo) -> str:
    return repo.move_on(BRANCH, MARKER_PATH, 'src/elsewhere.py')


async def _report(
    repo: MarkerRepo, store: _Store, escalations: EscalationQueue | None, head: str,
):
    return await report_check_flips(
        merging_task_id='12463',
        base_sha=repo.tip_sha,
        head_sha=head,
        tasks=store,
        escalations=escalations,
        project_root=repo.root,
        check_timeout_secs=30,
    )


class TestOwnersWithOpenDependents:
    def test_joins_each_declaring_terminal_owner_to_its_open_dependents(self) -> None:
        owners = owners_with_open_dependents(_OPEN_TASKS, _owner_rows())

        assert owners == (
            CheckOwner('8810', {'delivered_checks': [_scoped_grep()]}, ('20', '21', '22')),
        )

    def test_a_non_terminal_owner_row_is_dropped(self) -> None:
        rows = [{'id': 8810, 'status': 'in-progress', 'metadata': {'delivered_checks': [_scoped_grep()]}}]

        assert owners_with_open_dependents(_OPEN_TASKS, rows) == ()

    def test_an_owner_with_no_open_dependent_is_dropped(self) -> None:
        rows = [{'id': 77, 'status': 'done', 'metadata': {'delivered_checks': [_scoped_grep()]}}]

        assert owners_with_open_dependents(_OPEN_TASKS, rows) == ()

    def test_string_metadata_is_decoded(self) -> None:
        rows = [{'id': 8810, 'status': 'done', 'metadata': '{"delivered_checks": [{"name": "c", "kind": "grep", "pattern": "x"}]}'}]

        owners = owners_with_open_dependents(_OPEN_TASKS, rows)

        assert [owner.task_id for owner in owners] == ['8810']
        assert owners[0].metadata['delivered_checks'][0]['name'] == 'c'


@pytest.mark.asyncio
class TestReadCheckOwners:
    async def test_reads_open_tasks_then_the_referenced_terminal_owners(self) -> None:
        store = _Store(_OPEN_TASKS, _owner_rows())

        owners = await read_check_owners(store)

        assert owners is not None
        assert [owner.task_id for owner in owners] == ['8810']
        first, second = store.calls
        assert first['statuses'] == set(ACTIVE)
        assert set(first['fields']) == {'id', 'status', 'dependencies'}
        assert first['distinguish_failure'] is True
        assert second['statuses'] == set(TERMINAL)
        assert sorted(second['ids']) == ['8810', '9']
        assert {'metadata.delivered_checks', 'metadata.prd_path'} <= set(second['fields'])
        assert second['distinguish_failure'] is True

    @pytest.mark.parametrize('fail_call', [1, 2])
    async def test_a_failed_read_returns_none(self, fail_call: int) -> None:
        assert await read_check_owners(_Store(_OPEN_TASKS, _owner_rows(), fail_call=fail_call)) is None

    async def test_no_dependency_ids_means_no_second_read(self) -> None:
        store = _Store([{'id': 20, 'status': 'pending', 'dependencies': []}], _owner_rows())

        assert await read_check_owners(store) == ()
        assert len(store.calls) == 1


@pytest.mark.asyncio
class TestReportCheckFlips:
    async def test_a_flip_files_one_owner_record_naming_every_dependent(
        self, repo: MarkerRepo, queue: EscalationQueue,
    ) -> None:
        base = repo.tip_sha
        head = _move(repo)

        flips = await _report(repo, _Store(_OPEN_TASKS, _owner_rows()), queue, head)

        assert len(flips) == 1
        records = queue.get_by_task('8810', status='pending')
        assert len(records) == 1
        record = records[0]
        assert record.task_id == '8810'
        assert record.level == 1
        assert record.category == CATEGORY
        assert record.agent_role == 'orchestrator-check-flip'
        assert record.delivered_check_owner == {
            'task_id': '8810', 'check_name': 'tree-check-variant', 'sidecar': None,
        }
        assert '12463' in record.summary
        assert '8810' in record.summary
        assert 'tree-check-variant' in record.summary
        for needle in (
            '12463', base[:12], head[:12], MARKER_TOKEN, MARKER_PATH,
            'Open dependents: task 20, task 21, task 22.', 'Declared in:',
        ):
            assert needle in record.detail, needle
        assert 'stale' not in (record.summary + record.detail).lower()

    async def test_a_repeated_landing_files_nothing_new(
        self, repo: MarkerRepo, queue: EscalationQueue,
    ) -> None:
        head = _move(repo)
        store = _Store(_OPEN_TASKS, _owner_rows())

        await _report(repo, store, queue, head)
        await _report(repo, store, queue, head)

        assert len(queue.get_by_task('8810', status='pending')) == 1

    async def test_overlapping_reports_that_both_reach_owner_verification_file_one_record(
        self, repo: MarkerRepo, queue: EscalationQueue, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        head = _move(repo)
        both_verifying = threading.Barrier(2, timeout=30)

        def verify_once_both_arrive(owner: Any, **kwargs: Any) -> Any:
            both_verifying.wait()
            return verify_check_owner(owner, **kwargs)

        monkeypatch.setattr(flip_report, 'verify_check_owner', verify_once_both_arrive)

        await asyncio.gather(*(
            _report(repo, _Store(_OPEN_TASKS, _owner_rows()), queue, head) for _ in range(2)
        ))

        assert len(queue.get_by_task('8810', status='pending')) == 1

    async def test_two_flipped_checks_of_one_owner_file_two_records(
        self, repo: MarkerRepo, queue: EscalationQueue,
    ) -> None:
        head = _move(repo)
        rows = _owner_rows(_scoped_grep('first'), _scoped_grep('second'))

        await _report(repo, _Store(_OPEN_TASKS, rows), queue, head)

        records = queue.get_by_task('8810', status='pending')
        assert sorted(r.delivered_check_owner['check_name'] for r in records if r.delivered_check_owner) == [
            'first', 'second',
        ]

    async def test_a_non_flipping_landing_files_nothing(
        self, repo: MarkerRepo, queue: EscalationQueue,
    ) -> None:
        head = repo.commit_on(BRANCH, 'README.md', '# changed\n')

        assert await _report(repo, _Store(_OPEN_TASKS, _owner_rows()), queue, head) == ()
        assert queue.get_pending() == []

    @pytest.mark.parametrize('store_kwargs', [{'fail_call': 1}, {'fail_call': 2}, {'raises': True}])
    async def test_a_store_failure_files_nothing_and_does_not_raise(
        self, repo: MarkerRepo, queue: EscalationQueue, store_kwargs: dict[str, Any],
    ) -> None:
        head = _move(repo)

        assert await _report(repo, _Store(_OPEN_TASKS, _owner_rows(), **store_kwargs), queue, head) == ()
        assert queue.get_pending() == []

    async def test_no_escalation_queue_still_returns_the_flips(self, repo: MarkerRepo) -> None:
        head = _move(repo)

        flips = await _report(repo, _Store(_OPEN_TASKS, _owner_rows()), None, head)

        assert [flip.check_name for flip in flips] == ['tree-check-variant']
