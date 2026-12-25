"""The searched range: main's first-parent advances between a file's last green and its first red, over real git
and a real schedule store seeded through state.record_move."""
from __future__ import annotations

from datetime import UTC, datetime

import pytest
from _merge_test_schedule_fixtures import SchedRepo
from _scene_git import git

from orchestrator.merge_lane.causing_landing import Candidate, landing_candidates
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule.state import ScheduleStore, record_move
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = pytest.mark.medium

NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
F = 'A/tests/test_a.py'


def land(repo: SchedRepo, subject: str, content: str) -> str:
    """A --no-ff merge of a side commit into main with *subject*; returns the merge commit."""
    side = repo.branch_commit({'A/src/a.py': content})
    git(repo.root, 'merge', '--no-ff', '-q', '-m', subject, side)
    return repo.head()


@pytest.fixture
def repo(tmp_path) -> SchedRepo:
    return SchedRepo.init(tmp_path / 'repo', {F: 'def test_a():\n    pass\n', 'A/src/a.py': 'X = 0\n'})


@pytest.fixture
def store(tmp_path) -> ScheduleStore:
    return ScheduleStore(tmp_path / 's.db')


async def candidates(repo: SchedRepo, store: ScheduleStore, last_green: str, first_red: str):
    return await landing_candidates(
        repo.root, store, last_green_sha=last_green, first_red_sha=first_red, file=F, branch_prefix='task/',
        main_branch='main',
    )


async def record(store: ScheduleStore, repo: SchedRepo, tip: str, run_key: str) -> None:
    await record_move(
        store, GitCli(repo.root, 'main'), tip, members=1, run_key=run_key, mode=Mode.LOG, selection=None, now=NOW,
        config=MergeTestScheduleConfig(),
    )


@pytest.mark.asyncio
class TestLandingCandidates:
    async def test_the_advances_come_oldest_first_with_last_green_excluded_and_first_red_included(self, repo, store):
        last_green = repo.head()
        first = land(repo, 'Merge task/101 into main', 'X = 1\n')
        direct = repo.commit({'A/src/a.py': 'X = 2\n'}, message='fix typo')
        second = land(repo, 'Merge task/102 into main', 'X = 3\n')
        first_red = land(repo, 'Merge task/103 into main', 'X = 4\n')

        found = await candidates(repo, store, last_green, first_red)

        assert found is not None
        assert [candidate.sha for candidate in found] == [first, direct, second, first_red]
        assert [candidate.task_id for candidate in found] == ['101', None, '102', '103']
        assert [candidate.via_lane for candidate in found] == [True, False, True, True]

    async def test_left_out_is_false_for_a_recorded_move_and_unknown_for_an_unrecorded_one(self, repo, store):
        last_green = repo.head()
        first = land(repo, 'Merge task/101 into main', 'X = 1\n')
        await record(store, repo, first, 'k1')
        first_red = land(repo, 'Merge task/102 into main', 'X = 2\n')

        found = await candidates(repo, store, last_green, first_red)

        assert found == (
            Candidate(sha=first, task_id='101', via_lane=True, file_left_out=False),
            Candidate(sha=first_red, task_id='102', via_lane=True, file_left_out=None),
        )

    async def test_a_last_green_that_is_not_an_ancestor_is_no_range(self, repo, store):
        base = repo.head()
        first_red = land(repo, 'Merge task/101 into main', 'X = 1\n')
        elsewhere = repo.branch_commit({'A/src/a.py': 'Y = 1\n'}, parent=base)

        assert await candidates(repo, store, elsewhere, first_red) is None

    async def test_an_unknown_sha_is_no_range(self, repo, store):
        first_red = land(repo, 'Merge task/101 into main', 'X = 1\n')

        assert await candidates(repo, store, 'f' * 40, first_red) is None

    @pytest.mark.parametrize('subject', ['Merge task/104 into develop', 'Merge feature/104 into main'])
    async def test_a_merge_into_another_branch_or_of_another_prefix_is_not_the_lane(self, repo, store, subject):
        last_green = repo.head()
        first_red = land(repo, subject, 'X = 1\n')

        found = await candidates(repo, store, last_green, first_red)

        assert found == (Candidate(sha=first_red, task_id=None, via_lane=False, file_left_out=None),)
