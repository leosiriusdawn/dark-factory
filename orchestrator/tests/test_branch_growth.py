"""The ``_branch_growth`` plan body record and its due rule (task 5732).

The record says how many of the task's own commits an architect last reviewed
the plan against, and how many growth-triggered revalidations the task may
still spend. These tests drive the module's public surface on the filesystem
only, with no git.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from orchestrator.artifacts import PlanConfirmation, PlanState, TaskArtifacts
from orchestrator.branch_growth import (
    BRANCH_GROWTH_KEY,
    BranchGrowth,
    BranchTouched,
    GrowthFiring,
    RevalidationTrigger,
    branch_growth_of,
    stamp_branch_growth,
)

_PLAN = {
    'task_id': '42',
    'title': 'T',
    'files': ['pkg/a.py'],
    'steps': [
        {'id': 'step-1', 'type': 'test', 'description': 'red', 'status': 'done', 'commit': 'abc'},
        {'id': 'step-2', 'type': 'impl', 'description': 'green', 'status': 'pending'},
    ],
}


@pytest.fixture()
def artifacts(tmp_path: Path) -> TaskArtifacts:
    ta = TaskArtifacts(tmp_path)
    ta.init('42', 'T', 'd')
    ta.write_plan(json.loads(json.dumps(_PLAN)))
    plan = ta.read_plan_model()
    assert plan is not None
    ta.write_plan_model(plan.confirmed(at=datetime.now(UTC).isoformat(), by=PlanConfirmation.ARCHITECT))
    return ta


class TestFromPlan:
    def test_an_absent_record_is_the_default(self):
        record = BranchGrowth.from_plan({})

        assert record == BranchGrowth(reviewed_at_commits=0, remaining=1)

    def test_the_record_is_read_from_the_body_key(self):
        plan = {BRANCH_GROWTH_KEY: {'reviewed_at_commits': 7, 'remaining': 0}}

        assert BranchGrowth.from_plan(plan) == BranchGrowth(reviewed_at_commits=7, remaining=0)

    def test_round_trips_through_its_mapping(self):
        record = BranchGrowth(reviewed_at_commits=12, remaining=1)

        assert BranchGrowth.from_plan({BRANCH_GROWTH_KEY: record.to_mapping()}) == record

    @pytest.mark.parametrize(
        ('stored', 'named'),
        [
            ({'reviewed_at_commits': -1, 'remaining': 1}, 'reviewed_at_commits.*-1'),
            ({'reviewed_at_commits': True, 'remaining': 1}, 'reviewed_at_commits.*True'),
            ({'reviewed_at_commits': 3, 'remaining': '1'}, "remaining.*'1'"),
            ({'reviewed_at_commits': 3}, 'remaining'),
            (['not', 'a', 'mapping'], BRANCH_GROWTH_KEY),
        ],
    )
    def test_a_malformed_record_raises_naming_what_is_wrong(self, stored: object, named: str):
        with pytest.raises(ValueError, match=named):
            BranchGrowth.from_plan({BRANCH_GROWTH_KEY: stored})

    def test_the_constructor_is_the_one_validity_check(self):
        with pytest.raises(ValueError, match='remaining.*-2'):
            BranchGrowth(reviewed_at_commits=0, remaining=-2)


class TestFiring:
    def test_fires_once_the_own_work_has_grown_by_the_threshold(self):
        firing = BranchGrowth(reviewed_at_commits=4, remaining=1).firing(branch_commits=24, threshold=20)

        assert firing == GrowthFiring(branch_commits=24, reviewed_at_commits=4, threshold=20)
        assert firing is not None
        assert firing.grown == 20

    def test_event_data_is_json_able(self):
        firing = GrowthFiring(branch_commits=27, reviewed_at_commits=4, threshold=20)

        data = firing.event_data()

        assert json.loads(json.dumps(data)) == {
            'branch_commits': 27, 'reviewed_at_commits': 4, 'threshold': 20, 'grown': 23,
        }

    @pytest.mark.parametrize(
        ('record', 'branch_commits', 'threshold'),
        [
            pytest.param(BranchGrowth(0, 1), 100, 0, id='disabled'),
            pytest.param(BranchGrowth(0, 0), 100, 20, id='allowance-spent'),
            pytest.param(BranchGrowth(4, 1), 23, 20, id='one-short'),
            pytest.param(BranchGrowth(30, 1), 12, 5, id='rebase-dropped-commits'),
        ],
    )
    def test_does_not_fire(self, record: BranchGrowth, branch_commits: int, threshold: int):
        assert record.firing(branch_commits=branch_commits, threshold=threshold) is None


class TestTransitions:
    def test_spent_decrements_without_mutating(self):
        record = BranchGrowth(reviewed_at_commits=3, remaining=1)

        spent = record.spent()

        assert spent == BranchGrowth(reviewed_at_commits=3, remaining=0)
        assert record.remaining == 1

    def test_spent_refuses_to_go_below_zero(self):
        with pytest.raises(ValueError, match='remaining.*-1'):
            BranchGrowth(reviewed_at_commits=3, remaining=0).spent()

    def test_reviewed_at_sets_the_baseline(self):
        assert BranchGrowth(3, 0).reviewed_at(27) == BranchGrowth(reviewed_at_commits=27, remaining=0)

    @pytest.mark.parametrize('remaining', [0, 1])
    def test_regranted_never_stockpiles(self, remaining: int):
        regranted = BranchGrowth(5, remaining).regranted()

        assert regranted == BranchGrowth(reviewed_at_commits=5, remaining=1)
        assert regranted.regranted() == regranted


class TestStampBranchGrowth:
    def test_applies_the_transform_and_returns_the_new_record(self, artifacts: TaskArtifacts):
        first = stamp_branch_growth(artifacts, BranchGrowth.spent)
        second = stamp_branch_growth(artifacts, lambda g: g.reviewed_at(9))

        assert first == BranchGrowth(reviewed_at_commits=0, remaining=0)
        assert second == BranchGrowth(reviewed_at_commits=9, remaining=0)
        assert artifacts.read_plan()[BRANCH_GROWTH_KEY] == {'reviewed_at_commits': 9, 'remaining': 0}

    def test_steps_files_and_confirmation_are_untouched(self, artifacts: TaskArtifacts):
        before = artifacts.read_plan_model()
        assert before is not None and before.state is PlanState.CONFIRMED
        before_doc = artifacts.read_plan()

        stamp_branch_growth(artifacts, BranchGrowth.spent)

        after = artifacts.read_plan_model()
        after_doc = artifacts.read_plan()
        assert after is not None and after.state is PlanState.CONFIRMED
        assert after_doc['steps'] == before_doc['steps']
        assert after_doc['files'] == before_doc['files']
        assert after_doc['_finalized_at'] == before_doc['_finalized_at']

    def test_no_plan_means_none_and_nothing_written(self, tmp_path: Path):
        ta = TaskArtifacts(tmp_path / 'other')
        ta.init('7', 'T', 'd')
        plan_path = ta.artifact_path('plan.json')

        assert stamp_branch_growth(ta, BranchGrowth.spent) is None
        assert not plan_path.exists()


class TestBranchGrowthOf:
    def test_a_well_formed_record_is_carried(self):
        stored = {'reviewed_at_commits': 4, 'remaining': 0}

        assert branch_growth_of({BRANCH_GROWTH_KEY: stored}) == {BRANCH_GROWTH_KEY: stored}

    @pytest.mark.parametrize(
        'plan',
        [{}, {BRANCH_GROWTH_KEY: {'reviewed_at_commits': -3, 'remaining': 1}}, {BRANCH_GROWTH_KEY: 'x'}],
        ids=['absent', 'negative', 'not-a-mapping'],
    )
    def test_an_absent_or_malformed_record_is_dropped(self, plan: dict):
        assert branch_growth_of(plan) == {}


class TestValues:
    def test_the_trigger_values(self):
        assert {t.value for t in RevalidationTrigger} == {'requeue', 'growth'}
        assert RevalidationTrigger.GROWTH == 'growth'

    def test_read_and_unreadable_are_distinguishable(self):
        read = BranchTouched.read(('pkg/a.py', 'pkg/b.py'))
        unreadable = BranchTouched.unreadable('CalledProcessError: rc=128')

        assert read.files == ('pkg/a.py', 'pkg/b.py')
        assert read.unreadable_reason is None
        assert unreadable.files == ()
        assert unreadable.unreadable_reason == 'CalledProcessError: rc=128'
        assert read != unreadable
        assert BranchTouched.read(()) != BranchTouched.unreadable('')

    def test_an_unreadable_set_carries_no_files(self):
        with pytest.raises(ValueError, match='unreadable'):
            BranchTouched(files=('pkg/a.py',), unreadable_reason='CalledProcessError: rc=128')
