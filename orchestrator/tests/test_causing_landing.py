"""The search for the causing landing and its classing (plans/rotating-merge-test-schedule-prd.md §6.8, §6.13 K11).

Every tree is one call of the injected ControlRunner; git, config and module configs are opaque to it.
"""
from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Sequence
from typing import Any

import pytest
from _known_red_fakes import ByShaRunner, file_check

from orchestrator.merge_lane.causing_landing import (
    Candidate,
    LandingSearch,
    SearchRun,
    UnsettledReason,
    classify,
    find_causing_landing,
)
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeProblem
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_test_schedule.leaks import LeakClass

FILE = 'pkg/tests/test_probe.py'
T = file_check('t')
U = file_check('u')
L = 'a' * 40
SHAS = tuple(str(n) * 40 for n in range(1, 6))
FIRST_RED = SHAS[-1]
BUDGET = 600.0
OPAQUE: Any = None


def lane(sha: str, task_id: str, left_out: bool | None = True) -> Candidate:
    return Candidate(sha=sha, task_id=task_id, via_lane=True, file_left_out=left_out)


LANE = tuple(lane(sha, str(100 + n)) for n, sha in enumerate(SHAS, 1))


def red_from(position: int, checks: Sequence[FileCheck] = (T,)) -> dict[str, frozenset[str]]:
    """*checks* fail twice on candidate *position* (1-based) and every later one."""
    return {sha: frozenset(check.test_id for check in checks) for sha in SHAS[position - 1:]}


async def search(
    runner: ByShaRunner,
    *,
    candidates: Sequence[Candidate] | None = LANE,
    last_green: str | None = L,
    first_red: str = FIRST_RED,
    checks: Sequence[FileCheck] = (T,),
) -> LandingSearch:
    return await find_causing_landing(
        OPAQUE, OPAQUE, {}, episode_id='e1', file=FILE, last_green_sha=last_green, first_red_sha=first_red,
        checks=checks, candidates=candidates, tree_budget_secs=BUDGET, run=runner,
    )


NEVER_PRODUCED = {LeakClass.PENDING, LeakClass.CACHE_REPLAY}


def classed(found: LandingSearch) -> LeakClass:
    cls = classify(found)
    assert cls not in NEVER_PRODUCED
    return cls


@pytest.mark.asyncio
class TestTheSearch:
    async def test_scenario_36_names_the_third_landing_in_at_most_four_trees(self):
        runner = ByShaRunner(red_from(3))

        found = await search(runner)

        assert found.cause == LANE[2]
        assert len(runner.calls) <= 4
        assert all(budget == BUDGET for _, _, budget in runner.calls)
        assert runner.shas[0] == L
        assert found.left_endpoint is CheckStatus.PASS
        assert [run.sha for run in found.runs] == runner.shas
        assert found.unsettled_reason is None
        assert classed(found) is LeakClass.SCHEDULE

    @pytest.mark.parametrize('position', [1, 2, 3, 4, 5, None])
    async def test_scenario_36_five_landings_never_take_more_than_four_trees(self, position):
        runner = ByShaRunner({} if position is None else red_from(position))

        found = await search(runner)

        assert len(found.runs) <= 4
        assert len(runner.calls) == len(found.runs)
        if position is None:
            assert found.cause is None
            assert found.unsettled_reason is UnsettledReason.NOT_REPRODUCED
        else:
            assert found.cause == LANE[position - 1]
            assert classed(found) is LeakClass.SCHEDULE

    async def test_scenario_37_a_a_failing_left_end_is_environment(self):
        runner = ByShaRunner({L: {T.test_id}, **red_from(1)})

        found = await search(runner)

        assert runner.shas == [L]
        assert found.cause is None
        assert found.left_endpoint is CheckStatus.FAIL
        assert classed(found) is LeakClass.ENVIRONMENT

    async def test_scenario_37_a_a_flaky_left_end_is_inconclusive_not_environment(self):
        runner = ByShaRunner(red_from(1), flaky_at={L: {T.test_id}})

        found = await search(runner)

        assert runner.shas == [L]
        assert found.cause is None
        assert found.unsettled_reason is UnsettledReason.LEFT_END_INCONCLUSIVE
        assert classed(found) is LeakClass.UNSETTLED

    async def test_scenario_37_a_a_left_end_with_a_problem_is_inconclusive(self):
        runner = ByShaRunner(red_from(1), problem_at={L: TreeProblem.PROVISION_FAILED})

        found = await search(runner)

        assert found.unsettled_reason is UnsettledReason.LEFT_END_INCONCLUSIVE
        assert classed(found) is LeakClass.UNSETTLED

    async def test_scenario_37_b_a_cause_that_is_a_direct_commit_is_direct_commit(self):
        direct = Candidate(sha=SHAS[2], task_id=None, via_lane=False, file_left_out=None)
        candidates = (*LANE[:2], direct, *LANE[3:])

        found = await search(ByShaRunner(red_from(3)), candidates=candidates)

        assert found.cause == direct
        assert classed(found) is LeakClass.DIRECT_COMMIT

    @pytest.mark.parametrize(('left_out', 'expected'), [(False, LeakClass.RAN_AND_PASSED), (None, LeakClass.UNSETTLED)])
    async def test_scenario_37_c_a_cause_whose_move_left_nothing_out_is_never_schedule(self, left_out, expected):
        candidates = tuple(dataclasses.replace(candidate, file_left_out=left_out) for candidate in LANE)

        found = await search(ByShaRunner(red_from(2)), candidates=candidates)

        assert found.cause == candidates[1]
        assert classed(found) is expected

    async def test_scenario_30_a_check_passing_everywhere_now_is_unsettled_with_no_cause(self):
        runner = ByShaRunner()

        found = await search(runner)

        assert FIRST_RED in runner.shas
        assert found.cause is None
        assert found.unsettled_reason is UnsettledReason.NOT_REPRODUCED
        assert classed(found) is LeakClass.UNSETTLED

    async def test_a_tree_problem_mid_bisection_stops_the_search(self):
        runner = ByShaRunner(red_from(1), problem_at={SHAS[2]: TreeProblem.OVER_BUDGET})

        found = await search(runner)

        assert runner.shas == [L, SHAS[2]]
        assert found.cause is None
        assert found.unsettled_reason is UnsettledReason.TREE_INCONCLUSIVE
        assert classed(found) is LeakClass.UNSETTLED

    async def test_no_last_green_runs_no_tree(self):
        runner = ByShaRunner(red_from(1))

        found = await search(runner, last_green=None)

        assert runner.calls == []
        assert found.runs == ()
        assert found.left_endpoint is None
        assert found.unsettled_reason is UnsettledReason.NO_LAST_GREEN
        assert classed(found) is LeakClass.UNSETTLED

    async def test_no_candidates_is_no_candidates(self):
        found = await search(ByShaRunner(red_from(1)), candidates=())

        assert found.cause is None
        assert found.unsettled_reason is UnsettledReason.NO_CANDIDATES
        assert classed(found) is LeakClass.UNSETTLED

    async def test_no_range_runs_no_tree(self):
        runner = ByShaRunner(red_from(1))

        found = await search(runner, candidates=None)

        assert runner.calls == []
        assert found.unsettled_reason is UnsettledReason.NO_RANGE
        assert classed(found) is LeakClass.UNSETTLED

    async def test_a_runner_that_raises_is_unsettled_and_nothing_escapes(self):
        runner = ByShaRunner(red_from(1), raise_at={SHAS[2]: RuntimeError('worktree gone')})

        found = await search(runner)

        assert found.cause is None
        assert found.unsettled_reason is UnsettledReason.TREE_INCONCLUSIVE
        assert classed(found) is LeakClass.UNSETTLED

    async def test_a_runner_cancelled_propagates(self):
        runner = ByShaRunner(red_from(1), raise_at={SHAS[2]: asyncio.CancelledError()})

        with pytest.raises(asyncio.CancelledError):
            await search(runner)

    async def test_a_commit_is_red_when_any_check_of_the_file_failed_twice(self):
        runner = ByShaRunner({sha: {U.test_id} for sha in SHAS[3:]})

        found = await search(runner, checks=(T, U))

        assert found.cause == LANE[3]
        assert all(checks == (T, U) for _, checks, _ in runner.calls)

    async def test_absent_on_an_interior_candidate_counts_as_not_red(self):
        runner = ByShaRunner(red_from(4), absent_at={SHAS[2]: {T.test_id}})

        found = await search(runner)

        assert found.cause == LANE[3]


def run_at(sha: str, status: CheckStatus, checks: Sequence[FileCheck] = (T,)) -> SearchRun:
    """A SearchRun of *sha* in which every check of *checks* read *status* (FAIL fails both runs)."""
    shaped = {
        CheckStatus.FAIL: ByShaRunner({sha: {check.test_id for check in checks}}),
        CheckStatus.ABSENT: ByShaRunner(absent_at={sha: {check.test_id for check in checks}}),
        CheckStatus.ERROR: ByShaRunner(flaky_at={sha: {check.test_id for check in checks}}),
        CheckStatus.PASS: ByShaRunner(),
    }[status]
    run = asyncio.run(shaped(OPAQUE, OPAQUE, OPAQUE, sha, checks, budget_secs=BUDGET))
    found = SearchRun.of(sha, run, checks)
    assert found.status is status
    return found


def hand_built(
    *,
    left: CheckStatus | None = CheckStatus.PASS,
    cause: int | None = 3,
    runs: Sequence[SearchRun] = (),
    candidates: Sequence[Candidate] = LANE,
) -> LandingSearch:
    left_run = () if left is None else (run_at(L, left),)
    return LandingSearch(
        episode_id='e1', file=FILE, last_green_sha=L, first_red_sha=FIRST_RED, candidates=tuple(candidates),
        left_endpoint=left, cause=None if cause is None else candidates[cause - 1], runs=(*left_run, *runs),
        unsettled_reason=None if cause is not None else UnsettledReason.TREE_INCONCLUSIVE,
    )


class TestK11:
    def test_schedule_needs_a_green_left_end_a_twice_red_cause_and_a_green_predecessor(self):
        bracket = (run_at(SHAS[2], CheckStatus.FAIL), run_at(SHAS[1], CheckStatus.PASS))

        assert classed(hand_built(runs=bracket)) is LeakClass.SCHEDULE

    @pytest.mark.parametrize(
        ('left', 'runs'),
        [
            pytest.param(CheckStatus.ABSENT, 'bracket', id='left-end-absent'),
            pytest.param(None, 'bracket', id='left-end-not-run'),
            pytest.param(CheckStatus.PASS, 'no-cause-run', id='cause-not-red-twice'),
            pytest.param(CheckStatus.PASS, 'no-predecessor-run', id='predecessor-not-run'),
            pytest.param(CheckStatus.PASS, 'absent-predecessor', id='predecessor-absent'),
        ],
    )
    def test_dropping_any_part_of_the_bracket_is_unsettled(self, left, runs):
        shaped = {
            'bracket': (run_at(SHAS[2], CheckStatus.FAIL), run_at(SHAS[1], CheckStatus.PASS)),
            'no-cause-run': (run_at(SHAS[2], CheckStatus.ERROR), run_at(SHAS[1], CheckStatus.PASS)),
            'no-predecessor-run': (run_at(SHAS[2], CheckStatus.FAIL),),
            'absent-predecessor': (run_at(SHAS[2], CheckStatus.FAIL), run_at(SHAS[1], CheckStatus.ABSENT)),
        }[runs]

        assert classed(hand_built(left=left, runs=shaped)) is LeakClass.UNSETTLED

    def test_the_first_candidate_takes_the_left_end_as_its_predecessor(self):
        assert classed(hand_built(cause=1, runs=(run_at(SHAS[0], CheckStatus.FAIL),))) is LeakClass.SCHEDULE
        assert classed(
            hand_built(left=CheckStatus.ABSENT, cause=1, runs=(run_at(SHAS[0], CheckStatus.FAIL),)),
        ) is LeakClass.UNSETTLED

    def test_no_cause_is_schedule_only_under_the_literal_k11_with_every_candidate_left_out(self):
        red_first = (run_at(FIRST_RED, CheckStatus.FAIL),)
        mixed = (*LANE[:4], Candidate(sha=FIRST_RED, task_id=None, via_lane=False, file_left_out=None))

        assert classed(hand_built(cause=None, runs=red_first)) is LeakClass.SCHEDULE
        assert classed(hand_built(cause=None, runs=())) is LeakClass.UNSETTLED
        assert classed(hand_built(cause=None, runs=(run_at(FIRST_RED, CheckStatus.ERROR),))) is LeakClass.UNSETTLED
        assert classed(hand_built(left=CheckStatus.ABSENT, cause=None, runs=red_first)) is LeakClass.UNSETTLED
        assert classed(hand_built(cause=None, runs=red_first, candidates=mixed)) is LeakClass.UNSETTLED
        assert classed(
            hand_built(cause=None, runs=red_first, candidates=tuple(lane(c.sha, '1', False) for c in LANE)),
        ) is LeakClass.UNSETTLED

    def test_a_failing_left_end_is_environment_whatever_else_the_search_holds(self):
        assert classed(hand_built(left=CheckStatus.FAIL, cause=None)) is LeakClass.ENVIRONMENT
