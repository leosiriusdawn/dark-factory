"""The later runs of a unit that failed although its recording held (units/later_runs.py;
plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 The later runs): whether another is made and
for how long, how each ended, and when two agree. Session directories are laid out by hand; nothing runs."""
from __future__ import annotations

import threading
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _verify_cache_test_units import NOW, run, rust_unit, session
from _verify_cache_unit_dirs import write_later_run

from orchestrator.verify_cache.units import decide, journal, later_runs
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.documents import LaterRunOutcome as O

_UNIT = rust_unit('beam::cantilever')
_OTHER = rust_unit('beam::plate')
_DIR, _OTHER_DIR = 'u-000001', 'u-000002'
_OVERHEAD = later_runs.OVERHEAD_SECONDS
_EPSILON = 0.001


class TestShare:
    @pytest.mark.parametrize('runs', [1, 2, 3])
    @pytest.mark.parametrize('longest', [0.0, 0.01, 2.0, 90.0])
    def test_the_runs_that_may_be_needed_must_all_fit_and_exactly_fitting_is_enough(self, runs: int, longest: float):
        needed = runs * (longest + _OVERHEAD)

        assert later_runs.share(needed, longest, runs) == pytest.approx(longest)
        assert later_runs.share(needed - _EPSILON, longest, runs) is None

    @pytest.mark.parametrize('runs', [1, 2, 3])
    @pytest.mark.parametrize('longest', [0.01, 2.0, 90.0])
    @pytest.mark.parametrize('left', [30.0, 60.0, 330.0, 600.0, 80_000.0])
    def test_a_share_is_at_least_the_longest_run_and_at_most_its_part_and_the_cap(
        self, runs: int, longest: float, left: float,
    ):
        share = later_runs.share(left, longest, runs)

        if share is None:
            assert left < runs * (longest + _OVERHEAD)
            return
        assert longest <= share <= later_runs.cap(longest)
        assert runs * (share + _OVERHEAD) <= left + _EPSILON

    def test_with_time_to_spare_it_is_the_cap(self):
        assert later_runs.share(80_000.0, 2.0, 3) == later_runs.cap(2.0) > 2.0


class TestOutcomes:
    def _outcomes(self, session_dir: Path, unit_dir: str = _DIR) -> tuple[O, ...]:
        return later_runs.outcomes(session_dir, unit_dir, journal.later_run_records(session_dir))

    @pytest.mark.parametrize(('ending', 'outcome'), [
        ({'exit_code': 0}, O.PASSED), ({'exit_code': 7}, O.FAILED), ({'signal': 11}, O.FAILED),
        ({'exit_code': 0, 'stopped': True}, O.STOPPED), ({'signal': 9, 'stopped': True}, O.STOPPED),
        ({'exit_code': 1, 'started': False}, O.NOT_STARTED),
    ])
    def test_a_run_ended_as_its_record_and_its_trace_say(self, tmp_path: Path, ending: dict[str, Any], outcome: O):
        write_later_run(tmp_path, _DIR, 1, **ending)

        assert self._outcomes(tmp_path) == (outcome,)

    def test_a_run_with_no_trace_did_not_start_its_test(self, tmp_path: Path):
        write_later_run(tmp_path, _DIR, 1, exit_code=127)
        (journal.later_run_directory(tmp_path, _DIR, 1) / journal.TRACE).unlink()

        assert self._outcomes(tmp_path) == (O.NOT_STARTED,)

    def test_a_granted_run_with_no_end_gives_none_and_another_units_runs_are_not_its(self, tmp_path: Path):
        write_later_run(tmp_path, _DIR, 1, exit_code=1)
        write_later_run(tmp_path, _OTHER_DIR, 1, exit_code=0)
        write_later_run(tmp_path, _DIR, 2, ended=False)

        assert self._outcomes(tmp_path) == (O.FAILED,)


@pytest.mark.parametrize(('outcomes', 'side'), [
    ((), None), ((O.FAILED,), None), ((O.PASSED, O.FAILED), None), ((O.PASSED, O.FAILED, O.STOPPED), None),
    ((O.STOPPED, O.STOPPED, O.STOPPED), None), ((O.NOT_STARTED, O.NOT_STARTED, O.NOT_STARTED), None),
    ((O.FAILED, O.FAILED), O.FAILED), ((O.PASSED, O.PASSED), O.PASSED), ((O.FAILED, O.PASSED, O.FAILED), O.FAILED),
    ((O.PASSED, O.STOPPED, O.PASSED), O.PASSED),
])
def test_two_runs_that_ended_alike_agree(outcomes: tuple[O, ...], side: O | None):
    assert later_runs.agreed(outcomes) is side


#: How long the recording's run took; _attempt's first attempt took less.
_RECORDED_SECONDS = 4.0


def _attempt(unit: str = _UNIT, unit_dir: str = _DIR) -> later_runs.FirstAttempt:
    return later_runs.FirstAttempt(
        test_unit=unit, unit_dir=unit_dir, seconds=1.0, limit_seconds=None, elapsed_seconds=1.5,
        unit_temp=f'/scratch/{journal.UNIT_TEMP_PREFIX}{unit_dir}',
    )


@pytest.fixture
def session_dir(tmp_path: Path) -> Path:
    """A session whose command has a day left, with both units' decisions, each holding a recording."""
    directory = tmp_path / 'session'
    directory.mkdir()
    _write_session(directory, session())
    for unit, unit_dir in ((_UNIT, _DIR), (_OTHER, _OTHER_DIR)):
        journal.unit_directory(directory, unit_dir).mkdir(parents=True)
        held = docs.CitedRun(docs.Citation(1, 7), run(unit, cpu_seconds=_RECORDED_SECONDS / 2))
        decide.write_decision(directory, decide.Decided(
            unit, docs.TestUnitClass.RUST, docs.TestUnitDecision.WOULD_REPLAY, docs.DecisionReason.HELD, held))
    return directory


def _write_session(directory: Path, given: docs.Session) -> None:
    (directory / journal.SESSION_FILE).write_text(docs.dump_session(given))


def _limit(session_dir: Path, number: int, unit_dir: str = _DIR) -> float:
    return float((journal.later_run_directory(session_dir, unit_dir, number) / journal.LATER_LIMIT).read_text())


def _granted(answer: later_runs.Granted | later_runs.Refused | later_runs.Settled) -> later_runs.Granted:
    assert isinstance(answer, later_runs.Granted), answer
    return answer


class TestGrant:
    def test_the_first_run_is_journalled_and_its_limit_written_for_the_client(self, session_dir: Path):
        granted = _granted(later_runs.grant(session_dir, _attempt(), 1, NOW))

        assert journal.later_run_records(session_dir) == (
            journal.LaterRunGranted(_DIR, 1, granted.limit_seconds, _attempt().unit_temp),
        )
        assert _limit(session_dir, 1) == pytest.approx(granted.limit_seconds, abs=_EPSILON)

    @pytest.mark.parametrize(('first_seconds', 'longest'), [(1.0, _RECORDED_SECONDS), (9.0, 9.0)])
    def test_the_longest_run_is_the_longer_of_the_first_attempt_and_the_recorded_run(
        self, session_dir: Path, first_seconds: float, longest: float,
    ):
        granted = _granted(later_runs.grant(session_dir, replace(_attempt(), seconds=first_seconds), 1, NOW))

        assert granted.limit_seconds == pytest.approx(later_runs.cap(longest))

    def test_too_little_left_of_the_units_own_limit_refuses_it(self, session_dir: Path):
        needed = 3 * (_RECORDED_SECONDS + _OVERHEAD)
        attempt = replace(_attempt(), elapsed_seconds=2.0, limit_seconds=needed + 2.0)

        refused = later_runs.grant(session_dir, replace(attempt, elapsed_seconds=2.5), 1, NOW)

        assert isinstance(refused, later_runs.Refused)
        assert '--limit' in refused.reason and f'{needed - 0.5:.1f}' in refused.reason and f'{needed:.1f}' in refused.reason
        assert journal.later_run_records(session_dir) == ()
        assert not journal.later_run_directory(session_dir, _DIR, 1).exists()
        assert _granted(later_runs.grant(session_dir, attempt, 1, NOW))

    def test_too_little_left_before_the_command_ends_refuses_it_though_its_stop_is_later(self, session_dir: Path):
        needed = timedelta(seconds=3 * (_RECORDED_SECONDS + _OVERHEAD))
        ends_at = NOW + needed
        _write_session(session_dir, replace(session(), stop_at=ends_at + timedelta(seconds=docs.STOP_MARGIN_SECONDS)))

        refused = later_runs.grant(session_dir, _attempt(), 1, NOW + timedelta(seconds=0.5))

        assert isinstance(refused, later_runs.Refused) and "the command's own limit" in refused.reason
        assert _granted(later_runs.grant(session_dir, _attempt(), 1, NOW))

    def test_the_ten_minutes_are_the_sessions_a_run_going_on_at_its_share_and_a_finished_one_at_its_time(
        self, session_dir: Path,
    ):
        needed = 3 * (_RECORDED_SECONDS + _OVERHEAD)
        write_later_run(session_dir, _OTHER_DIR, 1, wall_seconds=100.0, limit_seconds=300.0)
        write_later_run(session_dir, _OTHER_DIR, 2, limit_seconds=later_runs.SESSION_SECONDS - 100.0 - needed + 1.0,
                        ended=False)

        refused = later_runs.grant(session_dir, _attempt(), 1, NOW)

        assert isinstance(refused, later_runs.Refused) and 'ten minutes' in refused.reason
        journal.append(session_dir, journal.LaterRunEnded(_OTHER_DIR, 2, 1, None, False, 1.0))
        assert _granted(later_runs.grant(session_dir, _attempt(), 1, NOW))

    @pytest.mark.parametrize('number', [2, 3])
    def test_for_a_later_one_only_the_runs_still_possible_must_fit(self, session_dir: Path, number: int):
        for earlier in range(1, number):
            write_later_run(session_dir, _DIR, earlier, exit_code=earlier - 1)
        needed = (4 - number) * (_RECORDED_SECONDS + _OVERHEAD)
        attempt = replace(_attempt(), limit_seconds=100.0 + needed)

        assert _granted(later_runs.grant(session_dir, replace(attempt, elapsed_seconds=100.0), number, NOW))

    def test_a_refusal_of_a_later_one_leaves_what_ran(self, session_dir: Path):
        write_later_run(session_dir, _DIR, 1, exit_code=1)

        refused = later_runs.grant(session_dir, replace(_attempt(), limit_seconds=2.0), 2, NOW)

        assert isinstance(refused, later_runs.Refused)

    def test_it_is_settled_once_two_agree(self, session_dir: Path):
        write_later_run(session_dir, _DIR, 1, exit_code=1)
        write_later_run(session_dir, _DIR, 2, exit_code=1)

        assert later_runs.grant(session_dir, _attempt(), 3, NOW) == later_runs.Settled()

    def test_it_is_settled_after_three_whatever_they_say(self, session_dir: Path):
        for number in (1, 2, 3):
            write_later_run(session_dir, _DIR, number, stopped=True)

        assert later_runs.grant(session_dir, _attempt(), 4, NOW) == later_runs.Settled()

    def test_a_number_out_of_turn_is_refused_naming_the_unit(self, session_dir: Path):
        write_later_run(session_dir, _DIR, 1, exit_code=1)

        with pytest.raises(ValueError, match='cantilever'):
            later_runs.grant(session_dir, _attempt(), 1, NOW)

    def test_two_units_granted_at_once_never_take_more_than_the_ten_minutes_together(self, session_dir: Path):
        """Each asks for three runs of 90 seconds: both fit alone, one of them after the other's share."""
        barrier = threading.Barrier(2)
        answers: dict[str, later_runs.Granted | later_runs.Refused | later_runs.Settled] = {}

        def ask(unit: str, unit_dir: str) -> None:
            attempt = replace(_attempt(unit, unit_dir), seconds=90.0)
            barrier.wait()
            for number in (1, 2, 3):
                answers[f'{unit_dir} {number}'] = later_runs.grant(session_dir, attempt, number, NOW)
                if not isinstance(answers[f'{unit_dir} {number}'], later_runs.Granted):
                    return

        threads = [threading.Thread(target=ask, args=args) for args in ((_UNIT, _DIR), (_OTHER, _OTHER_DIR))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        shares = [answer.limit_seconds for answer in answers.values() if isinstance(answer, later_runs.Granted)]
        assert shares and sum(shares) <= later_runs.SESSION_SECONDS
        assert any(isinstance(answer, later_runs.Refused) for answer in answers.values()), answers
        assert sorted(record.limit_seconds for record in journal.later_run_records(session_dir)
                      if isinstance(record, journal.LaterRunGranted)) == sorted(shares)
