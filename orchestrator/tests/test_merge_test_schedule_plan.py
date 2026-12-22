"""The rotating merge test schedule's pure planner (plans/rotating-merge-test-schedule-prd.md §6.2)."""

from __future__ import annotations

import dataclasses
import hashlib
import re
from datetime import UTC, datetime, timedelta, timezone

import pytest
from _merge_test_schedule_fit import model_fit

from orchestrator.merge_test_schedule.model import (
    FileClass,
    Mode,
    ModelFit,
    Prices,
    RunReason,
    ScheduleParams,
    value,
)
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    FileState,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    TestFileIndex,
    enumerate_test_files,
    enumeration_digest,
    excluded_bits,
    excluded_from_bits,
    is_bound_due,
    is_rotation_turn,
    owning_module,
    plan_selection,
    select_or_unavailable,
    uncovered_moves,
)

_NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
_PRICES = Prices(leak_full_runs=25, delay_full_runs_per_request=0.05, false_red_full_runs=0.05)
_BOUND = 8
_PARAMS = ScheduleParams(_PRICES, bound_main_moves=_BOUND, recent_red_days=7, older_red_days=28)
_PATH = 'A/tests/test_x.py'
_SLOW = 100.0


_FIT = model_fit(seconds={_PATH: _SLOW})


def _state(
    path: str = _PATH,
    *,
    members: int | None = 1,
    moves: int | None = 0,
    last_red_at: datetime | None = None,
    guard: bool = False,
    gate_only: bool = False,
    changed: bool = False,
) -> FileState:
    return FileState(
        path=path,
        uncovered_members=members,
        uncovered_moves=moves,
        last_red_at=last_red_at,
        guard=guard,
        gate_only=gate_only,
        changed=changed,
    )


def _snapshot(*files, cursor=0, new_members=1, helper=frozenset(), must_run=frozenset(), full_breadth=False):
    return ScheduleSnapshot(
        tip_commit='c' * 40,
        new_members=new_members,
        cursor=cursor,
        files=tuple(files),
        helper_changed_modules=frozenset(helper),
        root_input_changed=False,
        must_run=frozenset(must_run),
        full_breadth=full_breadth,
        taken_at=_NOW,
    )


def _turn_cursor(path: str) -> int:
    return next(c for c in range(_BOUND) if is_rotation_turn(path, c, _BOUND))


def _decide(state: FileState, *, fit=None, **snapshot_kwargs) -> FileDecision:
    (decision,) = plan_selection(_snapshot(state, **snapshot_kwargs), fit or _FIT, _PARAMS).decisions
    return decision


def _computed_value(state: FileState, fit: ModelFit, cls=FileClass.REST) -> float:
    assert state.uncovered_members is not None
    return value(cls, fit.seconds.get(state.path, 0.0), None, 1, state.uncovered_members, fit, _PRICES)


class TestEnumeration:
    def test_keeps_only_collectable_tests_sorted(self):
        paths = [
            'B/tests/x_test.py',
            'A/tests/conftest.py',
            'A/tests/helpers.py',
            'A/tests/fixture.json',
            'A/tests/test_x.py',
        ]
        assert enumerate_test_files(paths) == ('A/tests/test_x.py', 'B/tests/x_test.py')

    def test_digest_is_sha256_hex_and_order_independent(self):
        digest = enumeration_digest(['b.py', 'a.py'])
        assert re.fullmatch(r'[0-9a-f]{64}', digest)
        assert digest == enumeration_digest(['a.py', 'b.py'])

    def test_digest_differs_when_one_path_differs(self):
        assert enumeration_digest(['a.py', 'b.py']) != enumeration_digest(['a.py', 'c.py'])


class TestBoundAndRotation:
    def test_unknown_coverage_is_due(self):
        assert is_bound_due(None, _BOUND) is True

    @pytest.mark.parametrize(('uncovered', 'due'), [(_BOUND - 2, False), (_BOUND - 1, True), (_BOUND, True)])
    def test_due_from_bound_minus_one(self, uncovered, due):
        assert is_bound_due(uncovered, _BOUND) is due

    @pytest.mark.parametrize('path', ['A/tests/test_x.py', 'tests/repo_guards/test_y.py', 'z_test.py'])
    def test_rotation_turn_formula(self, path):
        digest = int(hashlib.sha1(path.encode()).hexdigest(), 16)
        for cursor in range(3 * _BOUND):
            assert is_rotation_turn(path, cursor, _BOUND) == ((cursor + digest) % _BOUND == 0)

    @pytest.mark.parametrize('c0', [0, 5, 1_000_003])
    def test_exactly_one_turn_per_period(self, c0):
        turns = [c for c in range(c0, c0 + _BOUND) if is_rotation_turn(_PATH, c, _BOUND)]
        assert len(turns) == 1


class TestUncoveredMoves:
    def test_no_position_is_unknown(self):
        assert uncovered_moves(None, ['k1'], 1, 1) is None

    def test_rows_sharing_a_run_key_are_one_move(self):
        assert uncovered_moves(3, ['k1', 'k1', 'k2'], 0, 0) == 2

    def test_each_unrecorded_lane_key_is_its_own_move(self):
        assert uncovered_moves(3, [None, None, 'k1'], 0, 0) == 3

    def test_adds_unrecorded_advances_and_in_flight(self):
        assert uncovered_moves(0, ['k1', None], 1, 2) == 5

    def test_nothing_after_is_zero(self):
        assert uncovered_moves(0, [], 0, 0) == 0


class TestDecisionOrder:
    """First match wins; each state also satisfies the next rule down."""

    def test_full_breadth_beats_changed(self):
        decision = _decide(_state(changed=True), full_breadth=True)
        assert (decision.run, decision.value) == (RunReason.FULL_BREADTH, 0.0)

    def test_changed_beats_helper_changed(self):
        decision = _decide(_state(changed=True), helper={'A'})
        assert (decision.run, decision.value) == (RunReason.CHANGED, 0.0)

    def test_helper_changed_beats_gate_only(self):
        decision = _decide(_state(gate_only=True), helper={'A'})
        assert (decision.run, decision.value) == (RunReason.HELPER_CHANGED, 0.0)

    def test_helper_changed_matches_a_nested_module_by_prefix(self):
        assert _decide(_state('A/sub/tests/test_x.py'), helper={'A'}).run is RunReason.HELPER_CHANGED

    def test_helper_changed_needs_a_whole_path_segment(self):
        assert _decide(_state('AB/tests/test_x.py'), helper={'A'}).run is RunReason.VALUE

    def test_gate_only_beats_must_run(self):
        decision = _decide(_state(gate_only=True), must_run={_PATH})
        assert (decision.run, decision.value) == (RunReason.GATE_ONLY, 0.0)

    def test_must_run_beats_no_coverage(self):
        decision = _decide(_state(members=None, moves=None), must_run={_PATH})
        assert (decision.run, decision.value) == (RunReason.MUST_RUN, 0.0)

    def test_no_coverage_beats_value(self):
        decision = _decide(_state(members=None, moves=None), fit=model_fit(seconds={}))
        assert (decision.run, decision.value) == (RunReason.NO_COVERAGE, 0.0)

    def test_value_beats_bound(self):
        fit = model_fit(seconds={})
        state = _state(moves=_BOUND - 1)
        decision = _decide(state, fit=fit)
        assert decision.run is RunReason.VALUE
        assert decision.value == pytest.approx(_computed_value(state, fit)) and decision.value > 0

    def test_bound_beats_rotation(self):
        state = _state(moves=_BOUND - 1)
        decision = _decide(state, cursor=_turn_cursor(_PATH))
        assert decision.run is RunReason.BOUND
        assert decision.value == pytest.approx(_computed_value(state, _FIT)) and decision.value < 0

    def test_rotation_turn(self):
        state = _state(moves=_BOUND - 2)
        decision = _decide(state, cursor=_turn_cursor(_PATH))
        assert decision.run is RunReason.ROTATION
        assert decision.value == pytest.approx(_computed_value(state, _FIT))

    def test_otherwise_left_out_with_its_value(self):
        state = _state(moves=_BOUND - 2)
        decision = _decide(state, cursor=_turn_cursor(_PATH) + 1)
        assert decision.run is None
        assert decision.value == pytest.approx(_computed_value(state, _FIT)) and decision.value < 0
        assert decision.seconds == _SLOW


class TestDecisionFields:
    def test_never_timed_rest_file_runs_as_value_with_zero_seconds(self):
        decision = _decide(_state(moves=0), fit=model_fit(seconds={}), cursor=_turn_cursor(_PATH) + 1)
        assert (decision.run, decision.cls, decision.seconds) == (RunReason.VALUE, FileClass.REST, 0.0)

    def test_class_is_taken_at_the_snapshot_time(self):
        decision = _decide(_state(last_red_at=_NOW - timedelta(days=1)))
        assert decision.cls is FileClass.RECENT_RED

    def test_recently_red_slow_file_runs_on_value(self):
        state = _state(last_red_at=_NOW - timedelta(days=1), moves=0)
        assert _decide(state, fit=model_fit(seconds={_PATH: 700.0}), cursor=_turn_cursor(_PATH) + 1).run is (
            RunReason.VALUE
        )


def _mixed_snapshot() -> tuple[ScheduleSnapshot, ModelFit]:
    paths = ('A/tests/test_a.py', 'A/tests/test_b.py', 'B/tests/test_c.py', 'B/tests/test_d.py')
    fit = model_fit(seconds={paths[0]: _SLOW, paths[1]: _SLOW, paths[3]: _SLOW})
    files = (
        _state(paths[0], moves=0),
        _state(paths[1], changed=True),
        _state(paths[2], moves=0),
        _state(paths[3], moves=0),
    )
    cursor = next(
        c for c in range(10_000)
        if not is_rotation_turn(paths[0], c, _BOUND) and not is_rotation_turn(paths[3], c, _BOUND)
    )
    return _snapshot(*files, cursor=cursor), fit


class TestSelection:
    def test_carries_the_inputs_through(self):
        snapshot, fit = _mixed_snapshot()
        selection = plan_selection(snapshot, fit, _PARAMS)
        assert [d.path for d in selection.decisions] == [f.path for f in snapshot.files]
        assert selection.tip_commit == snapshot.tip_commit
        assert selection.cursor == snapshot.cursor
        assert selection.fit_id == fit.fit_id
        assert selection.enumeration_digest == enumeration_digest([f.path for f in snapshot.files])
        assert selection.trimmed == 0

    def test_excluded_is_the_left_out_paths(self):
        snapshot, fit = _mixed_snapshot()
        selection = plan_selection(snapshot, fit, _PARAMS)
        assert selection.excluded == frozenset({'A/tests/test_a.py', 'B/tests/test_d.py'})
        assert selection.complete is False

    def test_nothing_excluded_is_complete(self):
        selection = plan_selection(_snapshot(_state(changed=True)), _FIT, _PARAMS)
        assert selection.excluded == frozenset()
        assert selection.complete is True

    def test_equal_inputs_give_equal_selections(self):
        snapshot, fit = _mixed_snapshot()
        assert plan_selection(snapshot, fit, _PARAMS) == plan_selection(snapshot, fit, _PARAMS)

    def test_a_fit_without_hazards_runs_every_file(self):
        snapshot, _ = _mixed_snapshot()
        selection = plan_selection(snapshot, model_fit(hazard={}), _PARAMS)
        assert selection.complete is True

    def test_snapshot_files_must_be_in_enumeration_order(self):
        with pytest.raises(ValueError, match='sorted'):
            _snapshot(_state('b.py'), _state('a.py'))


def _decision(path: str, run: RunReason | None, seconds: float) -> FileDecision:
    return FileDecision(path=path, cls=FileClass.REST, run=run, value=0.0, seconds=seconds)


def _selection(*decisions: FileDecision) -> MergeTestSelection:
    return MergeTestSelection(
        tip_commit='c' * 40, cursor=3, fit_id=7,
        enumeration_digest=enumeration_digest(d.path for d in decisions),
        decisions=decisions, trimmed=0,
    )


class TestSelectionForThePlanner:
    """The two members the planner and the gate read (task 12428)."""

    def test_left_out_seconds_maps_exactly_the_left_out_files(self):
        selection = _selection(
            _decision('A/tests/test_a.py', None, 4.0),
            _decision('A/tests/test_b.py', RunReason.CHANGED, 9.0),
            _decision('B/tests/test_c.py', None, 0.5),
        )

        assert selection.left_out_seconds == {'A/tests/test_a.py': 4.0, 'B/tests/test_c.py': 0.5}

    def test_with_trimmed_takes_the_plans_trimmed_count(self):
        from orchestrator.verify_cmd import parse_config_command
        from orchestrator.verify_plan import PlannedRun, ScopeKind, VerifyPlan

        selection = _selection(_decision('A/tests/test_a.py', None, 4.0))
        cmd = parse_config_command('pytest tests/')
        plan = VerifyPlan(runs=(
            PlannedRun('A', cmd, ScopeKind.SCHEDULED, 'pytest: a', trimmed_exclusions=2),
            PlannedRun('B', cmd, ScopeKind.SCHEDULED, 'pytest: b', trimmed_exclusions=3),
            PlannedRun('B', cmd, ScopeKind.FULL_SUITE, 'lint: b'),
        ))

        assert selection.with_trimmed(plan) == dataclasses.replace(selection, trimmed=5)


class TestTimesAreAware:
    """A naive time beside an aware one would make plan_selection raise on the subtraction, so neither is built."""

    def test_a_naive_snapshot_time_is_refused_by_name(self):
        with pytest.raises(ValueError, match='taken_at'):
            dataclasses.replace(_snapshot(_state()), taken_at=_NOW.replace(tzinfo=None))

    def test_a_naive_last_red_time_is_refused_by_name(self):
        with pytest.raises(ValueError, match='last_red_at'):
            _state(last_red_at=_NOW.replace(tzinfo=None))

    def test_aware_times_in_other_zones_plan(self):
        east = timezone(timedelta(hours=9))
        state = _state(last_red_at=(_NOW - timedelta(days=1)).astimezone(east))
        snapshot = dataclasses.replace(_snapshot(state), taken_at=_NOW.astimezone(east))
        (decision,) = plan_selection(snapshot, _FIT, _PARAMS).decisions
        assert decision.cls is FileClass.RECENT_RED


class TestExcludedBits:
    def test_round_trip(self):
        snapshot, fit = _mixed_snapshot()
        selection = plan_selection(snapshot, fit, _PARAMS)
        enumeration = [f.path for f in snapshot.files]
        bits = excluded_bits(selection)
        assert excluded_from_bits(bits, selection.enumeration_digest, enumeration) == selection.excluded

    def test_round_trip_over_more_than_one_byte(self):
        paths = [f'A/tests/test_{i:02d}.py' for i in range(11)]
        files = [_state(p, changed=(i % 3 == 0), moves=0) for i, p in enumerate(paths)]
        cursor = next(
            c for c in range(10_000) if not any(is_rotation_turn(p, c, _BOUND) for p in paths)
        )
        fit = model_fit(seconds={p: _SLOW for p in paths})
        selection = plan_selection(_snapshot(*files, cursor=cursor), fit, _PARAMS)
        decoded = excluded_from_bits(excluded_bits(selection), selection.enumeration_digest, paths)
        assert decoded == selection.excluded
        assert len(selection.excluded) == 7

    def test_other_enumeration_is_a_mismatch_naming_both_digests(self):
        snapshot, fit = _mixed_snapshot()
        selection = plan_selection(snapshot, fit, _PARAMS)
        other = [f.path for f in snapshot.files] + ['C/tests/test_e.py']
        result = excluded_from_bits(excluded_bits(selection), selection.enumeration_digest, other)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.ENUMERATION_MISMATCH
        assert selection.enumeration_digest in result.detail
        assert enumeration_digest(other) in result.detail

    @pytest.mark.parametrize('bits', ['!!not base64!!', 'AAAA', ''])
    def test_undecodable_bits_are_a_mismatch(self, bits):
        snapshot, fit = _mixed_snapshot()
        selection = plan_selection(snapshot, fit, _PARAMS)
        enumeration = [f.path for f in snapshot.files]
        result = excluded_from_bits(bits, selection.enumeration_digest, enumeration)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.ENUMERATION_MISMATCH
        assert result.detail


class TestSelectOrUnavailable:
    _snapshot_gone = ScheduleUnavailable(ScheduleUnavailableReason.STATE_UNREADABLE, 'garbage')
    _fit_gone = ScheduleUnavailable(ScheduleUnavailableReason.NO_MODEL_FIT, 'no fit')

    def test_mode_off_wins_over_everything(self):
        result = select_or_unavailable(Mode.OFF, self._snapshot_gone, self._fit_gone, _PARAMS)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.MODE_OFF
        assert result.detail

    def test_snapshot_reason_before_fit_reason(self):
        assert select_or_unavailable(Mode.LOG, self._snapshot_gone, self._fit_gone, _PARAMS) == self._snapshot_gone

    def test_fit_reason(self):
        snapshot, _ = _mixed_snapshot()
        assert select_or_unavailable(Mode.LOG, snapshot, self._fit_gone, _PARAMS) == self._fit_gone

    def test_otherwise_the_plan(self):
        snapshot, fit = _mixed_snapshot()
        result = select_or_unavailable(Mode.LOG, snapshot, fit, _PARAMS)
        assert isinstance(result, MergeTestSelection)
        assert result == plan_selection(snapshot, fit, _PARAMS)


def test_unavailable_reasons_are_the_seven_of_the_contract():
    assert [r.value for r in ScheduleUnavailableReason] == [
        'mode_off',
        'no_model_fit',
        'state_unreadable',
        'cursor_unavailable',
        'tip_unresolved',
        'no_module_plan',
        'enumeration_mismatch',
    ]


def _bound_cursor(path: str, *, turn: bool) -> int:
    return next(c for c in range(10_000) if is_rotation_turn(path, c, _BOUND) is turn)


class TestRunReasonFacts:
    """The two VALUE facts the run-reason code carries (PRD §14): bound due and rotation turn."""

    @pytest.mark.parametrize(
        ('moves', 'turn', 'bound_due', 'rotation_turn'),
        [
            (_BOUND - 1, False, True, False),
            (0, True, False, True),
            (_BOUND - 1, True, True, True),
            (0, False, False, False),
        ],
    )
    def test_value_file_records_bound_due_and_rotation_turn(self, moves, turn, bound_due, rotation_turn):
        state = _state(moves=moves)
        decision = _decide(state, fit=model_fit(seconds={}), cursor=_bound_cursor(_PATH, turn=turn))
        assert decision.run is RunReason.VALUE
        assert (decision.bound_due, decision.rotation_turn) == (bound_due, rotation_turn)

    def test_unknown_moves_value_file_is_bound_due(self):
        decision = _decide(_state(moves=None), fit=model_fit(seconds={}), cursor=_bound_cursor(_PATH, turn=False))
        assert (decision.run, decision.bound_due) == (RunReason.VALUE, True)

    @pytest.mark.parametrize(
        ('state', 'turn', 'reason'),
        [
            (_state(changed=True, moves=_BOUND - 1), True, RunReason.CHANGED),
            (_state(moves=_BOUND - 1), True, RunReason.BOUND),
            (_state(moves=_BOUND - 2), True, RunReason.ROTATION),
            (_state(moves=_BOUND - 2), False, None),
        ],
    )
    def test_non_value_decisions_carry_neither_fact(self, state, turn, reason):
        decision = _decide(state, cursor=_bound_cursor(_PATH, turn=turn))
        assert decision.run is reason
        assert (decision.bound_due, decision.rotation_turn) == (False, False)

    def test_reasons_and_excluded_are_unchanged(self):
        snapshot, fit = _mixed_snapshot()
        selection = plan_selection(snapshot, fit, _PARAMS)
        assert [d.run for d in selection.decisions] == [None, RunReason.CHANGED, RunReason.VALUE, None]
        assert selection.excluded == frozenset({'A/tests/test_a.py', 'B/tests/test_d.py'})


class TestTreeHelperChangedModules:
    def test_defaults_to_empty(self):
        assert _snapshot(_state()).tree_helper_changed_modules == frozenset()

    def test_forces_nothing(self):
        snapshot = dataclasses.replace(
            _snapshot(_state(moves=0), cursor=_bound_cursor(_PATH, turn=False)),
            tree_helper_changed_modules=frozenset({'A'}),
        )
        (decision,) = plan_selection(snapshot, _FIT, _PARAMS).decisions
        assert decision.run is not RunReason.HELPER_CHANGED
        assert decision.run is None


class TestOwningModule:
    def test_deepest_prefix_wins(self):
        assert owning_module('A/sub/tests/test_x.py', frozenset({'A', 'A/sub'})) == 'A/sub'

    def test_shallower_prefix_when_no_deeper(self):
        assert owning_module('A/other/test_x.py', frozenset({'A', 'A/sub'})) == 'A'

    @pytest.mark.parametrize('root', ['.', ''])
    def test_root_module_when_only_root_holds_it(self, root):
        assert owning_module('C/tests/test_x.py', frozenset({'A', root})) == root

    def test_none_when_nothing_holds_it(self):
        assert owning_module('C/tests/test_x.py', frozenset({'A'})) is None

    def test_needs_a_whole_path_segment(self):
        assert owning_module('AB/tests/test_x.py', frozenset({'A'})) is None


class TestTestFileIndex:
    _FILES = ('A/tests/test_x.py', 'A/tests/sub/test_y.py', 'B/tests/test_x.py', 'test_root.py')

    @pytest.mark.parametrize(
        ('test_id', 'module', 'expected'),
        [
            ('tests.test_x::test_it', 'A', ['A/tests/test_x.py']),
            ('tests.test_x.TestCase::test_it', 'A', ['A/tests/test_x.py']),
            ('tests.sub.test_y::test_it', 'A/', ['A/tests/sub/test_y.py']),
            ('tests/sub/test_y.py::TestCase::test_it', 'A', ['A/tests/sub/test_y.py']),
            ('tests.test_x::test_it', 'B', ['B/tests/test_x.py']),
            ('A.tests.test_x::test_it', '', ['A/tests/test_x.py']),
            ('test_root::test_it', '.', ['test_root.py']),
            ('tests.test_xy::test_it', 'A', []),
            ('tests.test_missing::test_it', 'A', []),
            ('tests.test_x::test_it', 'C', []),
        ],
    )
    def test_names_each_file_an_id_names(self, test_id, module, expected):
        assert TestFileIndex(self._FILES).files_of(test_id, module) == expected

    def test_thousands_of_ids_over_a_tree_sized_enumeration(self):
        files = tuple(sorted(f'm{i % 7}/tests/test_{i:05d}.py' for i in range(3246)))
        index = TestFileIndex(files)
        named = [
            index.files_of(f"{path.split('/', 1)[1].removesuffix('.py').replace('/', '.')}::test_{n}", path.split('/')[0])
            for path in files for n in range(2)
        ]
        assert [found for found in named if len(found) != 1] == []
        assert sorted({found[0] for found in named}) == list(files)
