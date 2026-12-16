"""The merge gate's seam into the schedule (plans/rotating-merge-test-schedule-prd.md §6.3 to §6.5)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from orchestrator.flake_ledger import FlakeCallSite, FlakeSuppression, FlakeVerdict
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.merge_test_schedule.model import (
    FileClass,
    Mode,
    Prices,
    RunReason,
    ScheduleParams,
)
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    FileState,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    enumeration_digest,
    excluded_bits,
    is_rotation_turn,
)
from orchestrator.merge_test_schedule.record import (
    FAILING_CAP,
    ScheduledDispatch,
    ScheduleTree,
    credited,
    next_heat_cursor,
    schedule_block,
)
from orchestrator.merge_test_schedule.run_reason_code import (
    RUN_REASONS_FIELD,
    FileRunCode,
    decode_run_reasons,
)
from orchestrator.merge_test_schedule.wire import ScheduleReport
from orchestrator.narrow_gate_class import MergeGateResolution
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import (
    Leg,
    PerTestHit,
    PerTestTally,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_name,
    module_leg_unit,
)

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
PARAMS = ScheduleParams(
    Prices(leak_full_runs=25, delay_full_runs_per_request=0.05, false_red_full_runs=0.05),
    bound_main_moves=8,
    recent_red_days=7,
    older_red_days=28,
)
A1, A2 = 'a/tests/test_1.py', 'a/tests/test_2.py'
B3, B4 = 'b/tests/test_3.py', 'b/tests/test_4.py'
ENUMERATION = (A1, A2, B3, B4)
PREFIXES = ('a', 'b')


def _unit(module: str, outcome: UnitOutcome, *, tests: PerTestTally | None = None) -> VerifyUnit:
    return VerifyUnit(
        unit=module_leg_name(module, Leg.TEST), tier=UnitTier.MODULE, key='k', outcome=outcome, tests=tests,
    )


def _verify(*units: VerifyUnit, passed: bool = True, **fields) -> VerifyResult:
    return VerifyResult(
        passed=passed, test_output='', lint_output='', type_output='', summary='', units=tuple(units), **fields,
    )


def _green(*modules: str) -> tuple[VerifyUnit, ...]:
    return tuple(module_leg_unit(module, Leg.TEST, 0) for module in modules)


def _selection(run: dict[str, RunReason | None], **flags: tuple[bool, bool]) -> MergeTestSelection:
    decisions = tuple(
        FileDecision(
            path=path, cls=FileClass.REST, run=reason, value=-2.0 if reason is RunReason.BOUND else 1.0,
            seconds=3.0, bound_due=flags.get(path, (False, False))[0], rotation_turn=flags.get(path, (False, False))[1],
        )
        for path, reason in sorted(run.items())
    )
    return MergeTestSelection(
        tip_commit='c' * 40, cursor=4, fit_id=7, enumeration_digest=enumeration_digest(run), decisions=decisions,
        trimmed=0,
    )


def _all(*files: str) -> frozenset[str]:
    return frozenset(files)


class TestCredited:
    def test_a_green_leg_inside_a_red_verify_credits_its_module_only(self):
        verify = _verify(module_leg_unit('a', Leg.TEST, 1), *_green('b'), passed=False)
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'b': _all(B3, B4)}

    def test_every_green_module_is_credited_with_no_selection(self):
        verify = _verify(*_green('a', 'b'))
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'a': _all(A1, A2), 'b': _all(B3, B4)}

    @pytest.mark.parametrize(
        'fields',
        [{'timed_out': True}, {'trivial': True}, {'narrow_gate': MergeGateResolution.DOCS}],
        ids=['timed_out', 'trivial', 'narrow_gate'],
    )
    def test_partial_verdicts_credit_nothing(self, fields):
        assert credited(None, ENUMERATION, PREFIXES, _verify(*_green('a', 'b'), **fields)) == {}

    def test_units_none_credits_nothing(self):
        verify = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='')
        assert credited(None, ENUMERATION, PREFIXES, verify) == {}

    def test_a_cache_hit_credits_nothing_for_its_module(self):
        verify = _verify(_unit('a', UnitOutcome.CACHE_HIT), *_green('b'))
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'b': _all(B3, B4)}

    def test_a_unit_with_per_test_hits_credits_nothing(self):
        tally = PerTestTally(
            cache_hit=1, would_hit=0, ran_green=3, ran_red=0, hits=(PerTestHit('tests/test_1.py::t', 9),), leaks=(),
        )
        verify = _verify(_unit('a', UnitOutcome.RAN_GREEN, tests=tally), *_green('b'))
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'b': _all(B3, B4)}

    @pytest.mark.parametrize('outcome', [UnitOutcome.WOULD_HIT, UnitOutcome.UNAVAILABLE])
    def test_would_hit_and_unavailable_ran_green(self, outcome):
        verify = _verify(_unit('a', outcome), *_green('b'))
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'a': _all(A1, A2), 'b': _all(B3, B4)}

    def test_flake_suppression_withholds_the_owning_module(self):
        suppression = _suppression('tests.test_3::t')
        verify = _verify(
            *_green('a', 'b'), flake_suppression=suppression,
            failing_test_ids=['tests.test_3::t'], failing_test_ids_by_module={'b': ['tests.test_3::t']},
        )
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'a': _all(A1, A2)}

    def test_an_unmappable_suppressed_id_withholds_everything(self):
        verify = _verify(*_green('a', 'b'), flake_suppression=_suppression('elsewhere.test_z::t'))
        assert credited(None, ENUMERATION, PREFIXES, verify) == {}

    def test_a_remote_verdict_without_junit_credits_from_its_units(self):
        verify = _verify(*_green('a', 'b'), junit_reports=())
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'a': _all(A1, A2), 'b': _all(B3, B4)}

    def test_left_out_files_are_never_credited(self):
        selection = _selection({A1: None, A2: RunReason.VALUE, B3: RunReason.CHANGED, B4: None})
        verify = _verify(*_green('a', 'b'))
        assert credited(selection, ENUMERATION, PREFIXES, verify) == {'a': _all(A2), 'b': _all(B3)}

    def test_files_belong_to_their_deepest_module(self):
        nested = 'a/sub/tests/test_5.py'
        verify = _verify(*_green('a'), module_leg_unit('a/sub', Leg.TEST, 1), passed=False)
        assert credited(None, (*ENUMERATION, nested), ('a', 'a/sub', 'b'), verify) == {'a': _all(A1, A2)}


def _suppression(*test_ids: str) -> FlakeSuppression:
    return FlakeSuppression(
        verdict=FlakeVerdict.passes_in_isolation, test_ids=test_ids, observed_at=NOW.isoformat(),
        call_site=FlakeCallSite.merge_gate, runner='local', psi_cpu_some10=None, unconfirmable_reason=None,
    )


def _state(path: str, members: int | None = 2) -> FileState:
    return FileState(
        path=path, uncovered_members=members, uncovered_moves=1, last_red_at=None, guard=False, gate_only=False,
        changed=False,
    )


def _dispatch(selection: MergeTestSelection | ScheduleUnavailable, paths=ENUMERATION) -> ScheduledDispatch:
    snapshot = ScheduleSnapshot(
        tip_commit='c' * 40, new_members=3, cursor=4, files=tuple(_state(path) for path in sorted(paths)),
        helper_changed_modules=frozenset({'b'}), root_input_changed=True, must_run=frozenset(), full_breadth=False,
        taken_at=NOW, tree_helper_changed_modules=frozenset({'a', 'b'}),
    )
    return ScheduledDispatch(
        run_key='rk', configured=Mode.LOG, mode=Mode.LOG, params=PARAMS, snapshot=snapshot, planned=selection,
        tree=None,
    )


_MIXED = {A1: None, A2: RunReason.VALUE, B3: RunReason.BOUND, B4: RunReason.CHANGED}

_PLANNED_KEYS = {
    'mode', 'status', 'run_key', 'fit_id', 'prices', 'bound', 'cursor', 'new_members', 'root_input_changed',
    'helper_changed', 'enumeration_digest', 'excluded_bits', RUN_REASONS_FIELD, 'by_reason', 'by_class',
    'bound_deficit_seconds', 'remote_report', 'failing', 'failing_overflow',
}


class TestScheduleBlock:
    def test_planned_block_has_exactly_its_keys(self):
        selection = _selection(_MIXED)
        block = schedule_block(_dispatch(selection), _verify(*_green('a', 'b')), runner_is_local=True)
        assert set(block) == _PLANNED_KEYS
        assert (block['mode'], block['status'], block['run_key']) == ('log', 'planned', 'rk')
        assert (block['fit_id'], block['bound'], block['cursor'], block['new_members']) == (7, 8, 4, 3)
        assert block['prices'] == {'leak_full_runs': 25, 'delay_full_runs_per_request': 0.05,
                                   'false_red_full_runs': 0.05}
        assert block['root_input_changed'] is True
        assert block['helper_changed'] == ['a', 'b']
        assert block['enumeration_digest'] == selection.enumeration_digest
        assert block['excluded_bits'] == excluded_bits(selection)
        assert block['remote_report'] is None
        assert (block['failing'], block['failing_overflow']) == ([], 0)

    def test_by_reason_by_class_and_bound_deficit(self):
        block = schedule_block(_dispatch(_selection(_MIXED)), _verify(*_green('a', 'b')), runner_is_local=True)
        assert block['by_reason'] == {
            'value': {'files': 1, 'seconds': 3.0},
            'bound': {'files': 1, 'seconds': 3.0},
            'changed': {'files': 1, 'seconds': 3.0},
        }
        assert block['by_class'] == {'rest': {'files_run': 3, 'file_members': 9}}
        assert block['bound_deficit_seconds'] == pytest.approx(2.0)

    def test_run_reasons_decode_to_each_decision(self):
        run = {A1: RunReason.VALUE, A2: RunReason.VALUE, B3: RunReason.VALUE, B4: None}
        flags = {A1: (True, False), A2: (False, True), B3: (True, True)}
        selection = _selection(run, **flags)
        block = schedule_block(_dispatch(selection), _verify(*_green('a', 'b')), runner_is_local=True)
        decoded = decode_run_reasons(block[RUN_REASONS_FIELD], block['enumeration_digest'], ENUMERATION)
        assert decoded == {
            A1: FileRunCode(RunReason.VALUE, bound_due=True),
            A2: FileRunCode(RunReason.VALUE, rotation_turn=True),
            B3: FileRunCode(RunReason.VALUE, bound_due=True, rotation_turn=True),
            B4: FileRunCode(None),
        }

    def test_run_reasons_has_one_character_per_file(self):
        paths = _many(3246)
        selection = _selection(dict.fromkeys(paths, RunReason.CHANGED))
        block = schedule_block(_dispatch(selection, paths), _verify(), runner_is_local=True)
        assert len(block[RUN_REASONS_FIELD]) == 3246

    def test_failing_lists_the_failing_files_capped(self):
        paths = _many(FAILING_CAP + 5, module='a')
        selection = _selection({path: (None if i % 2 else RunReason.VALUE) for i, path in enumerate(paths)})
        ids = [_junit_id(path) for path in paths]
        verify = _verify(passed=False, failing_test_ids=ids, failing_test_ids_by_module={'a': ids})
        block = schedule_block(_dispatch(selection, paths), verify, runner_is_local=True)
        assert len(block['failing']) == FAILING_CAP
        assert block['failing_overflow'] == 5
        first = block['failing'][0]
        assert first == {
            'path': paths[0], 'cls': 'rest', 'uncovered_members': 2, 'value': 1.0, 'would_exclude': False,
        }
        assert block['failing'][1]['would_exclude'] is True

    def test_remote_report_only_for_a_remote_runner(self):
        verify = _verify(*_green('a', 'b'))
        verify.schedule_report = ScheduleReport(digest_matched=True, would_exclude=1)  # a field from step-12 on
        dispatch = _dispatch(_selection(_MIXED))
        assert schedule_block(dispatch, verify, runner_is_local=False)['remote_report'] == {
            'digest_matched': True, 'would_exclude': 1,
        }
        assert schedule_block(dispatch, verify, runner_is_local=True)['remote_report'] is None

    def test_unavailable_block(self):
        unavailable = ScheduleUnavailable(ScheduleUnavailableReason.NO_MODEL_FIT, 'no fit yet')
        block = schedule_block(_dispatch(unavailable), _verify(), runner_is_local=True)
        assert block == {
            'mode': 'log', 'status': 'unavailable', 'run_key': 'rk', 'reason': 'no_model_fit', 'detail': 'no fit yet',
        }

    def test_block_is_bounded_scenario_free(self):
        paths = _many(3246)
        selection = _selection({path: (None if i % 3 else RunReason.VALUE) for i, path in enumerate(paths)})
        failing = paths[:500]
        by_module: dict[str, list[str]] = {}
        for path in failing:
            by_module.setdefault(path.split('/')[0], []).append(_junit_id(path))
        ids = [i for module_ids in by_module.values() for i in module_ids]
        verify = _verify(passed=False, failing_test_ids=ids, failing_test_ids_by_module=by_module)
        block = schedule_block(_dispatch(selection, paths), verify, runner_is_local=False)
        assert block['failing_overflow'] == 500 - FAILING_CAP
        assert len(json.dumps(block)) < 12_000


def _many(count: int, module: str | None = None) -> tuple[str, ...]:
    return tuple(sorted(f'{module or f"m{i % 7}"}/tests/test_{i:05d}.py' for i in range(count)))


def _junit_id(path: str) -> str:
    relative = path.split('/', 1)[1]
    return f"{relative.removesuffix('.py').replace('/', '.')}::test_it"


class TestNextHeatCursor:
    @pytest.mark.parametrize('cursor', [0, 3, 17, 1_000])
    def test_is_the_next_rotation_turn_after_the_cursor(self, cursor):
        heat = next_heat_cursor(A1, cursor, PARAMS.bound_main_moves)
        assert heat > cursor
        assert is_rotation_turn(A1, heat, PARAMS.bound_main_moves)
        assert not any(is_rotation_turn(A1, c, PARAMS.bound_main_moves) for c in range(cursor + 1, heat))


def _member(request: str, commit: str, *, own: bool) -> TreeMember:
    return TreeMember(request_id=request, task_id=request, merge_commit=commit, tip=None, own=own)


class TestScheduleTree:
    def test_a_tree_on_main_has_nothing_in_flight_below(self):
        tree = TestedTree(base_commit='m', root_commit='m', members=(_member('own', 'x1', own=True),))
        other = TestedTree(base_commit='m', root_commit='m', members=(_member('o1', 'y1', own=True),))
        assert ScheduleTree.of(tree, [tree, other]) == ScheduleTree(tree=tree, in_flight_below=0)

    def test_a_tree_on_one_entry_of_three_members_has_one_below(self):
        below_members = tuple(_member(f'o{i}', f'y{i}', own=True) for i in range(3))
        below = TestedTree(base_commit='m', root_commit='m', members=below_members)
        tree = TestedTree(
            base_commit='y2', root_commit='m',
            members=(*(m.as_built_on() for m in below_members), _member('own', 'x1', own=True)),
        )
        unrelated = TestedTree(base_commit='m', root_commit='m', members=(_member('z', 'z1', own=True),))
        assert ScheduleTree.of(tree, [below, tree, unrelated]).in_flight_below == 1
