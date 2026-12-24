"""The merge gate's seam into the schedule (plans/rotating-merge-test-schedule-prd.md §6.3 to §6.5)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sqlite3
from datetime import UTC, datetime

import pytest
from _merge_test_schedule_fit import model_fit
from _merge_test_schedule_fixtures import SchedRepo, module_configs
from escalation.queue import EscalationQueue
from shared.run_events import EventType

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.flake_ledger import FlakeCallSite, FlakeSuppression, FlakeVerdict
from orchestrator.known_red_wire import CoveredCheck
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.merge_test_schedule.git_reads import GitCli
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
    BREACH_LIST_CAP,
    FAILING_CAP,
    ScheduledDispatch,
    ScheduleLanding,
    ScheduleTree,
    credited,
    main_probe_answered,
    next_heat_cursor,
    plan_at,
    plan_dispatch,
    record_landing,
    record_verdict_outcome,
    schedule_block,
    schedule_status,
)
from orchestrator.merge_test_schedule.run_reason_code import (
    RUN_REASONS_FIELD,
    FileRunCode,
    decode_run_reasons,
)
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    last_green_main_commit,
    read_would_leaks,
    schedule_db_path,
    write_model_fit,
)
from orchestrator.merge_test_schedule.wire import ScheduleReport
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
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
_SCHEDULE = MergeTestScheduleConfig()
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


_A2_KNOWN = CoveredCheck(module='a', test_id='tests/test_2.py::test_2', file=A2)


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

    @pytest.mark.defect('review:12427:4c0999b1c7c8')
    def test_suppressed_ids_walk_the_enumeration_a_bounded_number_of_times(self):
        # INV-8: mapping K failing ids to files walks the enumeration once per verdict, not once per id.
        def walks_for(count: int) -> int:
            ids = tuple(f'tests.test_3::t{n}' for n in range(count))
            enumeration = _CountingEnumeration(ENUMERATION)
            verify = _verify(
                *_green('a', 'b'), flake_suppression=_suppression(*ids),
                failing_test_ids=list(ids), failing_test_ids_by_module={'b': list(ids)},
            )
            assert credited(None, enumeration, PREFIXES, verify) == {'a': _all(A1, A2)}
            return enumeration.walks

        assert walks_for(500) == walks_for(1)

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


    def test_a_red_leg_left_only_with_known_reds_credits_its_module_but_their_files(self):
        verify = _verify(
            module_leg_unit('a', Leg.TEST, 1), *_green('b'), failing_test_ids=[],
            failing_test_ids_by_module={'a': []}, over_known_red=(_A2_KNOWN,),
        )
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'a': _all(A1), 'b': _all(B3, B4)}

    def test_a_remaining_id_beside_known_reds_credits_nothing_for_its_module(self):
        verify = _verify(
            module_leg_unit('a', Leg.TEST, 1), *_green('b'), passed=False, failing_test_ids=['tests/test_1.py::test_1'],
            failing_test_ids_by_module={'a': ['tests/test_1.py::test_1']}, over_known_red=(_A2_KNOWN,),
        )
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'b': _all(B3, B4)}

    def test_scenario_45_a_worker_death_red_credits_nothing_for_its_module(self):
        verify = dataclasses.replace(
            _verify(
                module_leg_unit('a', Leg.TEST, 1), *_green('b'), passed=False,
                failing_test_ids=[], failing_test_ids_by_module={'a': []},
            ),
            test_output="worker 'gw0' crashed while running 'a/tests/test_1.py::test_1'\n",
        )
        assert credited(None, ENUMERATION, PREFIXES, verify) == {'b': _all(B3, B4)}

class _CountingEnumeration(tuple):
    """An enumeration that counts how many times it is walked."""

    def __new__(cls, paths):
        enumeration = super().__new__(cls, paths)
        enumeration.walks = 0
        return enumeration

    def __iter__(self):
        self.walks += 1
        return super().__iter__()


class _VisitTally:
    """Counts the module-prefix checks made against the paths it hands out: one per file a mapping visits.

    A copy of the enumeration (a tuple, a dict) still holds these same path objects, so the tally sees every
    walk over the files whatever container a mapping walks, which a counting container cannot.
    """

    def __init__(self) -> None:
        self.visits = 0

    def paths(self, paths) -> tuple[str, ...]:
        tally = self

        class _Path(str):
            def startswith(self, *args, **kwargs) -> bool:
                tally.visits += 1
                return super().startswith(*args, **kwargs)

        return tuple(_Path(path) for path in paths)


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
        assert block['by_class'] == {'rest': {'files': 4, 'files_run': 3, 'file_members': 9}}
        assert block['bound_deficit_seconds'] == pytest.approx(2.0)

    def test_by_class_files_counts_every_enumerated_file_of_its_class(self):
        selection = _selection({A1: None, A2: RunReason.VALUE, B3: None, B4: RunReason.CHANGED})
        classes = {A1: FileClass.GUARD, A2: FileClass.GUARD, B3: FileClass.REST, B4: FileClass.REST}
        selection = dataclasses.replace(
            selection,
            decisions=tuple(dataclasses.replace(d, cls=classes[d.path]) for d in selection.decisions),
        )
        block = schedule_block(_dispatch(selection), _verify(*_green('a', 'b')), runner_is_local=True)
        assert block['by_class'] == {
            'guard': {'files': 2, 'files_run': 1, 'file_members': 3},
            'rest': {'files': 2, 'files_run': 1, 'file_members': 3},
        }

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
        vars(verify)['schedule_report'] = ScheduleReport(digest_matched=True, would_exclude=1)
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


    def test_thousands_of_failing_ids_map_every_failing_file(self):
        paths = _many(3246)
        selection = _selection({path: (None if i % 3 else RunReason.VALUE) for i, path in enumerate(paths)})
        by_module: dict[str, list[str]] = {}
        for path in paths:
            for n in range(2):
                by_module.setdefault(path.split('/')[0], []).append(_junit_id(path).replace('test_it', f'test_{n}'))
        ids = [i for module_ids in by_module.values() for i in module_ids]
        verify = _verify(passed=False, failing_test_ids=ids, failing_test_ids_by_module=by_module)
        block = schedule_block(_dispatch(selection, paths), verify, runner_is_local=True)
        assert block['failing_overflow'] == 3246 - FAILING_CAP
        assert [entry['path'] for entry in block['failing']] == list(paths[:FAILING_CAP])


    @pytest.mark.defect('review:12427:4c0999b1c7c8')
    def test_failing_ids_visit_each_file_a_bounded_number_of_times(self):
        # INV-8: schedule_block runs in the pool's _emit on the loop thread; K failing ids must not cost K x N.
        def visits_for(count: int) -> int:
            tally = _VisitTally()
            paths = tally.paths(ENUMERATION)
            selection = _selection(dict(zip(paths, (None, RunReason.VALUE, RunReason.VALUE, None), strict=True)))
            ids = [f'tests.test_3::t{n}' for n in range(count)]
            verify = _verify(passed=False, failing_test_ids=ids, failing_test_ids_by_module={'b': ids})
            block = schedule_block(_dispatch(selection, paths), verify, runner_is_local=True)
            assert [entry['path'] for entry in block['failing']] == [B3]
            return tally.visits

        assert visits_for(500) == visits_for(1)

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


# --- the effectful half: real repository, store, event store and escalation queue ---------------------------

_FILES = {A1: 'def test_1(): pass\n', A2: 'def test_2(): pass\n', B3: 'def test_3(): pass\n', B4: 'def test_4(): pass\n',
          'a/src/x.py': 'X = 1\n', 'README.md': 'r\n'}
_MODULES = module_configs(PREFIXES)


@pytest.fixture
def repo(tmp_path) -> SchedRepo:
    return SchedRepo.init(tmp_path / 'project', _FILES)


def _config(repo: SchedRepo, mode: str = 'log') -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=repo.root, merge_test_schedule=MergeTestScheduleConfig(mode=Mode(mode)),
    )


def _store(repo: SchedRepo) -> ScheduleStore:
    return ScheduleStore(schedule_db_path(repo.root))


def _tree(repo: SchedRepo) -> ScheduleTree:
    tip = repo.branch_commit({'README.md': 'tip\n'})
    own = TreeMember(request_id='req-own', task_id='42', merge_commit=tip, tip=None, own=True)
    return ScheduleTree(tree=TestedTree(base_commit=repo.head(), root_commit=repo.head(), members=(own,)),
                        in_flight_below=0)


async def _fit(repo: SchedRepo, seconds: float = 1e6) -> None:
    await write_model_fit(_store(repo), model_fit(seconds=dict.fromkeys(ENUMERATION, seconds)), {'file_runs': 0})


def _moves(repo: SchedRepo) -> list[tuple[str, int, str | None, str]]:
    conn = sqlite3.connect(f'{_store(repo).path.as_uri()}?mode=ro', uri=True)
    try:
        return conn.execute('SELECT tip_commit, members, run_key, mode FROM main_move ORDER BY seq').fetchall()
    finally:
        conn.close()


@pytest.mark.medium
@pytest.mark.asyncio
class TestPlanDispatch:
    async def test_mode_off_returns_none_and_creates_no_store(self, repo):
        assert await plan_dispatch(_config(repo, 'off'), _MODULES, _tree(repo), now=NOW) is None
        assert not _store(repo).path.exists()

    async def test_no_fit_is_unavailable_with_the_snapshot_kept(self, repo):
        dispatch = await plan_dispatch(_config(repo), _MODULES, _tree(repo), now=NOW)
        assert dispatch is not None and dispatch.snapshot is not None
        assert isinstance(dispatch.planned, ScheduleUnavailable)
        assert dispatch.planned.reason is ScheduleUnavailableReason.NO_MODEL_FIT
        assert (dispatch.configured, dispatch.mode) == (Mode.LOG, Mode.LOG)
        assert dispatch.wire is None

    async def test_an_empty_store_runs_everything_for_no_coverage(self, repo):
        await _fit(repo)
        dispatch = await plan_dispatch(_config(repo), _MODULES, _tree(repo), now=NOW)
        assert dispatch is not None and dispatch.selection is not None
        assert {d.run for d in dispatch.selection.decisions} == {RunReason.NO_COVERAGE}
        assert dispatch.wire is not None and dispatch.wire.mode == 'log'

    async def test_each_call_advances_the_cursor_once_and_keeps_its_own(self, repo):
        await _fit(repo)
        config, tree = _config(repo), _tree(repo)
        first = await plan_dispatch(config, _MODULES, tree, now=NOW)
        pair = await asyncio.gather(*(plan_dispatch(config, _MODULES, tree, now=NOW) for _ in range(2)))
        cursors = [d.selection.cursor for d in (first, *pair) if d is not None and d.selection is not None]
        assert cursors[0] == 1
        assert sorted(cursors[1:]) == [2, 3]
        assert all(d.snapshot.cursor == d.selection.cursor for d in (first, *pair) if d and d.snapshot and d.selection)
        assert len({d.run_key for d in (first, *pair) if d}) == 3

    async def test_a_locked_store_is_unavailable_and_nothing_raises(self, repo):
        await _fit(repo)
        conn = sqlite3.connect(_store(repo).path, isolation_level=None)
        conn.execute('BEGIN EXCLUSIVE')
        try:
            dispatch = await plan_dispatch(_config(repo), _MODULES, _tree(repo), now=NOW)
        finally:
            conn.execute('ROLLBACK')
            conn.close()
        assert dispatch is not None and isinstance(dispatch.planned, ScheduleUnavailable)
        assert dispatch.planned.reason in {
            ScheduleUnavailableReason.STATE_UNREADABLE, ScheduleUnavailableReason.CURSOR_UNAVAILABLE,
        }

    async def test_no_tree_is_tip_unresolved(self, repo):
        dispatch = await plan_dispatch(_config(repo), _MODULES, None, now=NOW)
        assert dispatch is not None and isinstance(dispatch.planned, ScheduleUnavailable)
        assert dispatch.planned.reason is ScheduleUnavailableReason.TIP_UNRESOLVED
        assert dispatch.planned.detail == 'no tested tree reached this dispatch'

    async def test_plan_at_replans_the_same_selection(self, repo):
        await _fit(repo)
        config, tree = _config(repo), _tree(repo)
        dispatch = await plan_dispatch(config, _MODULES, tree, now=NOW)
        assert dispatch is not None and dispatch.selection is not None
        again = await plan_at(config, _MODULES, tree, dispatch.selection.cursor, now=NOW)
        assert again is not None and again.selection == dispatch.selection


def _left_out_dispatch(repo: SchedRepo, run: dict[str, RunReason | None], tree: ScheduleTree | None = None):
    selection = _selection(run)
    snapshot = ScheduleSnapshot(
        tip_commit=selection.tip_commit, new_members=1, cursor=selection.cursor,
        files=tuple(_state(path, None) for path in sorted(run)), helper_changed_modules=frozenset(),
        root_input_changed=False, must_run=frozenset(), full_breadth=False, taken_at=NOW,
    )
    return ScheduledDispatch(
        run_key='rk-1', configured=Mode.LOG, mode=Mode.LOG, params=PARAMS, snapshot=snapshot, planned=selection,
        tree=tree or _tree(repo), store=_store(repo), git=GitCli(repo.root, 'main'), config=_SCHEDULE,
    )


def _red(*module_ids: tuple[str, str]) -> VerifyResult:
    by_module: dict[str, list[str]] = {}
    for module, test_id in module_ids:
        by_module.setdefault(module, []).append(test_id)
    ids = [test_id for _module, test_id in module_ids]
    return _verify(*_green('b'), module_leg_unit('a', Leg.TEST, 1), passed=False, failing_test_ids=ids,
                   failing_test_ids_by_module=by_module)


_A1_RED = ('a', 'tests.test_1::test_1')
_RUN_ALL_BUT_A1 = {A1: None, A2: RunReason.VALUE, B3: RunReason.VALUE, B4: None}


@pytest.mark.medium
@pytest.mark.asyncio
class TestRecordVerdictOutcome:
    async def test_covers_only_credited_files(self, repo):
        dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
        await record_verdict_outcome(dispatch, _red(_A1_RED), _MODULES, tip_commit=repo.head(),
                                     infrastructure_red=False, now=NOW)
        git = GitCli(repo.root, 'main')
        covered = {path for path in ENUMERATION if last_green_main_commit(_store(repo), git, path, config=_SCHEDULE) is not None}
        assert covered == {B3}

    async def test_a_red_on_left_out_files_writes_would_leaks(self, repo):
        dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
        await record_verdict_outcome(dispatch, _red(_A1_RED), _MODULES, tip_commit=repo.head(),
                                     infrastructure_red=False, now=NOW)
        (row,) = await read_would_leaks(_store(repo))
        assert (row.run_key, row.file, row.settled, row.cursor) == ('rk-1', A1, False, 4)
        assert row.heat_from_cursor == next_heat_cursor(A1, 4, PARAMS.bound_main_moves)
        assert (row.request_ids, row.task_ids, row.observed_at) == (frozenset({'req-own'}), frozenset({'42'}), NOW)

    @pytest.mark.parametrize(
        ('verdict_ids', 'infra'),
        [
            ((_A1_RED,), True),
            ((_A1_RED, ('a', 'tests.test_2::test_2')), False),
            ((_A1_RED, ('a', 'tests.test_missing::t')), False),
        ],
        ids=['infrastructure_red', 'one_failing_file_selected', 'unmapped_id'],
    )
    async def test_no_would_leak(self, repo, verdict_ids, infra):
        dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
        await record_verdict_outcome(dispatch, _red(*verdict_ids), _MODULES, tip_commit=repo.head(),
                                     infrastructure_red=infra, now=NOW)
        assert await read_would_leaks(_store(repo)) == ()

    async def test_thousands_of_failing_ids_on_one_left_out_file_write_one_would_leak(self, repo):
        dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
        many = [('a', f'tests.test_1::test_{n}') for n in range(3000)]
        await record_verdict_outcome(dispatch, _red(*many), _MODULES, tip_commit=repo.head(),
                                     infrastructure_red=False, now=NOW)
        assert [row.file for row in await read_would_leaks(_store(repo))] == [A1]

    @pytest.mark.defect('review:12427:4c0999b1c7c8')
    async def test_failing_ids_visit_each_file_a_bounded_number_of_times(self, repo):
        # INV-8: record_verdict_outcome runs on the loop thread; K failing ids must not cost K x N.
        async def visits_for(count: int) -> int:
            tally = _VisitTally()
            a1, a2, b3, b4 = tally.paths(ENUMERATION)
            dispatch = _left_out_dispatch(repo, {a1: None, a2: RunReason.VALUE, b3: RunReason.VALUE, b4: None})
            many = [('a', f'tests.test_1::test_{n}') for n in range(count)]
            await record_verdict_outcome(dispatch, _red(*many), _MODULES, tip_commit=repo.head(),
                                         infrastructure_red=False, now=NOW)
            assert A1 in {row.file for row in await read_would_leaks(_store(repo))}
            return tally.visits

        assert await visits_for(500) == await visits_for(1)

    async def test_scenario_28_a_leg_red_only_on_a_known_red_covers_its_module_but_that_file(self, repo):
        dispatch = _left_out_dispatch(repo, dict.fromkeys(ENUMERATION, RunReason.VALUE))
        verdict = _verify(
            module_leg_unit('a', Leg.TEST, 1), *_green('b'), failing_test_ids=[],
            failing_test_ids_by_module={'a': []}, over_known_red=(_A2_KNOWN,),
        )
        await record_verdict_outcome(dispatch, verdict, _MODULES, tip_commit=repo.head(),
                                     infrastructure_red=False, now=NOW)
        git = GitCli(repo.root, 'main')
        covered = {path for path in ENUMERATION if last_green_main_commit(_store(repo), git, path, config=_SCHEDULE) is not None}
        assert covered == {A1, B3, B4}

    async def test_a_passed_verdict_writes_no_would_leak(self, repo):
        dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
        await record_verdict_outcome(dispatch, _verify(*_green('a', 'b')), _MODULES, tip_commit=repo.head(),
                                     infrastructure_red=False, now=NOW)
        assert await read_would_leaks(_store(repo)) == ()

    async def test_an_unwritable_store_warns_and_never_raises(self, repo, caplog):
        if os.geteuid() == 0:
            pytest.skip('root writes through a read-only directory')
        data = _store(repo).path.parent
        data.mkdir(parents=True)
        data.chmod(0o500)
        try:
            with caplog.at_level('WARNING'):
                await record_verdict_outcome(_left_out_dispatch(repo, _RUN_ALL_BUT_A1), _red(_A1_RED), _MODULES,
                                             tip_commit=repo.head(), infrastructure_red=False, now=NOW)
        finally:
            data.chmod(0o700)
        assert any(record.levelname == 'WARNING' for record in caplog.records)


@pytest.mark.medium
@pytest.mark.asyncio
class TestMainProbeAnswered:
    async def _with_row(self, repo):
        dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
        await record_verdict_outcome(dispatch, _red(_A1_RED), _MODULES, tip_commit=repo.head(),
                                     infrastructure_red=False, now=NOW)
        return dispatch

    async def test_an_answer_settles_the_rows(self, repo):
        await main_probe_answered(await self._with_row(repo), preexisting=False)
        assert [row.settled for row in await read_would_leaks(_store(repo))] == [True]

    async def test_a_preexisting_break_leaves_them(self, repo):
        await main_probe_answered(await self._with_row(repo), preexisting=True)
        assert [row.settled for row in await read_would_leaks(_store(repo))] == [False]


@pytest.mark.medium
@pytest.mark.asyncio
class TestRecordLanding:
    @pytest.fixture
    def events(self, tmp_path) -> EventStore:
        return EventStore(tmp_path / 'runs.db', run_id='run-1')

    @pytest.fixture
    def queue(self, tmp_path) -> EscalationQueue:
        return EscalationQueue(tmp_path / 'escalations')

    def _landing(self, repo, dispatch, files=None) -> ScheduleLanding:
        moved_from = repo.head()
        tip = repo.commit(files or {'README.md': f'{moved_from}\n'})
        return ScheduleLanding(dispatch=dispatch, tip_commit=tip, moved_from=moved_from, members=2, task_id='42')

    async def test_writes_one_move_with_the_run_key(self, repo, events, queue):
        await _fit(repo)
        dispatch = await plan_dispatch(_config(repo), _MODULES, _tree(repo), now=NOW)
        assert dispatch is not None
        landing = self._landing(repo, dispatch)
        await record_landing(_config(repo), landing, event_store=events, escalation_queue=queue, now=NOW)
        assert _moves(repo)[-1] == (landing.tip_commit, 2, dispatch.run_key, 'log')
        assert events.fetch_recent_events_by_type(EventType.merge_schedule_bound_breach, limit=5) == []

    async def test_a_left_out_bound_due_file_is_a_breach_event_and_one_escalation(self, repo, events, queue):
        dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
        await record_landing(_config(repo), self._landing(repo, dispatch), event_store=events,
                             escalation_queue=queue, now=NOW)
        (row,) = events.fetch_recent_events_by_type(EventType.merge_schedule_bound_breach, limit=5)
        assert row['data']['run_key'] == 'rk-1'
        assert row['data']['count'] == 2
        assert row['data']['breaches'] == [
            {'path': A1, 'uncovered': None, 'bound': 8}, {'path': B4, 'uncovered': None, 'bound': 8},
        ]
        (esc,) = queue.get_pending()
        assert (esc.category, esc.level) == ('merge_schedule_bound_breach', 1)
        assert A1 in esc.summary + esc.detail and B4 in esc.detail

    async def test_the_escalation_lists_at_most_the_cap_plus_an_overflow(self, repo, events, queue):
        paths = _many(BREACH_LIST_CAP + 3, module='a')
        repo.commit(dict.fromkeys(paths, 'def test_x(): pass\n'))
        dispatch = _left_out_dispatch(repo, dict.fromkeys(paths))
        await record_landing(_config(repo), self._landing(repo, dispatch), event_store=events,
                             escalation_queue=queue, now=NOW)
        (esc,) = queue.get_pending()
        assert sum(path in esc.detail for path in paths) == BREACH_LIST_CAP
        assert '3 more' in esc.detail

    async def test_a_second_breach_folds_into_the_pending_escalation(self, repo, events, queue):
        for _ in range(2):
            dispatch = _left_out_dispatch(repo, _RUN_ALL_BUT_A1)
            await record_landing(_config(repo), self._landing(repo, dispatch), event_store=events,
                                 escalation_queue=queue, now=NOW)
        assert len(events.fetch_recent_events_by_type(EventType.merge_schedule_bound_breach, limit=5)) == 2
        assert len(queue.get_pending()) == 1

    async def test_no_dispatch_writes_a_move_with_a_fresh_key(self, repo, events, queue):
        landing = self._landing(repo, None)
        await record_landing(_config(repo), landing, event_store=events, escalation_queue=queue, now=NOW)
        tip, members, run_key, mode = _moves(repo)[-1]
        assert (tip, members, mode) == (landing.tip_commit, 2, 'log')
        assert run_key

    async def test_mode_off_writes_nothing(self, repo, events, queue):
        await record_landing(_config(repo, 'off'), self._landing(repo, None), event_store=events,
                             escalation_queue=queue, now=NOW)
        assert not _store(repo).path.exists()


@pytest.mark.medium
@pytest.mark.asyncio
class TestScheduleStatus:
    async def test_reports_modes_cursor_fit_and_last_block(self, repo):
        await _fit(repo)
        await plan_dispatch(_config(repo), _MODULES, _tree(repo), now=NOW)
        block = {'mode': 'log', 'status': 'planned', 'run_key': 'rk', 'cursor': 1, 'fit_id': 1}
        status = schedule_status(_config(repo), {'data': {'schedule': block}})
        assert status['configured_mode'] == 'log'
        assert status['effective_mode'] == 'log'
        assert status['cursor'] == 1
        assert status['latest_fit_id'] == 1
        assert status['last_block']['run_key'] == 'rk'

    async def test_no_store_and_no_row(self, repo):
        status = schedule_status(_config(repo), None)
        assert (status['cursor'], status['latest_fit_id'], status['last_block']) == (0, None, None)

    async def test_an_unreadable_store_is_unknown_with_a_reason(self, repo):
        path = _store(repo).path
        path.parent.mkdir(parents=True)
        path.write_bytes(b'not a database at all, just bytes' * 10)
        status = schedule_status(_config(repo), None)
        assert status['effective_mode'] == 'unknown'
        assert status['cursor'] == 'unknown'
        assert status['reason']
