"""The typed documents of the test-unit cache (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, task 15444)."""

from __future__ import annotations

import copy
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from _verify_cache_test_units import build, run, rust_unit

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import parts

_STOP_AT = '2026-12-25T18:00:00+00:00'
_PROGRAM = 'reify-eval::harness_modal@debug'
_UNIT = f'{_PROGRAM}$free_vibration::cantilever'


def _session() -> dict[str, Any]:
    return {
        'schema': docs.SESSION_SCHEMA,
        'role': 'merge',
        'retry': False,
        'warm_base': False,
        'classes': {'rust': 'log', 'infra': 'on'},
        'pinned_units': ['scripts/check.sh'],
        'pinned_programs': [_PROGRAM],
        'flake_debt': {'readable': True, 'units': [_UNIT]},
        'spot_check': {'share': 0.02, 'seed': 'b1e5'},
        'canary': 'due',
        'stop_at': _STOP_AT,
        'recordings': 'recordings.json.gz',
    }


def _program(*, built: bool, inputs: bool = True) -> dict[str, Any]:
    entry: dict[str, Any] = {
        'program': _PROGRAM,
        'selection': 'sel-1',
        'facts': {'rustc': '1.92.0', 'packages': 'workspace'},
    }
    if built:
        entry['path'] = 'target/debug/deps/harness_modal-0123'
        entry['tests'] = ['free_vibration::cantilever', 'free_vibration::plate']
        if inputs:
            entry['inputs'] = ['crates/reify-eval/src/lib.rs', 'Cargo.lock']
            entry['input_dirs'] = ['crates/reify-eval']
            entry['input_env'] = {'RUSTFLAGS': None, 'CARGO_PROFILE': 'debug'}
    return entry


def _programs(*, built: bool, inputs: bool = True) -> dict[str, Any]:
    return {
        'schema': docs.PROGRAMS_SCHEMA,
        'class': 'rust',
        'launch': {'files': ['.config/nextest.toml'], 'facts': {'nextest': '0.9.136'}},
        'programs': [_program(built=built, inputs=inputs)],
    }


def _build_answer() -> dict[str, Any]:
    other = 'reify-core::lib@debug'
    return {
        'schema': docs.BUILD_SCHEMA,
        'build': [_PROGRAM],
        'left_out': [{'program': other, 'tests': ['parse::empty']}],
        'would_leave_out': [{'program': _PROGRAM, 'tests': ['free_vibration::cantilever']}],
    }


def _start(env: object = (0, 1)) -> dict[str, Any]:
    """A process start; in a document its environment names variables of the document's parts."""
    return {
        'env': list(env) if isinstance(env, tuple) else env,
        'cpus': 8,
        'affinity': [0, 1, 2, 3],
        'limits': {'nofile': [1024, 4096], 'stack': [None, None]},
    }


def _parts() -> dict[str, Any]:
    """The parts _recorded_run and _recorded_build name by number."""
    return {
        'observations': [
            {'kind': 'tracked', 'path': 'crates/reify-eval/data/beam.json', 'answer': 'blob:1f 100644'},
            {'kind': 'absent', 'path': 'target/debug/libfoo.so', 'answer': 'absent'},
            {'kind': 'tracked', 'path': 'crates/reify-eval/src/lib.rs', 'answer': 'blob:2e 100644'},
        ],
        'observation_sets': [[0, 1], [2]],
        'variables': [['PATH', '/usr/bin'], ['DF_VERIFY_ROLE', 'task']],
        'launches': [{'start': _start(), 'files': {'.config/nextest.toml': 'sha256:aa'}, 'facts': {'nextest': '0.9.136'}}],
    }


def _recorded_run() -> dict[str, Any]:
    return {
        'test_unit': _UNIT,
        'class': 'rust',
        'code': ['identity-1'],
        'command': {'argv': ['target/debug/deps/harness_modal-0123', '--exact', 'free_vibration::cantilever'],
                    'cwd': '@DF_CHECKOUT@/crates/reify-eval', 'start': _start()},
        'launch': 0,
        'observations': 0,
        'outputs': [{'placeholder': '{output:0}', 'content': 'Y291bnRzOiAzCg=='}],
        'cpu_seconds': 0.75,
        'wall_seconds': 1.5,
        'ran_at': '2026-12-25T17:00:00+00:00',
    }


def _recorded_build() -> dict[str, Any]:
    return {
        'program': _PROGRAM,
        'class': 'rust',
        'selection': 'sel-1',
        'identity': 'identity-1',
        'tests': ['free_vibration::cantilever', 'free_vibration::plate'],
        'inputs': 1,
        'input_env': {'RUSTFLAGS': None},
        'facts': {'rustc': '1.92.0', 'packages': 'workspace'},
        'built_at': '2026-12-25T16:59:00+00:00',
    }


def _unit_report(**changes: Any) -> dict[str, Any]:
    entry = {
        'test_unit': _UNIT,
        'class': 'rust',
        'decision': 'replay',
        'reason': 'held',
        'ended': 'replayed',
        'cpu_seconds': None,
        'tracer_cpu_seconds': None,
        'cites': {'recording_id': 4, 'evidence_event_id': 77},
        'cited_cpu_seconds': 0.75,
        'differing': [],
        'differed': [],
        'of_no_use_to_begin': False,
        'unheld': None,
    }
    entry.update(changes)
    return entry


def _report(**changes: Any) -> dict[str, Any]:
    report: dict[str, Any] = {
        'schema': docs.REPORT_SCHEMA,
        'host': 'runner-1',
        'ending': 'closed',
        'built': [{'program': _PROGRAM, 'tests': ['free_vibration::cantilever']}],
        'left_out': [{'program': 'reify-core::lib@debug', 'tests': ['parse::empty'],
                      'cites': {'build_id': 9, 'evidence_event_id': 71}}],
        'units': [
            _unit_report(),
            _unit_report(test_unit='scripts/check.sh', **{'class': 'infra'}, decision='run', reason='no_recording',
                         ended='passed', cpu_seconds=2.0, tracer_cpu_seconds=0.5, cites=None, cited_cpu_seconds=None,
                         differing=['env'], differed=['HOME']),
        ],
        'parts': _parts(),
        'recordings': [_recorded_run()],
        'builds': [_recorded_build()],
        'checked_builds': [_PROGRAM],
        'not_recorded': {'live': 2},
        'divergences': [],
        'drawn': ['reify-core::lib@debug'],
        'canary': 'passed',
    }
    report.update(changes)
    report['complete'] = True
    return report


def _text(raw: object) -> str:
    return json.dumps(raw)


def _refused(load, raw: object, *named: str) -> None:
    with pytest.raises(docs.DocumentError) as caught:
        load(_text(raw) if not isinstance(raw, str) else raw)
    for name in named:
        assert name in str(caught.value), str(caught.value)


class TestSession:
    def test_a_session_round_trips(self):
        session = docs.load_session(_text(_session()))

        assert docs.load_session(docs.dump_session(session)) == session
        assert session.role == 'merge'
        assert session.classes == {docs.TestUnitClass.RUST: docs.ClassState.LOG,
                                   docs.TestUnitClass.INFRA: docs.ClassState.ON}
        assert session.pinned_programs == frozenset({_PROGRAM})
        assert session.flake_debt.units == frozenset({_UNIT})
        assert session.stop_at == datetime(2026, 12, 25, 18, tzinfo=UTC)

    def test_its_command_ends_the_margin_before_its_stop(self):
        session = docs.load_session(_text(_session()))

        assert session.stop_at - session.command_ends_at == timedelta(seconds=docs.STOP_MARGIN_SECONDS)

    def test_an_unknown_key_is_refused_by_name(self):
        _refused(docs.load_session, {**_session(), 'colour': 'red'}, 'colour')

    def test_a_missing_key_is_refused_by_name(self):
        raw = _session()
        del raw['canary']
        _refused(docs.load_session, raw, 'canary')

    def test_another_schema_is_refused(self):
        _refused(docs.load_session, {**_session(), 'schema': 'df.verify-session/2'}, 'schema', 'df.verify-session/2')

    @pytest.mark.parametrize(('name', 'value'), [
        ('retry', 'no'), ('role', 'nightly'), ('classes', {'rust': 'auto'}), ('classes', {'cobol': 'log'}),
        ('spot_check', {'share': 1.5, 'seed': 'x'}), ('pinned_units', 'one'), ('canary', True), ('canary', 'maybe'),
    ])
    def test_a_wrongly_typed_field_is_refused_by_name(self, name, value):
        _refused(docs.load_session, {**_session(), name: value}, name)

    @pytest.mark.parametrize('canary', ['not_due', 'due', 'passed', 'failed'])
    def test_it_says_where_its_canary_is_and_so_does_its_report(self, canary):
        session = docs.load_session(_text({**_session(), 'canary': canary}))
        report = docs.load_report(_text({**_report(), 'canary': canary, 'complete': True}))

        assert session.canary is report.canary is docs.CanaryState(canary)
        assert docs.load_session(docs.dump_session(session)) == session

    @pytest.mark.parametrize(('given', 'reason'), [
        ({}, None), ({'canary': 'due'}, None), ({'canary': 'passed'}, None),
        ({'canary': 'failed'}, docs.DecisionReason.CANARY_FAILED),
        ({'retry': True}, docs.DecisionReason.RETRY),
        ({'retry': True, 'canary': 'failed'}, docs.DecisionReason.RETRY),
    ])
    def test_it_runs_everything_as_a_retry_or_once_its_canary_failed(self, given, reason):
        assert docs.load_session(_text({**_session(), **given})).runs_everything is reason

    def test_a_naive_stop_time_is_refused(self):
        _refused(docs.load_session, {**_session(), 'stop_at': '2026-12-25T18:00:00'}, 'stop_at')

    def test_unreadable_flake_debt_names_no_units(self):
        raw = {**_session(), 'flake_debt': {'readable': False, 'units': [_UNIT]}}
        _refused(docs.load_session, raw, 'flake_debt')

    def test_unreadable_flake_debt_without_units_loads(self):
        session = docs.load_session(_text({**_session(), 'flake_debt': {'readable': False, 'units': []}}))

        assert not session.flake_debt.readable

    def test_it_can_name_classes_whose_units_run_unobserved(self):
        session = replace(docs.load_session(_text(_session())), unobserved_classes=frozenset({docs.TestUnitClass.INFRA}))

        assert docs.load_session(docs.dump_session(session)) == session

    def test_a_document_without_unobserved_classes_loads_and_one_naming_none_has_no_such_key(self):
        session = docs.load_session(_text(_session()))

        assert session.unobserved_classes == frozenset()
        assert 'unobserved_classes' not in json.loads(docs.dump_session(session))

    def test_an_unobserved_class_it_does_not_list_is_refused_by_name(self):
        _refused(docs.load_session, {**_session(), 'unobserved_classes': ['gui']}, 'unobserved_classes', 'gui')

    def test_text_that_is_not_json_is_refused(self):
        _refused(docs.load_session, '{"schema": ', 'session')


class TestPrograms:
    def test_a_begin_document_loads(self):
        programs = docs.load_programs(_text(_programs(built=False)), docs.ProgramsCall.BEGIN)

        [entry] = programs.programs
        assert programs.unit_class is docs.TestUnitClass.RUST
        assert entry.program == _PROGRAM
        assert entry.built is None
        assert programs.launch.files == ('.config/nextest.toml',)

    def test_an_open_document_loads_with_its_build_inputs(self):
        programs = docs.load_programs(_text(_programs(built=True)), docs.ProgramsCall.OPEN)

        [entry] = programs.programs
        assert entry.built is not None
        assert entry.built.tests == ('free_vibration::cantilever', 'free_vibration::plate')
        assert entry.built.inputs is not None
        assert entry.built.inputs.env == {'RUSTFLAGS': None, 'CARGO_PROFILE': 'debug'}

    def test_an_open_document_without_inputs_loads_without_build_inputs(self):
        programs = docs.load_programs(_text(_programs(built=True, inputs=False)), docs.ProgramsCall.OPEN)

        [entry] = programs.programs
        assert entry.built is not None
        assert entry.built.inputs is None

    @pytest.mark.parametrize('field', ['path', 'tests', 'inputs'])
    def test_begin_refuses_a_field_only_open_carries(self, field):
        raw = _programs(built=False)
        raw['programs'][0][field] = _program(built=True)[field]
        _refused(lambda text: docs.load_programs(text, docs.ProgramsCall.BEGIN), raw, field)

    @pytest.mark.parametrize('field', ['path', 'tests'])
    def test_open_requires_the_path_and_the_tests(self, field):
        raw = _programs(built=True)
        del raw['programs'][0][field]
        _refused(lambda text: docs.load_programs(text, docs.ProgramsCall.OPEN), raw, field)

    @pytest.mark.parametrize('field', ['input_dirs', 'input_env'])
    def test_build_inputs_come_all_together(self, field):
        raw = _programs(built=True)
        del raw['programs'][0][field]
        _refused(lambda text: docs.load_programs(text, docs.ProgramsCall.OPEN), raw, field)

    def test_a_program_without_the_packages_fact_is_refused(self):
        raw = _programs(built=False)
        del raw['programs'][0]['facts']['packages']
        _refused(lambda text: docs.load_programs(text, docs.ProgramsCall.BEGIN), raw, 'packages')

    def test_a_program_named_twice_is_refused(self):
        raw = _programs(built=False)
        raw['programs'].append(copy.deepcopy(raw['programs'][0]))
        _refused(lambda text: docs.load_programs(text, docs.ProgramsCall.BEGIN), raw, _PROGRAM)

    @pytest.mark.parametrize('name', ['reify-eval::harness_modal', '@debug', 'a$b@debug'])
    def test_a_program_name_without_its_pass_is_refused(self, name):
        raw = _programs(built=False)
        raw['programs'][0]['program'] = name
        _refused(lambda text: docs.load_programs(text, docs.ProgramsCall.BEGIN), raw, name)


class TestBuildAnswer:
    def test_a_build_answer_round_trips(self):
        answer = docs.load_build_answer(_text(_build_answer()))

        assert docs.load_build_answer(docs.dump_build_answer(answer)) == answer
        assert answer.build == (_PROGRAM,)
        assert answer.left_out[0].tests == ('parse::empty',)

    def test_a_program_both_built_and_left_out_is_refused(self):
        raw = _build_answer()
        raw['left_out'].append({'program': _PROGRAM, 'tests': []})
        _refused(docs.load_build_answer, raw, _PROGRAM)

    def test_what_would_be_left_out_is_built(self):
        raw = _build_answer()
        raw['would_leave_out'] = [{'program': 'reify-other::x@debug', 'tests': []}]
        _refused(docs.load_build_answer, raw, 'would_leave_out', 'reify-other::x@debug')


_POLICY = '''
schema = "df.verify-policy/1"
second_roots = ["/opt/reify-canon/ws"]

[[fix]]
name = "DF_VERIFY_ROLE"
value = "task"
reason = "a test needs a role; any one will do"

[[remove]]
name = "NEXTEST_RUN_ID"
reason = "new for every run"

[[ignore]]
path = "/var/cache/fontconfig"
reason = "font cache"

[[never_trace]]
unit = "scripts/uses_strace.sh"
reason = "it runs strace itself"
owner = { task = 12935 }

[[never_record_build]]
program = "reify-eval::harness_modal@debug"
reason = "unstable content identity"
owner = { ratification = "rat-0042" }
'''


def _policy_with(section: str) -> str:
    return 'schema = "df.verify-policy/1"\n' + section


class TestPolicy:
    def test_a_policy_loads(self):
        policy = docs.load_policy(_POLICY)

        assert policy.fix == (docs.FixedVariable('DF_VERIFY_ROLE', 'task', 'a test needs a role; any one will do'),)
        assert policy.remove[0].name == 'NEXTEST_RUN_ID'
        assert policy.ignore[0].path == '/var/cache/fontconfig'
        assert policy.never_trace[0].owner == docs.Owner(task=12935)
        assert policy.never_record_build[0].owner == docs.Owner(ratification='rat-0042')
        assert policy.second_roots == ('/opt/reify-canon/ws',)

    def test_a_policy_with_only_its_schema_has_no_rows(self):
        policy = docs.load_policy(_policy_with(''))

        assert (policy.fix, policy.remove, policy.ignore, policy.never_trace) == ((), (), (), ())

    @pytest.mark.parametrize('kind', ['never_trace', 'never_record_build'])
    def test_a_row_that_can_hide_an_input_needs_an_owner(self, kind):
        subject = 'unit = "s.sh"' if kind == 'never_trace' else f'program = "{_PROGRAM}"'
        _refused(docs.load_policy, _policy_with(f'[[{kind}]]\n{subject}\nreason = "r"\n'), 'owner')

    @pytest.mark.parametrize('owner', ['{}', '{ task = 1, ratification = "r" }', '{ task = "12" }'])
    def test_an_owner_is_exactly_one_task_or_ratification(self, owner):
        text = _policy_with(f'[[never_trace]]\nunit = "s.sh"\nreason = "r"\nowner = {owner}\n')
        _refused(docs.load_policy, text, 'owner')

    def test_a_row_without_a_reason_is_refused(self):
        _refused(docs.load_policy, _policy_with('[[remove]]\nname = "X"\n'), 'reason')

    def test_a_variable_both_fixed_and_removed_is_refused(self):
        text = _policy_with('[[fix]]\nname = "X"\nvalue = "1"\nreason = "r"\n[[remove]]\nname = "X"\nreason = "r"\n')
        _refused(docs.load_policy, text, 'X')

    def test_the_session_variables_cannot_be_fixed(self):
        text = _policy_with('[[fix]]\nname = "DF_VERIFY_UNITS_ON"\nvalue = "rust"\nreason = "r"\n')
        _refused(docs.load_policy, text, 'DF_VERIFY_UNITS_ON')

    def test_an_unknown_row_kind_is_refused(self):
        _refused(docs.load_policy, _policy_with('[[allow]]\nname = "X"\n'), 'allow')

    def test_a_relative_second_root_is_refused(self):
        _refused(docs.load_policy, _policy_with('second_roots = ["ws"]\n'), 'second_roots')

    def test_text_that_is_not_toml_is_refused(self):
        _refused(docs.load_policy, 'schema = ', 'policy')


class TestReport:
    def test_a_report_round_trips(self):
        report = docs.load_report(_text(_report()))

        assert docs.load_report(docs.dump_report(report)) == report
        assert report.complete
        assert not report.void
        assert report.recordings[0].outputs[0].content == b'counts: 3\n'
        assert report.recordings[0].command.start.limits == {'nofile': (1024, 4096), 'stack': (None, None)}
        assert report.not_recorded == {docs.NotRecordedReason.LIVE: 2}

    def test_not_recorded_counts_units_that_ran_untraced_or_could_not_be_read(self):
        report = docs.load_report(_text(_report(not_recorded={'untraced': 3, 'fault': 1})))

        assert docs.load_report(docs.dump_report(report)) == report
        assert report.not_recorded == {docs.NotRecordedReason.UNTRACED: 3, docs.NotRecordedReason.FAULT: 1}

    def test_a_dumped_report_ends_with_complete(self):
        report = docs.load_report(_text(_report()))

        assert list(json.loads(docs.dump_report(report)))[-1] == 'complete'

    def test_a_report_whose_last_key_is_not_complete_is_refused(self):
        raw = _report()
        raw['canary'] = raw.pop('canary')
        _refused(docs.load_report, raw, 'complete')

    def test_an_incomplete_report_loads_as_incomplete(self):
        raw = _report()
        raw['complete'] = False

        assert not docs.load_report(_text(raw)).complete

    def test_a_shared_path_divergence_voids_the_session(self):
        report = docs.load_report(_text(_report(divergences=[_divergence('shared_path')])))

        assert report.void

    @pytest.mark.parametrize(('changes', 'named'), [
        ({'cites': None}, 'cites'),
        ({'ended': 'passed'}, 'ended'),
        ({'reason': 'pinned'}, 'reason'),
        ({'cpu_seconds': 1.0}, 'cpu_seconds'),
        ({'decision': 'run'}, 'decision'),
        ({'test_unit': 'no-program-here'}, 'no-program-here'),
    ])
    def test_a_unit_entry_breaking_its_rules_is_refused(self, changes, named):
        _refused(docs.load_report, _report(units=[_unit_report(**changes)]), named)

    @pytest.mark.parametrize(('changes', 'named'), [
        ({'cited_cpu_seconds': None}, 'cited_cpu_seconds'),
        ({'decision': 'run', 'reason': 'drawn', 'ended': 'passed', 'cpu_seconds': 1.0, 'cites': None}, 'cited_cpu_seconds'),
        ({'differing': ['argv'], 'differed': ['HOME']}, 'differed'),
        ({'decision': 'run', 'reason': 'command_differs', 'ended': 'passed', 'cpu_seconds': 1.0}, 'differing'),
        ({'decision': 'run', 'reason': 'command_differs', 'ended': 'passed', 'cpu_seconds': 1.0, 'cites': None,
          'cited_cpu_seconds': None, 'differing': ['cwd']}, 'cites'),
        ({'differing': ['umask']}, 'umask'),
        ({'decision': 'would_replay', 'ended': 'unended', 'cpu_seconds': 1.0}, 'cpu_seconds'),
        ({'of_no_use_to_begin': True}, 'of_no_use_to_begin'),
    ])
    def test_the_rules_of_the_parts_later_leaves_read_are_enforced(self, changes, named):
        _refused(docs.load_report, _report(units=[_unit_report(**changes)]), named)

    def test_an_unended_unit_and_an_undecided_one_are_accepted(self):
        unended = _unit_report(decision='would_replay', ended='unended')
        undecided = _unit_report(test_unit='scripts/a.sh', **{'class': 'infra'}, decision='run', reason='undecided',
                                 ended='passed', cpu_seconds=1.0, cites=None, cited_cpu_seconds=None)
        report = docs.load_report(_text(_report(units=[unended, undecided])))

        assert docs.load_report(docs.dump_report(report)) == report
        assert [unit.ended for unit in report.units] == [docs.TestUnitEnding.UNENDED, docs.TestUnitEnding.PASSED]
        assert report.units[1].reason is docs.DecisionReason.UNDECIDED

    def test_a_command_that_differed_names_its_parts(self):
        differs = _unit_report(decision='run', reason='command_differs', ended='passed', cpu_seconds=1.0,
                               differing=['cwd', 'env'], differed=['HOME'])
        [unit] = docs.load_report(_text(_report(units=[differs]))).units

        assert unit.differing == (docs.CommandPart.CWD, docs.CommandPart.ENV)
        assert {part.value for part in docs.CommandPart} == {'argv', 'cwd', 'env', 'processors', 'affinity', 'limits'}

    def test_a_unit_whose_command_differed_under_its_launch_names_its_recording_of_no_use_to_begin(self):
        differs = _unit_report(decision='run', reason='command_differs', ended='passed', cpu_seconds=1.0,
                               differing=['env'], differed=['DF_NEW'], of_no_use_to_begin=True)
        report = docs.load_report(_text(_report(units=[differs])))

        assert docs.load_report(docs.dump_report(report)) == report
        assert report.citations_of_no_use_to_begin == (docs.Citation(4, 77),)
        assert docs.load_report(_text(_report())).citations_of_no_use_to_begin == ()

    def test_a_unit_that_no_longer_held_names_what_no_longer_answered(self):
        not_held = _unit_report(**_RUN_UNCITED, reason='not_held', ended='passed', cpu_seconds=1.0,
                                unheld={'kind': 'tracked', 'path': 'crates/reify-eval/data/beam.json'})
        report = docs.load_report(_text(_report(units=[not_held])))

        assert docs.load_report(docs.dump_report(report)) == report
        assert report.units[0].unheld == docs.Unheld(parts.ObservationKind.TRACKED, 'crates/reify-eval/data/beam.json')

    @pytest.mark.parametrize('changes', [
        {'reason': 'not_held'}, {'reason': 'no_recording', 'unheld': {'kind': 'tracked', 'path': 'a'}},
    ], ids=['not-held-naming-nothing', 'another-reason-naming-something'])
    def test_what_no_longer_answered_is_given_exactly_for_a_unit_that_no_longer_held(self, changes):
        unit = _unit_report(**_RUN_UNCITED, ended='passed', cpu_seconds=1.0, **changes)
        _refused(docs.load_report, _report(units=[unit]), 'unheld', 'not_held')

    def test_a_unit_reported_twice_is_refused(self):
        _refused(docs.load_report, _report(units=[_unit_report(), _unit_report()]), _UNIT)

    def test_a_report_of_tens_of_thousands_of_units_loads(self):
        many = [_unit_report(test_unit=f'{_PROGRAM}$case_{index}') for index in range(20_000)]

        report = docs.load_report(_text(_report(units=many)))

        assert len(report.units) == 20_000

    def test_a_wrong_build_names_a_program(self):
        _refused(docs.load_report, _report(divergences=[_divergence('wrong_build')]), _UNIT)

    def test_a_wrong_build_carries_what_came_out_of_both_builds(self):
        outcomes = {'recorded': {'identity': 'identity-1', 'tests': ['beam::a', 'beam::b']},
                    'built': {'identity': 'identity-2', 'tests': ['beam::a']}}

        report = docs.load_report(_text(_report(divergences=[{**_divergence('wrong_build', _PROGRAM), 'outcomes': outcomes}])))

        [found] = report.divergences
        assert found.outcomes == docs.OutcomesDiffer(
            docs.BuildOutcome('identity-1', frozenset({'beam::b', 'beam::a'})),
            docs.BuildOutcome('identity-2', frozenset({'beam::a'})),
        )
        assert docs.load_report(docs.dump_report(report)) == report

    def test_only_a_wrong_build_carries_the_outcomes_of_builds_and_they_differ(self):
        one = {'identity': 'identity-1', 'tests': ['beam::a']}
        other = {'identity': 'identity-2', 'tests': ['beam::a']}

        _refused(docs.load_report, _report(
            divergences=[{**_divergence('missed_input'), 'outcomes': {'recorded': one, 'built': other}}]), 'missed_input')
        _refused(docs.load_report, _report(
            divergences=[{**_divergence('wrong_build', _PROGRAM), 'outcomes': {'recorded': one, 'built': one}}]), 'outcomes')

    def test_a_program_left_out_cites_the_build_recording_it_was_left_out_on(self):
        report = docs.load_report(_text(_report()))

        assert report.left_out == (
            docs.LeftOutProgram('reify-core::lib@debug', ('parse::empty',), docs.BuildCitation(9, 71)),)
        _refused(docs.load_report, _report(left_out=[{'program': 'reify-core::lib@debug', 'tests': []}]), 'left_out', 'cites')

    def test_a_program_whose_build_was_checked_was_built(self):
        _refused(docs.load_report, _report(checked_builds=['reify-core::lib@debug']), 'checked_builds', 'reify-core::lib@debug')

    def test_a_held_program_is_a_checked_one_that_no_wrong_build_names(self):
        assert docs.load_report(_text(_report())).held_programs == {_PROGRAM}
        wrong = _report(divergences=[_divergence('wrong_build', _PROGRAM)])
        assert docs.load_report(_text(wrong)).held_programs == frozenset()

    def test_a_divergence_carries_what_the_recording_and_the_run_observed_and_how_the_later_runs_ended(self):
        recorded = _recorded_run()
        unmatched = parts.ObservationSet((parts.Observation(parts.ObservationKind.FILE, '/etc/hosts', 'sha256:bb'),))
        held = docs.load_report(_text(_report(recordings=[recorded]))).recordings[0].observations
        divergence = docs.Divergence(
            docs.DivergenceKind.UNCLASSIFIED, _UNIT, docs.TestUnitClass.RUST, held, unmatched,
            (docs.LaterRunOutcome.FAILED, docs.LaterRunOutcome.STOPPED, docs.LaterRunOutcome.FAILED),
        )
        report = replace(docs.load_report(_text(_report(recordings=[recorded]))), divergences=(divergence,))

        written = json.loads(docs.dump_report(report))

        assert docs.load_report(_text(written)) == report
        assert written['recordings'][0]['observations'] == written['divergences'][0]['recorded_observations']
        assert len(written['parts']['observation_sets']) == 3, "the recording's, the build's inputs and the run's"

    def test_a_divergence_without_a_recording_or_a_run_says_null(self):
        report = docs.load_report(_text(_report(divergences=[_divergence('unclassified')])))

        [divergence] = report.divergences
        assert (divergence.recorded_observations, divergence.run_observations, divergence.later_runs) == (None, None, ())
        assert docs.load_report(docs.dump_report(report)) == report

    @pytest.mark.parametrize(('changes', 'named'), [
        ({'later_runs': ['failed', 'exploded']}, 'later_runs'),
        ({'recorded_observations': 99}, 'recorded_observations'), ({'run_observations': 99}, 'run_observations'),
    ])
    def test_an_unknown_outcome_or_a_set_no_table_holds_is_refused_by_name(self, changes, named):
        _refused(docs.load_report, _report(divergences=[{**_divergence('missed_input'), **changes}]), named)

    @pytest.mark.parametrize(('field', 'value'), [
        ('canary', 'maybe'), ('ending', 'exploded'), ('not_recorded', {'bored': 1}), ('not_recorded', {'live': -1}),
    ])
    def test_a_wrongly_typed_field_is_refused_by_name(self, field, value):
        _refused(docs.load_report, _report(**{field: value}), field)

    def test_a_recording_with_a_naive_run_time_is_refused(self):
        run = {**_recorded_run(), 'ran_at': '2026-12-25T17:00:00'}
        _refused(docs.load_report, _report(recordings=[run]), 'ran_at')

    def test_a_recording_with_unsorted_affinity_is_refused(self):
        run = _recorded_run()
        run['command']['start']['affinity'] = [3, 1]
        _refused(docs.load_report, _report(recordings=[run]), 'affinity')

    @pytest.mark.parametrize('cwd', [None, ''])
    def test_a_recorded_command_without_a_start_directory_is_refused(self, cwd):
        run = _recorded_run()
        if cwd is None:
            del run['command']['cwd']
        else:
            run['command']['cwd'] = cwd
        _refused(docs.load_report, _report(recordings=[run]), 'cwd')

    def test_a_recording_with_an_unknown_observation_kind_is_refused(self):
        held = _parts()
        held['observations'][0]['kind'] = 'smell'
        _refused(docs.load_report, _report(parts=held), 'kind', 'smell')


def _divergence(kind: str, subject: str = _UNIT) -> dict[str, Any]:
    """A Rust divergence that carries no evidence."""
    return {'kind': kind, 'subject': subject, 'class': 'rust', 'recorded_observations': None,
            'run_observations': None, 'later_runs': []}


def _units_report(*units: dict[str, Any]) -> docs.SessionReport:
    named = [{**unit, 'test_unit': f'{_PROGRAM}$case_{index}'} for index, unit in enumerate(units)]
    return docs.load_report(_text(_report(units=named)))


_RUN_UNCITED = {'decision': 'run', 'cites': None, 'cited_cpu_seconds': None}


class TestReportTotals:
    def test_checked_counts_would_be_replays_a_real_run_checked(self):
        report = _units_report(
            _unit_report(decision='would_replay', ended='passed', cpu_seconds=1.0, cited_cpu_seconds=0.5),
            _unit_report(decision='would_replay', ended='failed', cpu_seconds=1.0, cited_cpu_seconds=0.5),
            _unit_report(decision='would_replay', ended='unended', cited_cpu_seconds=0.5),
            _unit_report(decision='would_replay', ended='stopped', cpu_seconds=1.0, cited_cpu_seconds=0.5),
            _unit_report(),
            _unit_report(decision='run', reason='command_differs', ended='passed', cpu_seconds=1.0,
                         differing=['argv']),
        )

        assert report.checked == 2

    def test_checked_counts_a_pinned_unit_whose_recording_was_compared_and_not_one_that_cites_none(self):
        pinned = {'decision': 'run', 'reason': 'pinned', 'cpu_seconds': 1.0}
        report = _units_report(
            _unit_report(**pinned, ended='passed', cited_cpu_seconds=0.5),
            _unit_report(**pinned, ended='failed', cited_cpu_seconds=0.5),
            _unit_report(**pinned, ended='stopped', cited_cpu_seconds=0.5),
            _unit_report(**pinned, ended='passed', cites=None, cited_cpu_seconds=None),
        )

        assert report.checked == 2

    def test_a_held_unit_is_a_checked_one_that_passed_and_that_no_divergence_names(self):
        would_replay = {'decision': 'would_replay', 'cpu_seconds': 1.0, 'cited_cpu_seconds': 0.5}
        pinned = {'decision': 'run', 'reason': 'pinned', 'cpu_seconds': 1.0, 'cited_cpu_seconds': 0.5}
        units = {
            'would_replay': _unit_report(**would_replay, ended='passed'), 'pinned': _unit_report(**pinned, ended='passed'),
            'failed': _unit_report(**would_replay, ended='failed'), 'diverged': _unit_report(**would_replay, ended='passed'),
            'replayed': _unit_report(),
        }
        report = docs.load_report(_text(_report(
            units=[{**unit, 'test_unit': f'{_PROGRAM}${name}'} for name, unit in units.items()],
            divergences=[_divergence('unstable_observations', f'{_PROGRAM}$diverged')],
        )))

        assert report.held_units == {f'{_PROGRAM}$would_replay', f'{_PROGRAM}$pinned'}

    def test_decided_counts_each_reason(self):
        report = _units_report(
            _unit_report(),
            _unit_report(),
            _unit_report(**_RUN_UNCITED, reason='no_recording', ended='passed', cpu_seconds=1.0),
        )

        assert report.decided == {docs.DecisionReason.HELD: 2, docs.DecisionReason.NO_RECORDING: 1}

    def test_the_cpu_totals_sum_what_is_known_and_count_what_is_not(self):
        report = _units_report(
            _unit_report(cited_cpu_seconds=4.0),
            _unit_report(decision='would_replay', ended='passed', cpu_seconds=1.5, tracer_cpu_seconds=0.25,
                         cited_cpu_seconds=2.0),
            _unit_report(**_RUN_UNCITED, reason='no_recording', ended='passed', cpu_seconds=3.0,
                         tracer_cpu_seconds=None),
            _unit_report(**_RUN_UNCITED, reason='no_recording', ended='unended'),
            _unit_report(decision='run', reason='drawn', ended='passed', cpu_seconds=0.5, tracer_cpu_seconds=0.5,
                         cited_cpu_seconds=8.0),
        )

        assert report.cpu_seconds == pytest.approx(5.0)
        assert report.tracer_cpu_seconds == pytest.approx(0.75)
        assert report.tracer_cpu_unknown == 2
        assert report.saved_cpu_seconds == pytest.approx(6.0)


def _cited_run(recording_id: int, ran_at: str, test: str = 'free_vibration::cantilever') -> dict[str, Any]:
    return {'cites': {'recording_id': recording_id, 'evidence_event_id': 70 + recording_id},
            'run': {**_recorded_run(), 'test_unit': f'{_PROGRAM}${test}', 'ran_at': ran_at},
            'of_no_use_to_begin': False}


def _recordings(**changes: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        'schema': docs.RECORDINGS_SCHEMA,
        'parts': _parts(),
        'runs': [_cited_run(1, '2026-12-25T15:00:00+00:00'), _cited_run(2, '2026-12-25T17:00:00+00:00'),
                 _cited_run(3, '2026-12-25T16:00:00+00:00', 'free_vibration::plate')],
        'builds': [{'build_id': 9, 'evidence_event_id': 71, 'build': _recorded_build()}],
    }
    raw.update(changes)
    return raw


class _WalkCounted(tuple):
    """A tuple that counts how often it is walked."""

    walks = 0

    def __iter__(self):
        self.walks += 1
        return super().__iter__()


class TestRecordings:
    def test_the_recordings_round_trip(self):
        recordings = docs.load_recordings(_text(_recordings()))

        assert docs.load_recordings(docs.dump_recordings(recordings)) == recordings
        assert recordings.runs[0].cites == docs.Citation(1, 71)
        assert recordings.builds[0].build_id == 9 and recordings.builds[0].build.program == _PROGRAM

    def test_runs_of_a_unit_are_its_own_most_recent_first(self):
        recordings = docs.load_recordings(_text(_recordings()))

        assert [run.cites.recording_id for run in recordings.runs_of(_UNIT)] == [2, 1]
        assert recordings.runs_of(f'{_PROGRAM}$no_such_test') == ()

    def test_a_run_is_found_by_the_id_of_its_recording(self):
        recordings = docs.load_recordings(_text(_recordings()))

        assert [recordings.cited_run(recording_id) for recording_id in (1, 2, 3)] == list(recordings.runs)
        assert recordings.cited_run(4) is None

    def test_a_build_is_found_by_its_id(self):
        recordings = docs.load_recordings(_text(_recordings()))

        assert recordings.cited_build(9) == recordings.builds[0]
        assert recordings.builds[0].cites == docs.BuildCitation(9, 71)
        assert recordings.cited_build(1) is None

    def test_runs_of_reads_the_index_made_once_and_never_walks_the_runs_again(self):
        loaded = docs.load_recordings(_text(_recordings()))
        walked = _WalkCounted(loaded.runs)
        recordings = docs.SessionRecordings(walked, loaded.builds)
        walks = walked.walks

        lookups = [recordings.runs_of(_UNIT) for _ in range(50)]
        assert all(recordings.cited_run(2) == loaded.runs[1] for _ in range(50))

        assert walked.walks == walks
        assert all(found == loaded.runs_of(_UNIT) for found in lookups)

    def test_an_unknown_key_is_refused(self):
        _refused(docs.load_recordings, _recordings(extra=1), 'extra')

    def test_a_wrong_schema_is_refused(self):
        _refused(docs.load_recordings, _recordings(schema='df.verify-recordings/0'), 'schema')

    def test_two_runs_citing_one_recording_are_refused(self):
        runs = [_cited_run(1, '2026-12-25T15:00:00+00:00'), _cited_run(1, '2026-12-25T16:00:00+00:00')]
        _refused(docs.load_recordings, _recordings(runs=runs), 'recording_id')

    def test_a_run_marked_of_no_use_to_begin_round_trips_marked(self):
        marked = {**_cited_run(1, '2026-12-25T15:00:00+00:00'), 'of_no_use_to_begin': True}
        recordings = docs.load_recordings(_text(_recordings(runs=[marked, _cited_run(2, '2026-12-25T17:00:00+00:00')])))

        assert docs.load_recordings(docs.dump_recordings(recordings)) == recordings
        assert [run.of_no_use_to_begin for run in recordings.runs] == [True, False]

    def test_a_run_without_its_mark_is_refused_naming_it(self):
        unmarked = _cited_run(1, '2026-12-25T15:00:00+00:00')
        del unmarked['of_no_use_to_begin']
        _refused(docs.load_recordings, _recordings(runs=[unmarked]), 'of_no_use_to_begin')


def _pass(**changes: Any) -> dict[str, Any]:
    program = {'program': _PROGRAM, 'path': '/w/target/debug/deps/harness_modal-0123', 'identity': 'identity-1',
               'tests': ['free_vibration::cantilever'], 'build': _recorded_build()}
    raw: dict[str, Any] = {
        'schema': docs.PASS_SCHEMA, 'class': 'rust', 'parts': _parts(), 'launch': 0,
        'programs': [program, {**program, 'program': 'reify-core::lib@debug', 'identity': None, 'build': None}],
        'checked_builds': [_PROGRAM], 'divergences': [_divergence('wrong_build', _PROGRAM)],
    }
    raw.update(changes)
    return raw


class TestThePass:
    def test_the_pass_round_trips(self):
        saved = docs.load_pass(_text(_pass()))

        assert docs.load_pass(docs.dump_pass(saved)) == saved
        assert [program.identity for program in saved.programs] == ['identity-1', None]
        assert saved.checked_builds == (_PROGRAM,)
        assert [(found.kind, found.subject) for found in saved.divergences] == [(docs.DivergenceKind.WRONG_BUILD, _PROGRAM)]

    def test_a_mistyped_field_is_refused_as_a_document_naming_it(self):
        programs = _pass()['programs']
        _refused(docs.load_pass, _pass(programs=[{**programs[0], 'tests': 'free_vibration::cantilever'}]),
                 'pass', 'tests')

    def test_an_unknown_key_and_a_wrong_schema_are_refused(self):
        _refused(docs.load_pass, _pass(extra=1), 'extra')
        _refused(docs.load_pass, _pass(schema='df.verify-pass/0'), 'schema')


def _two_recordings() -> docs.SessionRecordings:
    return docs.SessionRecordings(
        (docs.CitedRun(docs.Citation(1, 7), run(rust_unit('one'))), docs.CitedRun(docs.Citation(2, 7), run(rust_unit('two')))),
        (docs.CitedBuild(1, 7, build()), docs.CitedBuild(2, 7, build('reify-core::lib@debug'))),
    )


def _a_report() -> docs.SessionReport:
    recordings = _two_recordings()
    return replace(
        docs.load_report(_text(_report())), recordings=tuple(cited.run for cited in recordings.runs),
        builds=tuple(cited.build for cited in recordings.builds),
    )


def _a_pass() -> docs.SavedPass:
    built = (build(), build('reify-core::lib@debug'))
    return docs.SavedPass(docs.TestUnitClass.RUST, run().launch, tuple(
        docs.SavedProgram(made.program, f'/w/{index}', made.identity, made.tests, made)
        for index, made in enumerate(built)
    ))


def _shared(first: object, second: object) -> None:
    assert first == second and first is second


class TestEachRepeatedPartIsWrittenOnce:
    """Every recording of a session repeats most of what it is made of; a document writes it once."""

    def test_two_recordings_share_their_observations_launch_and_variables(self) -> None:
        recordings = _two_recordings()

        text = docs.dump_recordings(recordings)
        loaded = docs.load_recordings(text)

        assert loaded == recordings
        self._written_once(text, 'blob:1f 100644', 'sha256:aa', '0.9.136', '/usr/bin', 'blob:2e 100644')
        first, second = (cited.run for cited in loaded.runs)
        _shared(first.observations, second.observations)
        _shared(first.launch, second.launch)
        _shared(*(cited.build.inputs for cited in loaded.builds))

    def test_a_report_shares_them_among_its_recordings_and_builds(self) -> None:
        report = _a_report()

        text = docs.dump_report(report)
        loaded = docs.load_report(text)

        assert loaded == report
        self._written_once(text, 'blob:1f 100644', 'sha256:aa', '0.9.136', '/usr/bin', 'blob:2e 100644')
        first, second = loaded.recordings
        _shared(first.observations, second.observations)
        _shared(first.launch, second.launch)
        _shared(*(made.inputs for made in loaded.builds))

    def test_a_pass_shares_the_inputs_of_its_programs(self) -> None:
        saved = _a_pass()

        text = docs.dump_pass(saved)
        loaded = docs.load_pass(text)

        assert loaded == saved
        self._written_once(text, 'blob:2e 100644', 'sha256:aa', '0.9.136', '/usr/bin')
        first, second = (program.build for program in loaded.programs)
        assert first is not None and second is not None
        _shared(first.inputs, second.inputs)

    @staticmethod
    def _written_once(text: str, *values: str) -> None:
        assert {value: text.count(value) for value in values} == dict.fromkeys(values, 1)

    @pytest.mark.parametrize(('changes', 'named'), [
        ({'observations': 2}, 'recordings[0].observations'),
        ({'launch': 1}, 'recordings[0].launch'),
        ({'launch': '0'}, 'recordings[0].launch'),
        ({'command': {**_recorded_run()['command'], 'start': _start(env=(0, 9))}}, 'recordings[0].command.start.env'),
    ], ids=['observations', 'launch', 'launch-no-number', 'variable'])
    def test_a_number_no_table_holds_is_refused_naming_the_field(self, changes: dict[str, Any], named: str) -> None:
        _refused(docs.load_report, _report(recordings=[{**_recorded_run(), **changes}]), named)

    def test_a_number_of_a_build_or_a_pass_no_table_holds_is_refused_naming_the_field(self) -> None:
        built = {**_recorded_build(), 'inputs': 2}

        _refused(docs.load_recordings, _recordings(builds=[{'build_id': 9, 'evidence_event_id': 71, 'build': built}]),
                 'builds[0].build.inputs')
        _refused(docs.load_pass, _pass(launch=5), 'pass.launch')

    def test_a_table_entry_of_the_wrong_shape_is_refused_naming_it(self) -> None:
        held = {**_parts(), 'variables': [['PATH']]}

        _refused(docs.load_report, _report(parts=held), 'report.parts.variables[0]')
        _refused(docs.load_recordings, _recordings(parts=held), 'recordings.parts.variables[0]')
        _refused(docs.load_pass, _pass(parts=held), 'pass.parts.variables[0]')


class TestTheOutcomeOfABuild:
    def test_it_is_the_content_and_the_tests_in_no_order(self):
        made = build()

        assert replace(made, tests=made.tests[::-1]).outcome == made.outcome
        assert replace(made, tests=made.tests[:1]).outcome != made.outcome
        assert replace(made, identity='identity-2').outcome != made.outcome


class TestTheTreeObservation:
    def test_a_tree_observation_round_trips(self):
        tree = parts.Observation(parts.ObservationKind.TREE, 'crates/app/src', 'tree:ab12')

        assert parts.Observation.from_wire(tree.to_wire()) == tree


class TestTheCommand:
    def test_a_command_with_its_start_directory_round_trips(self):
        start = _start(env={'PATH': '/usr/bin', 'DF_VERIFY_ROLE': 'task'})
        command = parts.TestUnitCommand.from_wire({**_recorded_run()['command'], 'start': start})

        assert command.cwd == '@DF_CHECKOUT@/crates/reify-eval'
        assert parts.TestUnitCommand.from_wire(command.to_wire()) == command


class TestNames:
    def test_a_rust_unit_id_is_its_program_and_test(self):
        assert docs.rust_unit_id(_PROGRAM, 'free_vibration::cantilever') == _UNIT

    def test_a_rust_unit_id_refuses_a_program_without_its_pass(self):
        with pytest.raises(ValueError, match='harness_modal'):
            docs.rust_unit_id('reify-eval::harness_modal', 't')
