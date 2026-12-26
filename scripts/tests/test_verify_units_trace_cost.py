"""The A8.5 harness (``scripts/verify_units_trace_cost.py``): one class of test units run traced with
production options and untraced, and two builds of one tree compared by content identity
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.5, leaf P).

The small tests drive the harness's documents, its comparison of runs and of builds, and what it
prints. The rest run it on a git copy of the fixture project, orchestrator/tests/_verify_units_fixture/:
those that measure need cc and a working ptrace (cost class host, as leaf B's run tests) and fail,
never skip, without them; the one that needs only cargo is large.
"""
from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import sys
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

import pytest
import verify_units_trace_cost as harness
from orchestrator.verify_cache.units import journal
from orchestrator.verify_cache.units.content_identity import ContentIdentity, SectionDigest
from orchestrator.verify_cache.units.documents import DocumentError, TestUnitClass

import df_verify_units

pytestmark = pytest.mark.whole_tree_guard

NEXTEST_LIST = {
    'rust-build-meta': {'target-directory': '/w/target'},
    'test-count': 3,
    'rust-suites': {
        'fixture-core': {
            'binary-id': 'fixture-core', 'binary-path': '/w/target/debug/deps/fixture_core-0123',
            'cwd': '/w/crates/core', 'kind': 'lib',
            'testcases': {
                'tests::adds': {'kind': 'test', 'ignored': False, 'filter-match': {'status': 'matches'}},
                'tests::slow': {'kind': 'test', 'ignored': True,
                                'filter-match': {'status': 'mismatch', 'reason': 'ignored'}},
            },
        },
        'fixture-core::reads_data': {
            'binary-id': 'fixture-core::reads_data', 'binary-path': '/w/target/debug/deps/reads_data-4567',
            'cwd': '/w/crates/core', 'kind': 'test',
            'testcases': {'reads_greeting': {'kind': 'test', 'ignored': False, 'filter-match': {'status': 'matches'}}},
        },
    },
}


def _units_text(**changes: object) -> str:
    unit = {'unit': 'scripts/a.sh', 'argv': ['bash', 'scripts/a.sh'], 'cwd': '.', 'env': {}}
    document = {'schema': harness.UNITS_SCHEMA, 'class': 'infra', 'units': [unit]}
    document.update(changes)
    return json.dumps(document)


def _run(ending: harness.Ending = harness.Ending.PASSED, *, exit_code: int | None = 0, signal: int | None = None,
         cpu: float = 1.0, tracer: float | None = None, wall: float = 2.0) -> harness.Run:
    return harness.Run(ending, exit_code, signal, cpu, tracer, wall, None)


NOT_MEASURED = harness.Run.not_measured('no end in the journal')


class TestUnitsDocument:
    def test_a_units_document_round_trips(self) -> None:
        document = harness.load_units(_units_text(), 'units.json')

        assert document.unit_class is TestUnitClass.INFRA
        assert document.units == (harness.HarnessUnit('scripts/a.sh', ('bash', 'scripts/a.sh'), '.', {}),)
        assert harness.load_units(json.dumps(document.to_wire()), 'again') == document

    def test_an_unknown_key_is_refused_naming_it(self) -> None:
        with pytest.raises(DocumentError, match="units.json.*'extra'"):
            harness.load_units(_units_text(extra=1), 'units.json')

    def test_an_unknown_class_is_refused_naming_it(self) -> None:
        with pytest.raises(DocumentError, match="units.json.class.*'cobol'"):
            harness.load_units(_units_text(**{'class': 'cobol'}), 'units.json')

    def test_a_unit_named_twice_is_refused_naming_it(self) -> None:
        unit = {'unit': 'scripts/a.sh', 'argv': ['bash', 'scripts/a.sh'], 'cwd': '.', 'env': {}}
        with pytest.raises(DocumentError, match="'scripts/a.sh' twice"):
            harness.load_units(_units_text(units=[unit, unit]), 'units.json')

    def test_an_empty_argv_is_refused(self) -> None:
        unit = {'unit': 'scripts/a.sh', 'argv': [], 'cwd': '.', 'env': {}}
        with pytest.raises(DocumentError, match=r'units\.json\.units\[0\]\.argv'):
            harness.load_units(_units_text(units=[unit]), 'units.json')

    def test_another_schema_is_refused(self) -> None:
        with pytest.raises(DocumentError, match='df.verify-trace-cost-units/1'):
            harness.load_units(_units_text(schema='df.other/1'), 'units.json')


class TestUnitsFromTheirSources:
    def test_a_nextest_listing_gives_one_rust_unit_per_matching_test_started_as_nextest_starts_it(self) -> None:
        document = harness.units_from_nextest(json.dumps(NEXTEST_LIST), 'debug', 'list.json')

        assert document.unit_class is TestUnitClass.RUST
        assert document.units == (
            harness.HarnessUnit('fixture-core@debug$tests::adds',
                                ('/w/target/debug/deps/fixture_core-0123', '--exact', 'tests::adds', '--nocapture'),
                                '/w/crates/core', {}),
            harness.HarnessUnit('fixture-core::reads_data@debug$reads_greeting',
                                ('/w/target/debug/deps/reads_data-4567', '--exact', 'reads_greeting', '--nocapture'),
                                '/w/crates/core', {}),
        )

    def test_a_listing_without_suites_is_refused_naming_the_field(self) -> None:
        with pytest.raises(DocumentError, match='list.json.*rust-suites'):
            harness.units_from_nextest(json.dumps({'test-count': 0}), 'debug', 'list.json')

    def test_scripts_are_started_by_the_start_command_given(self) -> None:
        document = harness.units_from_scripts(TestUnitClass.INFRA, ('bash', '-e'), ('scripts/a.sh', 'scripts/b.sh'))

        assert document.units == (
            harness.HarnessUnit('scripts/a.sh', ('bash', '-e', 'scripts/a.sh'), '.', {}),
            harness.HarnessUnit('scripts/b.sh', ('bash', '-e', 'scripts/b.sh'), '.', {}),
        )

    def test_the_units_command_prints_a_document_measure_loads(self, tmp_path: Path) -> None:
        listing = tmp_path / 'list.json'
        listing.write_text(json.dumps(NEXTEST_LIST))
        printed = io.StringIO()
        with redirect_stdout(printed):
            status = harness.main(['units', 'nextest', '--list', str(listing), '--pass', 'debug'])

        assert status == 0
        assert harness.load_units(printed.getvalue(), 'printed') == harness.units_from_nextest(
            json.dumps(NEXTEST_LIST), 'debug', 'list.json')


class TestComparingRuns:
    def test_the_same_ending_and_status_both_ways_is_the_same_outcome(self) -> None:
        assert harness.change_of(_run(tracer=0.5), _run()) is harness.Change.SAME
        failed = _run(harness.Ending.FAILED, exit_code=101)
        assert harness.change_of(failed, failed) is harness.Change.SAME

    @pytest.mark.parametrize(('traced', 'untraced'), [
        (_run(), _run(harness.Ending.FAILED, exit_code=1)),
        (_run(harness.Ending.FAILED, exit_code=1), _run(harness.Ending.FAILED, exit_code=2)),
        (_run(), _run(harness.Ending.FAILED, exit_code=None, signal=9)),
    ], ids=['passed_then_failed', 'other_exit_status', 'signal'])
    def test_a_different_ending_or_status_is_a_change(self, traced: harness.Run, untraced: harness.Run) -> None:
        assert harness.change_of(traced, untraced) is harness.Change.CHANGED

    def test_a_run_that_was_not_measured_is_not_a_change(self) -> None:
        assert harness.change_of(NOT_MEASURED, _run()) is harness.Change.NOT_MEASURED
        assert harness.change_of(_run(), NOT_MEASURED) is harness.Change.NOT_MEASURED

    def test_a_run_not_measured_has_a_note_and_no_numbers_and_a_measured_run_no_note(self) -> None:
        with pytest.raises(ValueError, match='not measured has a note and no numbers'):
            harness.Run(harness.Ending.NOT_MEASURED, 0, None, None, None, None, 'exited')
        with pytest.raises(ValueError, match='not measured has a note'):
            harness.Run(harness.Ending.NOT_MEASURED, None, None, None, None, None, None)
        with pytest.raises(ValueError, match="ended passed has no note, got 'odd'"):
            harness.Run(harness.Ending.PASSED, 0, None, 1.0, None, 1.0, 'odd')


def _measurement() -> harness.ClassMeasurement:
    return harness.ClassMeasurement(TestUnitClass.INFRA, (
        harness.UnitMeasurement('scripts/a.sh', _run(cpu=1.0, tracer=2.0, wall=3.0), _run(cpu=0.5, wall=1.0),
                                harness.Change.SAME),
        harness.UnitMeasurement('scripts/strace.sh', _run(harness.Ending.FAILED, exit_code=1, cpu=0.1, tracer=0.2,
                                                          wall=0.3), _run(cpu=0.1, wall=0.2), harness.Change.USES_PTRACE),
        harness.UnitMeasurement('scripts/odd.sh', _run(harness.Ending.FAILED, exit_code=1, cpu=0.0, tracer=None,
                                                       wall=0.5), _run(cpu=0.4, wall=0.8), harness.Change.CHANGED),
        harness.UnitMeasurement('scripts/gone.sh', NOT_MEASURED, _run(), harness.Change.NOT_MEASURED),
    ))


class TestClassTotals:
    def test_totals_sum_the_units_measured_both_ways(self) -> None:
        traced, untraced = _measurement().traced_totals(), _measurement().untraced_totals()

        assert (traced.cpu_seconds, traced.tracer_cpu_seconds, traced.wall_seconds) == pytest.approx((1.1, 2.2, 3.8))
        assert (untraced.cpu_seconds, untraced.tracer_cpu_seconds, untraced.wall_seconds) == pytest.approx(
            (1.0, 0.0, 2.0))

    def test_the_json_names_each_changed_unit_and_each_ptrace_user(self) -> None:
        wire = _measurement().to_wire()

        assert wire['schema'] == harness.REPORT_SCHEMA
        assert wire['class'] == 'infra'
        assert wire['totals']['changed'] == ['scripts/strace.sh', 'scripts/odd.sh']
        assert wire['totals']['uses_ptrace'] == ['scripts/strace.sh']
        assert wire['totals']['not_measured'] == ['scripts/gone.sh']
        assert wire['totals']['measured'] == 3
        assert wire['totals']['tracer_cpu_unknown'] == ['scripts/odd.sh']
        assert wire['totals']['wall_overhead'] == pytest.approx(0.9)
        [first, *_] = wire['units']
        assert first['traced'] == {'ending': 'passed', 'exit_code': 0, 'signal': None, 'cpu_seconds': 1.0,
                                   'tracer_cpu_seconds': 2.0, 'wall_seconds': 3.0, 'note': None}
        assert first['change'] == 'same'
        assert first['note'] is None

    def test_the_table_has_a_row_per_unit_and_names_the_changes(self) -> None:
        table = harness.render_measurement(_measurement())
        lines = table.splitlines()

        assert any(line.startswith('scripts/a.sh ') and 'passed' in line and 'same' in line for line in lines)
        assert any(line.startswith('scripts/strace.sh ') and 'failed (exit 1)' in line for line in lines)
        assert any(line.startswith('scripts/gone.sh ') and 'not measured: no end in the journal' in line
                   for line in lines)
        assert 'changed under tracing: scripts/strace.sh (uses ptrace), scripts/odd.sh' in lines
        assert any(line.startswith('class infra: 4 units, 3 measured both ways')
                   and line.endswith('tracer cpu unknown for 1 units') for line in lines)

    def test_a_change_the_diagnostic_trace_could_not_explain_carries_its_note(self) -> None:
        unit = harness.UnitMeasurement('scripts/odd.sh', _run(harness.Ending.FAILED, exit_code=1, tracer=0.1),
                                       _run(), harness.Change.CHANGED, 'not diagnosed: no trace file')
        measurement = harness.ClassMeasurement(TestUnitClass.INFRA, (unit,))

        assert measurement.to_wire()['units'][0]['note'] == 'not diagnosed: no trace file'
        assert any(line.startswith('scripts/odd.sh ') and line.endswith('changed: not diagnosed: no trace file')
                   for line in harness.render_measurement(measurement).splitlines())


def _identity(digest: str, **sections: str) -> ContentIdentity:
    return ContentIdentity(digest, tuple(SectionDigest(name.replace('_', '.'), value) for name, value in sections.items()))


class TestComparingBuilds:
    def test_each_program_is_same_differs_only_in_one_or_unreadable(self) -> None:
        first = {
            'debug/deps/a-1': _identity('x', _text='t', _rodata='r'),
            'debug/deps/b-2': _identity('y', _text='t'),
            'debug/deps/c-3': _identity('z', _text='t'),
            'debug/deps/d-4': harness.Unreadable('no ELF magic'),
        }
        second = {
            'debug/deps/a-1': _identity('x', _text='t', _rodata='r'),
            'debug/deps/b-2': _identity('w', _text='u'),
            'debug/deps/d-4': _identity('v', _text='t'),
            'debug/deps/e-5': _identity('q', _text='t'),
        }

        compared = harness.compare_identities(first, second)

        assert compared == (
            harness.ProgramComparison('debug/deps/a-1', harness.Verdict.SAME, (), None),
            harness.ProgramComparison('debug/deps/b-2', harness.Verdict.DIFFERS, ('.text',), None),
            harness.ProgramComparison('debug/deps/c-3', harness.Verdict.ONLY_IN_FIRST, (), None),
            harness.ProgramComparison('debug/deps/d-4', harness.Verdict.UNREADABLE, (), 'no ELF magic'),
            harness.ProgramComparison('debug/deps/e-5', harness.Verdict.ONLY_IN_SECOND, (), None),
        )

    def test_the_table_and_the_json_name_the_programs_whose_contents_differ(self) -> None:
        comparison = harness.BuildComparison('/a', '/b', (
            harness.ProgramComparison('debug/deps/a-1', harness.Verdict.SAME, (), None),
            harness.ProgramComparison('debug/deps/b-2', harness.Verdict.DIFFERS, ('.text', '.rodata'), None),
        ))

        lines = harness.render_comparison(comparison).splitlines()
        wire = comparison.to_wire()

        assert any(line.startswith('debug/deps/b-2 ') and 'differs: .text, .rodata' in line for line in lines)
        assert 'contents differ: debug/deps/b-2' in lines
        assert wire['schema'] == harness.BUILDS_SCHEMA
        assert wire['differ'] == ['debug/deps/b-2']
        assert wire['programs'][1] == {'program': 'debug/deps/b-2', 'verdict': 'differs',
                                       'sections': ['.text', '.rodata'], 'reason': None}

    def test_only_elf_files_in_a_deps_directory_are_programs(self, tmp_path: Path) -> None:
        deps = tmp_path / 'debug' / 'deps'
        deps.mkdir(parents=True)
        (deps / 'fixture_core-0123.d').write_text('deps\n')
        (deps / 'libfixture_core-0123.rlib').write_bytes(b'!<arch>\n')
        (deps / 'broken-4567').write_bytes(b'\x7fELF' + b'\0' * 8)
        build = tmp_path / 'debug' / 'build' / 'x-89'
        build.mkdir(parents=True)
        (build / 'build-script-build').write_bytes(b'\x7fELF' + b'\0' * 8)

        programs = harness.scan_programs(tmp_path)

        assert list(programs) == ['debug/deps/broken-4567']
        assert isinstance(programs['debug/deps/broken-4567'], harness.Unreadable)

    def test_compare_builds_refuses_a_directory_that_is_not_there(self, tmp_path: Path) -> None:
        with pytest.raises(SystemExit) as exited:
            harness.main(['compare-builds', str(tmp_path), str(tmp_path / 'absent')])

        assert exited.value.code == 2

    def test_compare_builds_writes_its_json(self, tmp_path: Path) -> None:
        for side in ('a', 'b'):
            (tmp_path / side / 'debug' / 'deps').mkdir(parents=True)
        out = tmp_path / 'builds.json'
        printed = io.StringIO()
        with redirect_stdout(printed):
            status = harness.main(['compare-builds', str(tmp_path / 'a'), str(tmp_path / 'b'), '--json', str(out)])

        assert status == 0
        assert json.loads(out.read_text())['programs'] == []
        assert 'contents differ: none' in printed.getvalue().splitlines()


class TestMeasureRefuses:
    def test_a_policy_that_is_not_a_file(self, tmp_path: Path) -> None:
        units = tmp_path / 'units.json'
        units.write_text(_units_text())
        with pytest.raises(SystemExit) as exited:
            harness.main(['measure', '--units', str(units), '--policy', str(tmp_path / 'absent.toml'),
                          '--checkout', str(tmp_path)])

        assert exited.value.code == 2

    def test_a_work_directory_in_the_checkout(self, tmp_path: Path) -> None:
        units, policy = tmp_path / 'units.json', tmp_path / 'policy.toml'
        units.write_text(_units_text())
        policy.write_text('schema = "df.verify-policy/1"\n')
        with pytest.raises(SystemExit) as exited:
            harness.main(['measure', '--units', str(units), '--policy', str(policy), '--checkout', str(tmp_path),
                          '--work', str(tmp_path / 'work')])

        assert exited.value.code == 2
        assert not (tmp_path / 'work').exists()


HARNESS = Path(harness.__file__).resolve()
FIXTURE = HARNESS.parents[1] / 'orchestrator' / 'tests' / '_verify_units_fixture'
SCRIPTS = ('scripts/reads_tracked.sh', 'scripts/lists_and_probes.sh', 'scripts/traces_itself.sh')
#: How long one harness or cargo command may take before a case calls it hung.
COMMAND_TIMEOUT_SECONDS = 600


def _fixture_checkout(tmp_path: Path) -> Path:
    """A git checkout of the fixture project of its own, every file added, nothing built."""
    checkout = tmp_path / 'fixture'
    shutil.copytree(FIXTURE, checkout, ignore=shutil.ignore_patterns('target'))
    for command in (['git', 'init', '--quiet'], ['git', 'add', '--all']):
        subprocess.run(command, cwd=checkout, check=True, capture_output=True)
    return checkout


def _env(tmp_path: Path) -> dict[str, str]:
    temp = tmp_path / 'tmp'
    temp.mkdir(exist_ok=True)
    inherited = {name: value for name, value in os.environ.items() if not name.startswith('DF_VERIFY_UNITS')}
    return {**inherited, 'TMPDIR': str(temp), 'CARGO_TARGET_DIR': str(tmp_path / 'target')}


def _command(arguments: list[str], cwd: Path, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(arguments, cwd=cwd, env=env, capture_output=True, text=True, timeout=COMMAND_TIMEOUT_SECONDS,
                          check=False)


def _harness(arguments: list[str], cwd: Path, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    """The harness as reify's leaf π runs it: dark-factory's interpreter, the script by its absolute
    path, from the checkout measured."""
    return _command([sys.executable, str(HARNESS), *arguments], cwd, env)


def _measured(tmp_path: Path, checkout: Path, units: str, env: dict[str, str], *, policy: str = 'policy.toml',
              more: tuple[str, ...] = ()) -> tuple[dict[str, Any], str]:
    document = tmp_path / 'units.json'
    document.write_text(units)
    report = tmp_path / 'report.json'
    measured = _harness(['measure', '--units', str(document), '--policy', policy, '--json', str(report), *more],
                        checkout, env)
    assert measured.returncode == 0, measured.stderr
    return json.loads(report.read_text()), measured.stdout


@pytest.mark.host
def test_measure_on_the_fixture_scripts_reports_both_ways_and_names_the_script_that_uses_ptrace(
    tmp_path: Path,
) -> None:
    checkout, env = _fixture_checkout(tmp_path), _env(tmp_path)
    units = _harness(['units', 'scripts', '--class', 'infra', '--start', 'sh', *SCRIPTS], checkout, env)
    assert units.returncode == 0, units.stderr

    report, table = _measured(tmp_path, checkout, units.stdout, env)

    by_unit = {unit['unit']: unit for unit in report['units']}
    assert list(by_unit) == list(SCRIPTS)
    for name, unit in by_unit.items():
        assert unit['untraced']['ending'] == 'passed', (name, unit)
        for way in ('traced', 'untraced'):
            assert unit[way]['cpu_seconds'] is not None and unit[way]['wall_seconds'] is not None, (name, way, unit)
        assert unit['traced']['tracer_cpu_seconds'] is not None, (name, unit)
        assert unit['untraced']['tracer_cpu_seconds'] is None, (name, unit)
    assert {name: unit['change'] for name, unit in by_unit.items()} == {
        'scripts/reads_tracked.sh': 'same', 'scripts/lists_and_probes.sh': 'same', 'scripts/traces_itself.sh': 'uses_ptrace',
    }
    assert by_unit['scripts/traces_itself.sh']['traced']['ending'] == 'failed'
    assert report['totals']['uses_ptrace'] == ['scripts/traces_itself.sh']
    lines = table.splitlines()
    assert 'changed under tracing: scripts/traces_itself.sh (uses ptrace)' in lines
    assert any(line.startswith('class infra: 3 units, 3 measured both ways') for line in lines), table


NEVER_TRACED_POLICY = '''schema = "df.verify-policy/1"

[[never_trace]]
unit = "scripts/lists_and_probes.sh"
reason = "the harness reports a unit the client never traces as not measured"
owner = { task = 15446 }
'''


@pytest.mark.host
def test_measure_reports_a_never_traced_unit_and_one_that_cannot_start_as_not_measured_and_the_rest_as_usual(
    tmp_path: Path,
) -> None:
    checkout, env = _fixture_checkout(tmp_path), _env(tmp_path)
    (checkout / 'never-traced.toml').write_text(NEVER_TRACED_POLICY)
    subprocess.run(['git', 'add', 'never-traced.toml'], cwd=checkout, check=True, capture_output=True)
    units = {'schema': harness.UNITS_SCHEMA, 'class': 'infra', 'units': [
        {'unit': script, 'argv': ['sh', script], 'cwd': '.', 'env': {}}
        for script in ('scripts/reads_tracked.sh', 'scripts/lists_and_probes.sh')
    ] + [{'unit': 'scripts/nowhere.sh', 'argv': ['sh', 'scripts/nowhere.sh'], 'cwd': 'nowhere', 'env': {}}]}
    work = tmp_path / 'work'

    report, table = _measured(tmp_path, checkout, json.dumps(units), env, policy='never-traced.toml',
                              more=('--work', str(work)))

    by_unit = {unit['unit']: unit for unit in report['units']}
    assert by_unit['scripts/reads_tracked.sh']['change'] == 'same'
    never = by_unit['scripts/lists_and_probes.sh']
    assert (never['traced']['ending'], never['traced']['note']) == ('not_measured', 'ran never_trace')
    assert (never['untraced']['ending'], never['change']) == ('passed', 'not_measured')
    for way in ('traced', 'untraced'):
        run = by_unit['scripts/nowhere.sh'][way]
        assert run['ending'] == 'not_measured' and 'did not start' in run['note'] and 'nowhere' in run['note'], run
    assert report['totals']['not_measured'] == ['scripts/lists_and_probes.sh', 'scripts/nowhere.sh']
    assert any(line.startswith('class infra: 3 units, 1 measured both ways') for line in table.splitlines()), table
    sessions = list((work / 'store' / df_verify_units.SESSIONS_DIR).iterdir())
    assert sessions and not any(journal.collector_running(session) for session in sessions), sessions


def _nextest_listing(checkout: Path, env: dict[str, str]) -> str:
    listed = _command(['cargo', 'nextest', 'list', '--locked', '--message-format', 'json'], checkout, env)
    assert listed.returncode == 0, listed.stderr
    return listed.stdout


@pytest.mark.host
def test_measure_on_the_fixture_workspace_measures_every_rust_unit_both_ways(tmp_path: Path) -> None:
    checkout, env = _fixture_checkout(tmp_path), _env(tmp_path)
    listing = tmp_path / 'list.json'
    listing.write_text(_nextest_listing(checkout, env))
    units = _harness(['units', 'nextest', '--list', str(listing), '--pass', 'debug'], checkout, env)
    assert units.returncode == 0, units.stderr

    report, table = _measured(tmp_path, checkout, units.stdout, env)

    by_unit = {unit['unit']: unit for unit in report['units']}
    assert sorted(by_unit) == [
        'fixture-core::reads_data@debug$reads_greeting', 'fixture-core@debug$tests::adds',
        'fixture-tools@debug$tests::doubles',
    ]
    for name, unit in by_unit.items():
        assert (unit['traced']['ending'], unit['untraced']['ending'], unit['change']) == ('passed', 'passed', 'same'), (
            name, unit)
        assert unit['traced']['tracer_cpu_seconds'] is not None, (name, unit)
    assert 'changed under tracing: none' in table.splitlines()


def _build(checkout: Path, env: dict[str, str], target: Path) -> None:
    built = _command(['cargo', 'build', '--tests', '--locked', '--target-dir', str(target)], checkout, env)
    assert built.returncode == 0, built.stderr


@pytest.mark.large
def test_compare_builds_of_one_tree_finds_every_program_the_same_and_after_an_edit_names_what_changed(
    tmp_path: Path,
) -> None:
    checkout, env = _fixture_checkout(tmp_path), _env(tmp_path)
    first, second = tmp_path / 'target-a', tmp_path / 'target-b'
    _build(checkout, env, first)
    _build(checkout, env, second)

    unchanged = harness.compare_builds(first, second)

    assert len(unchanged.programs) >= 3, unchanged
    assert {program.verdict for program in unchanged.programs} == {harness.Verdict.SAME}, unchanged

    tools = checkout / 'crates' / 'tools' / 'src' / 'lib.rs'
    tools.write_text(tools.read_text().replace('super::twice(3), 6', 'super::twice(4), 8'))
    _build(checkout, env, second)
    out = tmp_path / 'builds.json'
    printed = io.StringIO()
    with redirect_stdout(printed):
        assert harness.main(['compare-builds', str(first), str(second), '--json', str(out)]) == 0

    wire = json.loads(out.read_text())
    differ = wire['differ']
    assert differ and all('fixture_tools-' in program for program in differ), wire
    assert any('fixture_core-' in program['program'] and program['verdict'] == 'same' for program in wire['programs'])
    assert f'contents differ: {", ".join(differ)}' in printed.getvalue().splitlines()
