"""The write-triage gate command's verdict on pytest JUnit reports: every boundary row evidenced by a passing test, or not a pass."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

import pytest

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT = Path(__file__).resolve().parents[1] / 'check-triage-rollout.py'


def _load_gate() -> Any:
    spec = importlib.util.spec_from_file_location('check_triage_rollout', SCRIPT)
    assert spec is not None and spec.loader is not None, SCRIPT
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


gate = _load_gate()

ALL_ROWS = {
    f'{boundary}/{polarity}'
    for boundary in (
        'decision_writer', 'receipt_observation', 'reference_reader',
        'ledger_report', 'report_authority', 'runtime_operations',
    )
    for polarity in ('positive', 'negative')
}


@dataclass(frozen=True)
class FakeCase:
    """One testcase of a synthetic report; *problem* is (element, message) for a case that did not pass."""

    name: str
    rows: tuple[str, ...] = ()
    problem: tuple[str, str] | None = None


GREEN = (
    FakeCase('test_shadow_canary_full', ('report_authority/positive', 'ledger_report/positive')),
    FakeCase('test_rollout_safe_stop[duplicate]', ('report_authority/negative',)),
    *(FakeCase(f'test_row[{row}]', (row,)) for row in sorted(ALL_ROWS)),
)


def junit(cases: Iterable[FakeCase]) -> bytes:
    suite = ElementTree.Element('testsuite', name='pytest')
    for case in cases:
        element = ElementTree.SubElement(suite, 'testcase', classname='tests.test_matrix', name=case.name)
        if case.rows:
            properties = ElementTree.SubElement(element, 'properties')
            for row in case.rows:
                ElementTree.SubElement(properties, 'property', name=gate.ROW_PROPERTY, value=row)
        if case.problem is not None:
            tag, message = case.problem
            ElementTree.SubElement(element, tag, message=message)
    root = ElementTree.Element('testsuites')
    root.append(suite)
    return ElementTree.tostring(root)


def leg_writing(report: bytes | None, code: int = 0) -> Callable[..., int]:
    """A leg runner whose first leg writes *report* and exits *code*; any later leg is green and empty."""
    first = gate.LEGS[0].name

    def run(leg: Any, report_path: Path, timeout: float) -> int:
        body = report if leg.name == first else junit(())
        if body is not None:
            report_path.write_bytes(body)
        return code if leg.name == first else 0

    return run


@pytest.fixture
def judged(capsys: pytest.CaptureFixture[str]) -> Callable[..., tuple[int, dict[str, Any]]]:
    """The exit code and the JSON verdict on the last stdout line of one ``main`` run."""

    def run(run_leg: Callable[..., int]) -> tuple[int, dict[str, Any]]:
        code = gate.main([], run_leg=run_leg)
        return code, json.loads(capsys.readouterr().out.splitlines()[-1])

    return run


def test_every_matrix_file_is_run_by_a_leg() -> None:
    """A suite that records matrix rows but is in no leg would leave its rows unproven by the gate."""
    found = subprocess.run(
        ['git', 'grep', '--untracked', '-l', '-e', SCRIPT.name, '-e', 'evidences_fixture', '--',
         'fused-memory/tests/*test_*.py', 'orchestrator/tests/*test_*.py'],
        cwd=gate.REPO_ROOT, capture_output=True, text=True, check=True,
    ).stdout.split()
    in_a_leg = {str((leg.directory / path).relative_to(gate.REPO_ROOT)) for leg in gate.LEGS for path in leg.paths}
    assert in_a_leg == set(found)


def replaced(name: str, **changes: Any) -> tuple[FakeCase, ...]:
    return tuple(replace(case, **changes) if case.name == name else case for case in GREEN)


def test_the_required_rows_are_both_polarities_of_the_six_boundaries() -> None:
    assert set(gate.REQUIRED_ROWS) == ALL_ROWS
    assert set(gate.WITNESSES) == {'test_shadow_canary_full', 'test_rollout_safe_stop'}


def test_every_row_and_both_witnesses_passing_is_a_pass(judged) -> None:
    code, verdict = judged(leg_writing(junit(GREEN)))
    assert code == 0
    assert verdict['verdict'] == 'pass'
    assert set(verdict['rows']) == ALL_ROWS
    assert verdict['findings'] == []


def test_a_row_no_test_evidences_fails_by_name(judged) -> None:
    code, verdict = judged(leg_writing(junit(replaced('test_row[reference_reader/negative]', rows=()))))
    assert (code, verdict['verdict']) == (1, 'fail')
    assert [f for f in verdict['findings'] if 'reference_reader/negative' in f]


@pytest.mark.parametrize('tag', ['skipped', 'failure', 'error'])
def test_a_row_whose_only_test_did_not_pass_fails_naming_it_and_why(judged, tag: str) -> None:
    name = 'test_row[runtime_operations/negative]'
    code, verdict = judged(leg_writing(junit(replaced(name, problem=(tag, 'the lane was down')))))
    assert (code, verdict['verdict']) == (1, 'fail')
    assert 'runtime_operations/negative' not in verdict['rows']
    assert [f for f in verdict['findings'] if name in f and tag in f and 'the lane was down' in f]
    assert [f for f in verdict['findings'] if f.startswith('runtime_operations/negative')]


@pytest.mark.parametrize('witness', ['test_shadow_canary_full', 'test_rollout_safe_stop'])
def test_an_absent_witness_fails_although_every_row_is_covered(judged, witness: str) -> None:
    code, verdict = judged(leg_writing(junit(case for case in GREEN if not case.name.startswith(witness))))
    assert (code, verdict['verdict']) == (1, 'fail')
    assert set(verdict['rows']) == ALL_ROWS
    assert [f for f in verdict['findings'] if witness in f]


def test_an_unknown_row_id_fails_by_name(judged) -> None:
    stray = FakeCase('test_stray', ('decision_writer/sideways',))
    code, verdict = judged(leg_writing(junit((*GREEN, stray))))
    assert (code, verdict['verdict']) == (1, 'fail')
    assert [f for f in verdict['findings'] if 'decision_writer/sideways' in f and 'test_stray' in f]


def test_a_red_exit_with_an_all_green_report_fails(judged) -> None:
    code, verdict = judged(leg_writing(junit(GREEN), code=3))
    assert (code, verdict['verdict']) == (1, 'fail')
    assert [f for f in verdict['findings'] if gate.LEGS[0].name in f and '3' in f]


@pytest.mark.parametrize('report', [None, b'<testsuites><testsuite>'], ids=['absent', 'truncated'])
def test_a_leg_without_a_readable_report_could_not_be_checked(judged, report: bytes | None) -> None:
    code, verdict = judged(leg_writing(report))
    assert (code, verdict['verdict']) == (2, 'could_not_check')
    assert [f for f in verdict['findings'] if gate.LEGS[0].name in f]


def test_a_leg_that_outlives_its_bound_could_not_be_checked(judged) -> None:
    def hung(leg: Any, report_path: Path, timeout: float) -> int:
        report_path.write_bytes(junit(GREEN))
        raise subprocess.TimeoutExpired(cmd=['pytest'], timeout=timeout)

    code, verdict = judged(hung)
    assert (code, verdict['verdict']) == (2, 'could_not_check')
    assert [f for f in verdict['findings'] if '3600' in f]


def test_the_time_bound_reaches_every_leg(capsys: pytest.CaptureFixture[str]) -> None:
    seen: dict[str, float] = {}

    def run(leg: Any, report_path: Path, timeout: float) -> int:
        seen[leg.name] = timeout
        report_path.write_bytes(junit(GREEN))
        return 0

    assert gate.main(['--timeout-secs', '90'], run_leg=run) == 0
    assert seen == {leg.name: 90.0 for leg in gate.LEGS}
    assert 'pass' in capsys.readouterr().out
