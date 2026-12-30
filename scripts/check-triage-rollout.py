#!/usr/bin/env python3
"""Whether the write-triage rollout's integration matrix passes, row by row.

Runs the suites that prove plans/write-triage-shadow-prd.md's six boundary rows
in both polarities, the full shadow-to-canary sequence and the safe stops, then
checks that each row was evidenced by a test that passed. A plain pytest exit
code is 0 when a row's test was deselected, skipped or deleted; this command
fails there. Task 14604 runs it before it arms a release.

It works over tmp stores only. It reads and writes no deployed config or store
and never arms a release. Run it from anywhere in the checkout:

    uv run --no-sync --project fused-memory python scripts/check-triage-rollout.py

It prints one line per row, then a compact JSON verdict as its last line. Exit
codes: 0 every row and witness passed; 1 a row is missing or a test did not
pass; 2 it could not check (no readable report, or a suite outlived its bound).
"""

from __future__ import annotations

import argparse
import contextlib
import enum
import itertools
import json
import os
import signal
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from xml.etree import ElementTree

REPO_ROOT: Final = Path(__file__).resolve().parents[1]


class Boundary(enum.StrEnum):
    """The PRD's boundary rows: two components that meet, and what crosses between them."""

    DECISION_WRITER = 'decision_writer'
    RECEIPT_OBSERVATION = 'receipt_observation'
    REFERENCE_READER = 'reference_reader'
    LEDGER_REPORT = 'ledger_report'
    REPORT_AUTHORITY = 'report_authority'
    RUNTIME_OPERATIONS = 'runtime_operations'


class Polarity(enum.StrEnum):
    POSITIVE = 'positive'
    NEGATIVE = 'negative'


def row_id(boundary: Boundary, polarity: Polarity) -> str:
    return f'{boundary}/{polarity}'


#: The JUnit property a test records with ``record_property`` to say which row it evidences.
ROW_PROPERTY: Final = 'triage_rollout_row'
REQUIRED_ROWS: Final = tuple(row_id(b, p) for b, p in itertools.product(Boundary, Polarity))
#: The tests the PRD names; each must have passed under its own name.
WITNESSES: Final = ('test_shadow_canary_full', 'test_rollout_safe_stop')


@dataclass(frozen=True)
class Leg:
    """One pytest run of the matrix: a workspace member's directory and the suites in it."""

    name: str
    directory: Path
    paths: tuple[str, ...]


LEGS: Final = (
    Leg('fused-memory', REPO_ROOT / 'fused-memory', (
        'tests/test_triage_rollout_integration.py',
        'tests/test_triage_rollout_boundaries.py',
    )),
    Leg('orchestrator', REPO_ROOT / 'orchestrator', ('tests/test_triage_prompt_contract.py',)),
)

RunLeg = Callable[[Leg, Path, float], int]


class Outcome(enum.StrEnum):
    """How a testcase ended; every member but ``PASSED`` is the JUnit element that says so."""

    PASSED = 'passed'
    FAILURE = 'failure'
    ERROR = 'error'
    SKIPPED = 'skipped'


@dataclass(frozen=True)
class Case:
    """One testcase of a leg's report."""

    name: str
    rows: tuple[str, ...]
    outcome: Outcome
    message: str = ''


class Status(enum.StrEnum):
    PASS = 'pass'
    FAIL = 'fail'
    COULD_NOT_CHECK = 'could_not_check'


EXIT_CODES: Final[Mapping[Status, int]] = {Status.PASS: 0, Status.FAIL: 1, Status.COULD_NOT_CHECK: 2}


@dataclass(frozen=True)
class Verdict:
    """The matrix's answer: the tests that evidence each covered row, and every reason it is not a pass."""

    status: Status
    rows: Mapping[str, tuple[str, ...]]
    findings: tuple[str, ...]


class UnreadableReport(Exception):
    """A leg left no JUnit report, or one that does not parse."""


def run_leg(leg: Leg, report_path: Path, timeout: float) -> int:
    """Run *leg* with its JUnit report at *report_path*; return pytest's exit code.

    ``-m ''`` overrides the member's own deselections, so the ``large`` sequence
    test runs. The run has its own process group, which is killed whole when it
    outlives *timeout* seconds (raises ``subprocess.TimeoutExpired``).
    """
    command = [
        sys.executable, '-m', 'pytest', *leg.paths, '-m', '', '-p', 'no:cacheprovider', '-q',
        '--junitxml', str(report_path),
    ]
    with subprocess.Popen(command, cwd=leg.directory, start_new_session=True, stdout=sys.stderr) as process:
        try:
            return process.wait(timeout)
        except BaseException:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            raise


def read_report(report_path: Path) -> tuple[Case, ...]:
    """Every testcase of the JUnit report at *report_path*; raises :class:`UnreadableReport`."""
    try:
        root = ElementTree.parse(report_path).getroot()
    except (OSError, ElementTree.ParseError) as error:
        raise UnreadableReport(f'no readable report ({error})') from error
    return tuple(_case(element) for element in root.iter('testcase'))


def _case(element: ElementTree.Element) -> Case:
    rows = tuple(
        prop.get('value', '') for prop in element.iter('property') if prop.get('name') == ROW_PROPERTY
    )
    for outcome in (Outcome.FAILURE, Outcome.ERROR, Outcome.SKIPPED):
        problem = element.find(outcome)
        if problem is not None:
            return Case(element.get('name', ''), rows, outcome, problem.get('message', ''))
    return Case(element.get('name', ''), rows, Outcome.PASSED)


def judge(cases: Iterable[Case], exit_codes: Mapping[str, int]) -> Verdict:
    """The verdict on every leg's *cases* and pytest *exit_codes* (by leg name); never ``COULD_NOT_CHECK``."""
    covered: dict[str, tuple[str, ...]] = {}
    witnessed: set[str] = set()
    findings: list[str] = []
    for case in cases:
        findings += [
            f'{case.name}: unknown row {row!r}' for row in case.rows if row not in REQUIRED_ROWS
        ]
        if case.outcome is not Outcome.PASSED:
            findings.append(f'{case.name}: {case.outcome}: {case.message}')
            continue
        witnessed.add(case.name.partition('[')[0])
        for row in case.rows:
            covered[row] = (*covered.get(row, ()), case.name)
    findings += [f'{row}: no passing test evidences it' for row in REQUIRED_ROWS if row not in covered]
    findings += [f'{name}: this test did not pass or did not run' for name in WITNESSES if name not in witnessed]
    findings += [f'{leg}: pytest exited {code}' for leg, code in exit_codes.items() if code]
    status = Status.FAIL if findings else Status.PASS
    return Verdict(status, {row: covered[row] for row in REQUIRED_ROWS if row in covered}, tuple(findings))


def check(run: RunLeg, timeout: float) -> Verdict:
    """Run every leg through *run* and judge them together."""
    cases: list[Case] = []
    exit_codes: dict[str, int] = {}
    unchecked: list[str] = []
    with tempfile.TemporaryDirectory(prefix='triage-rollout-gate-') as scratch:
        for leg in LEGS:
            report_path = Path(scratch) / f'{leg.name}.xml'
            try:
                exit_codes[leg.name] = run(leg, report_path, timeout)
                cases += read_report(report_path)
            except subprocess.TimeoutExpired:
                unchecked.append(f'{leg.name}: still running after {timeout:g} s')
            except UnreadableReport as error:
                unchecked.append(f'{leg.name}: {error}; pytest exited {exit_codes[leg.name]}')
    verdict = judge(cases, exit_codes)
    if unchecked:
        return Verdict(Status.COULD_NOT_CHECK, verdict.rows, (*unchecked, *verdict.findings))
    return verdict


def main(argv: Sequence[str], *, run_leg: RunLeg = run_leg) -> int:
    parser = argparse.ArgumentParser(description='Check the write-triage rollout integration matrix.')
    parser.add_argument('--timeout-secs', type=float, default=3600.0, help='bound on each suite run (default 3600)')
    arguments = parser.parse_args(argv)
    verdict = check(run_leg, arguments.timeout_secs)
    for row in REQUIRED_ROWS:
        print(f'{"ok     " if row in verdict.rows else "MISSING"} {row}')
    print(json.dumps(
        {'verdict': verdict.status, 'rows': verdict.rows, 'findings': verdict.findings}, separators=(',', ':'),
    ))
    return EXIT_CODES[verdict.status]


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
