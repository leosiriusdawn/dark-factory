"""Table 3 of the stage-1 report: tests that fail only under observation, over every observed pass in the store,
and the newest pass's list of tests that failed unobserved too (A7.2, A7.4).

A test is filed exactly when the observed pass stops observing it, by observed_pass.no_longer_observed,
so "three observed passes running" has one definition.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from orchestrator.verify_cache.audit_nodes import PytestNode
from orchestrator.verify_cache.defect_filing import CodeSite, DefectRow, DefectTable
from orchestrator.verify_cache.observation_store import PassObservation, TestRef
from orchestrator.verify_cache.observed_pass import NO_LONGER_OBSERVED_AFTER, no_longer_observed
from orchestrator.verify_cache.stage1.passes import ReadPasses

_PARAMETRISATION = re.compile(r'\[.*\]$')
_NODE_SEPARATOR = '::'


@dataclass(frozen=True)
class FlaggedTest:
    """One test: in how many observed passes it failed only under observation and failed unobserved too,
    the first and last day of those passes (None when they were pruned), and its observed seconds."""

    ref: TestRef
    only_observed_passes: int
    unobserved_too_passes: int
    first_day: date | None
    last_day: date | None
    seconds: float

    @property
    def window_text(self) -> str:
        """The first and last day of its flagged passes as a clause, or '' once they were pruned."""
        if self.first_day is None or self.last_day is None:
            return ''
        return f', from {self.first_day.isoformat()} to {self.last_day.isoformat()}'

    @property
    def likely_flake(self) -> bool:
        """It also failed unobserved, so it is more likely a flake than a dependence on being unobserved."""
        return self.only_observed_passes > 0 and self.unobserved_too_passes > 0


@dataclass(frozen=True)
class FlagsTableRow:
    """One test function's parametrisations: its anchor (None when the tree holds no file of it), why
    it is not fileable, and the hold that keeps it from filing until the observed pass stops observing it."""

    site: CodeSite | None
    tests: tuple[FlaggedTest, ...]
    hold: str | None
    unfileable_reason: str | None

    @property
    def seconds(self) -> float:
        return sum(test.seconds for test in self.tests)

    def to_defect_row(self) -> DefectRow:
        if self.site is None:
            raise ValueError(f'a row with no anchor is not fileable: {self.unfileable_reason}')
        return DefectRow(
            site=self.site,
            table=DefectTable.FAILS_ONLY_UNDER_OBSERVATION,
            tests=tuple(str(PytestNode(test.ref.module, test.ref.test)) for test in self.tests),
            seconds=self.seconds,
            statement=self._statement(),
            hold=self.hold,
        )

    def _statement(self) -> str:
        parts = [
            f'{PytestNode(test.ref.module, test.ref.test)} failed only under observation in '
            f'{test.only_observed_passes} observed passes and unobserved too in {test.unobserved_too_passes}'
            f'{test.window_text}'
            for test in self.tests
        ]
        return 'The test fails when observed and passes when re-run unobserved: ' + '; '.join(parts)


def flags_table(read: ReadPasses, tree: Path) -> tuple[FlagsTableRow, ...]:
    """Table 3: one row per test function flagged failing only under observation, largest seconds first."""
    observations = [(stored.record.started_at.date(), _observation(stored.record.observation)) for stored in read.observed]
    filed_now = no_longer_observed(tuple(stored.record for stored in read.observed))
    flagged = {ref for _, observation in observations for ref in observation.failed_only_observed} | filed_now
    groups: defaultdict[tuple[str, str], list[TestRef]] = defaultdict(list)
    for ref in sorted(flagged):
        groups[ref.module, _function_of(ref.test)].append(ref)
    rows = [_row(refs, observations, filed_now, read, tree) for refs in groups.values()]
    return tuple(sorted(rows, key=lambda row: (-row.seconds, row.tests[0].ref)))


def unobserved_too_list(read: ReadPasses) -> tuple[TestRef, ...]:
    """The newest observed pass's tests that failed unobserved too; printed after Table 3, never filed."""
    if not read.observed:
        return ()
    return tuple(sorted(_observation(read.observed[-1].record.observation).failed_unobserved_too))


def _observation(observation: PassObservation | None) -> PassObservation:
    assert observation is not None, 'ReadPasses.observed holds observed passes only'
    return observation


def _row(
    refs: list[TestRef],
    observations: list[tuple[date, PassObservation]],
    filed_now: frozenset[TestRef],
    read: ReadPasses,
    tree: Path,
) -> FlagsTableRow:
    tests = tuple(_flagged(ref, observations, read.flagged_seconds.get(ref, 0.0)) for ref in refs)
    site, unfileable = _anchor(refs[0], tree)
    hold = None if filed_now.intersection(refs) else _hold(refs, observations)
    return FlagsTableRow(site, tests, hold, unfileable)


def _flagged(ref: TestRef, observations: list[tuple[date, PassObservation]], seconds: float) -> FlaggedTest:
    only = [day for day, observation in observations if ref in observation.failed_only_observed]
    too = [day for day, observation in observations if ref in observation.failed_unobserved_too]
    days = sorted({*only, *too})
    return FlaggedTest(ref, len(only), len(too), days[0] if days else None, days[-1] if days else None, seconds)


def _hold(refs: list[TestRef], observations: list[tuple[date, PassObservation]]) -> str:
    running = max(_running(ref, observations) for ref in refs)
    passes = 'observed pass' if running == 1 else 'observed passes'
    head = (
        f'failed only under observation in {running} {passes} running'
        if running
        else 'did not fail only under observation in the newest observed pass'
    )
    return f'{head}; filed from {NO_LONGER_OBSERVED_AFTER} running, when the observed pass stops observing it'


def _running(ref: TestRef, observations: list[tuple[date, PassObservation]]) -> int:
    count = 0
    for _, observation in reversed(observations):
        if ref not in observation.failed_only_observed:
            break
        count += 1
    return count


def _function_of(test: str) -> str:
    return _PARAMETRISATION.sub('', test)


def _anchor(ref: TestRef, tree: Path) -> tuple[CodeSite | None, str | None]:
    candidates = PytestNode(ref.module, _function_of(ref.test)).repo_nodeids
    for nodeid in candidates:
        path, _, member = nodeid.partition(_NODE_SEPARATOR)
        if (tree / path).is_file():
            return _code_site(path, member.replace(_NODE_SEPARATOR, '.'))
    files = ' or '.join(nodeid.partition(_NODE_SEPARATOR)[0] for nodeid in candidates)
    return None, f'the tree holds no test file {files}'


def _code_site(path: str, member: str) -> tuple[CodeSite | None, str | None]:
    """The test function's frame, or the module for a node with no member (a collection error);
    an anchor F1 refuses is a reason the row is not fileable, never an exception out of the table."""
    anchor = f'{path}{_NODE_SEPARATOR}{member}' if member else path
    try:
        return CodeSite(anchor), None
    except ValueError as exc:
        return None, str(exc)
