"""Turn the verify cache's defect rows into tasks, slowly and never twice for one site.

Spec: plans/verify-result-cache-prd-a7-per-test.md A7.4 and A7.20;
docs/quality-findings-contract.md §13.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import NamedTuple, Protocol

from shared.finding_key import finding_key, normalise_anchor

HIGH_FROM_SECONDS = 300.0
MEDIUM_FROM_SECONDS = 30.0

_CHILD_PREFIX = 'child:'
_RESERVED_PREFIXES = ('slug:', _CHILD_PREFIX)


class Instrument(StrEnum):
    """A lane command that files defect rows; the value is its name and the tasks' source."""

    REPORT = 'verify-cache-report'
    CENSUS = 'verify-cache-env-census'


class Severity(StrEnum):
    """A filed task's priority (contract §4)."""

    HIGH = 'high'
    MEDIUM = 'medium'
    LOW = 'low'

    @property
    def rank(self) -> int:
        return _SEVERITY_RANK[self]


_SEVERITY_RANK = {Severity.LOW: 0, Severity.MEDIUM: 1, Severity.HIGH: 2}


class DefectTable(StrEnum):
    """A table of defect rows that files tasks; the value is its §1 primary tag."""

    DEPENDS_ON_WHAT_IT_SHOULD_NOT = 'kind:depends-on-what-it-should-not'
    FAILS_ONLY_UNDER_OBSERVATION = 'kind:fails-only-under-observation'
    CENSUS_WORKING_DIRECTORY = 'kind:census-working-directory'
    CENSUS_HOME_AND_GIT = 'kind:census-home-and-git'

    @property
    def instrument(self) -> Instrument:
        return _TABLE_FACTS[self].instrument

    @property
    def title(self) -> str:
        return _TABLE_FACTS[self].title

    @property
    def severity_floor(self) -> Severity:
        return _TABLE_FACTS[self].severity_floor


class _TableFacts(NamedTuple):
    instrument: Instrument
    title: str
    severity_floor: Severity


_TABLE_FACTS = {
    DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT: _TableFacts(
        Instrument.REPORT, 'Test depends on what it should not', Severity.LOW,
    ),
    DefectTable.FAILS_ONLY_UNDER_OBSERVATION: _TableFacts(
        Instrument.REPORT, 'Test fails only under observation', Severity.MEDIUM,
    ),
    DefectTable.CENSUS_WORKING_DIRECTORY: _TableFacts(
        Instrument.CENSUS, 'Test fails with its own temp working directory', Severity.HIGH,
    ),
    DefectTable.CENSUS_HOME_AND_GIT: _TableFacts(
        Instrument.CENSUS,
        'Test fails with an empty home and masked git configuration',
        Severity.HIGH,
    ),
}


def _refuse_unless_normal(anchor: str) -> None:
    if not anchor or normalise_anchor(anchor) != anchor:
        raise ValueError(
            'a defect site anchor must already be in the finding-key normal form '
            f'(contract §2: no surrounding whitespace, backslash or line pin): {anchor!r}'
        )


@dataclass(frozen=True)
class CodeSite:
    """A frame (``path::Type.method``) or a module (``path``), repo-relative."""

    anchor: str

    def __post_init__(self) -> None:
        if self.anchor.startswith(_RESERVED_PREFIXES):
            raise ValueError(f'a code site anchor must not carry a slug: or child: prefix: {self.anchor!r}')
        _refuse_unless_normal(self.anchor)
        path = self.anchor.partition('::')[0]
        if path.startswith('/'):
            raise ValueError(f'a code site anchor must be repo-relative, not absolute: {self.anchor!r}')
        if '..' in path.split('/'):
            raise ValueError(f'a code site anchor must not hold a .. segment: {self.anchor!r}')


@dataclass(frozen=True)
class ChildReadSite:
    """A file a child process reads: the program and the path it reads (open question 16)."""

    program: str
    path: str

    def __post_init__(self) -> None:
        if not self.program or ':' in self.program or any(c.isspace() for c in self.program):
            raise ValueError(
                'a child-read site program must be non-empty, without ":" or whitespace: '
                f'{self.program!r}'
            )
        if not self.path:
            raise ValueError(f'a child-read site must name the path its program reads: {self.path!r}')
        _refuse_unless_normal(self.anchor)

    @property
    def anchor(self) -> str:
        return f'{_CHILD_PREFIX}{self.program}:{self.path}'


DefectSite = CodeSite | ChildReadSite


@dataclass(frozen=True)
class DefectRow:
    """One site in one table: the tests it reaches, their summed time, and what is wrong."""

    site: DefectSite
    table: DefectTable
    tests: tuple[str, ...]
    seconds: float
    statement: str
    hold: str | None = None

    def __post_init__(self) -> None:
        anchor = self.site.anchor
        if not self.tests:
            raise ValueError(f'a defect row must name the tests its site reaches: {anchor!r}')
        if not self.seconds >= 0:
            raise ValueError(f'a defect row cannot have negative summed seconds {self.seconds!r}: {anchor!r}')
        if not self.statement.strip():
            raise ValueError(f'a defect row must carry a statement of the defect: {anchor!r}')
        if self.hold is not None and not self.hold.strip():
            raise ValueError(f'a held defect row must say why it is held: {anchor!r}')


class AreaRule(Protocol):
    """Contract §3's path-to-area rule (scripts/legibility/finding_area.py::AreaMap satisfies it)."""

    def area_of(self, anchor: str) -> str: ...


@dataclass(frozen=True)
class FilingRun:
    """One filing attempt's identity: where, by which instrument, when, and the area rule it keys with."""

    project_root: Path
    instrument: Instrument
    run_id: str
    at: datetime
    area_rule: AreaRule

    def __post_init__(self) -> None:
        if not self.run_id.strip():
            raise ValueError(f'a filing run needs a run id: {self.run_id!r}')
        if self.at.tzinfo is None or self.at.utcoffset() is None:
            raise ValueError(f'a filing run time must carry a UTC offset: {self.at!r}')


def row_key(row: DefectRow, area_rule: AreaRule) -> str:
    anchor = row.site.anchor
    return finding_key(area_rule.area_of(anchor), anchor, row.table.value)


def severity_of(row: DefectRow) -> Severity:
    if row.seconds >= HIGH_FROM_SECONDS:
        band = Severity.HIGH
    elif row.seconds >= MEDIUM_FROM_SECONDS:
        band = Severity.MEDIUM
    else:
        band = Severity.LOW
    return max(band, row.table.severity_floor, key=lambda severity: severity.rank)


def run_record_path(project_root: Path, instrument: Instrument) -> Path:
    return project_root / 'data' / 'verify_cache' / 'defect_filing' / f'{instrument.value}.json'
