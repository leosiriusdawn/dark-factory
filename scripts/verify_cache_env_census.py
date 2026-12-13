#!/usr/bin/env python3
"""The test-environment census: which tests fail only with both test-environment switches on
(plans/verify-result-cache-prd-a7-per-test.md A7.7, A7.15 row 46, A7.16, A7.20).

A7.7 gives each test its own temp working directory (DF_TEST_TEMP_WORKDIR) and, separately, an
empty home and masked git configuration (DF_TEST_EMPTY_HOME). Before either is turned on for
every verify, this census runs every suite at main's head with both on: each audit module's
merge-gate test leg, and each enabled cost-class-off-gate lane entry. Each test that fails then
is compared at the same head without the switches: a module's suite re-runs its failures with
neither switch on, and a cost-class-off-gate entry is compared with its own lane pass at the
head. A test that fails there too is failing on main or flaking: it is named under failing_plain
and counted against neither switch. One that a narrowed re-run cannot run at all was never
compared: it is named under unrunnable, counted against neither switch, and keeps both checks
from passing. One that passes there is re-run with both on;
if it fails again it is counted against the switch whose run alone reproduces it, or against
both when neither alone does. A site whose run, or its module's plain re-run, does not complete
is "not yet", never counted.

The record is the interface. Each census writes one JSON file under
<main checkout>/data/verify_cache/env_census/ (CensusRecord, format 2): the dispatcher's result,
and for each remote verify host on the roster its newest result or why it could not be reached
(a host that could not be reached keeps both checks from passing). The checks `--check working-directory` (piW)
and `--check home-and-git` (piH) read only that record and answer 0, 75 or 1
(scripts/_predicate_exit.py). A test failing at one dispatcher site in two censuses running is filed
through verify_cache/defect_filing.py; a host's failures are not filed.

Each enabled remote verify host (config.enabled_verify_runners) gets one full verify of the head with
both switches on, one host at a time, while the dispatcher measures its own sites. One run cannot tell
the two switches apart, so each failure there counts against both. A host is verified again when it
has no result, could not be reached, lists a failing test or an unsettled site, is older than
HOST_RESULT_MAX_AGE, or was taken before main held the working-directory switch; otherwise its newest
result is carried forward. A host's verify starts only within HOST_START_SHARE of
git.offline_lane_run_timeout_secs, counted from the end of the provision; a due host not started by then
could not be reached (out of time). That keeps the lane from killing the census before it writes its
record, on the assumption that the last host started finishes its one verify in the rest of the lane's
timeout. The dispatch, and how it runs beside the merge lane without queueing, is
scripts/verify_cache_env_census_remote.py's.

The lane runs it once a day; every line it prints is a comment, and it exits non-zero only
when it could not run:

    PROJECT_ROOT="$PWD" uv run --project orchestrator python scripts/verify_cache_env_census.py --every-hours 24 --config dark-factory-orchestrator.yaml

Its entry must follow every cost-class-off-gate-* entry in git.offline_lane_commands: the lane
runs its entries in that order at one head, and an entry with no lane pass at the head answers
"not yet".
"""

from __future__ import annotations

import asyncio
import functools
import json
import os
import posixpath
import subprocess
import sys
import tempfile
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import ClassVar, Protocol, TypeVar

import _repo_root as _repo_root
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET, PredicateParser
from orchestrator.config import (
    PROJECT_CONFIG_FILENAME,
    LaneCommand,
    ModuleConfig,
    OrchestratorConfig,
    VerifyRunnerConfig,
    load_config,
)
from orchestrator.deployed_sha import checkout_head
from orchestrator.offline_lane_confirm import (
    Narrowing,
    narrowing,
    round_trip_failure,
    serial_confirm_command,
)
from orchestrator.offline_lane_records import RECORD_RETENTION, EndedBy, RunRecordStore
from orchestrator.offline_lane_runs import command_cwd
from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from orchestrator.verify_cache.audit_nodes import PytestNode
from orchestrator.verify_cache.audit_run import (
    AuditSelection,
    ModuleRun,
    audit_modules,
    drop_runner_only_env,
    gate_path,
    provision,
    qualified_test_id,
    run_module,
    run_selected_modules,
    select_runs,
    unlinked,
)
from orchestrator.verify_cache.defect_filing import (
    CodeSite,
    DefectRow,
    DefectTable,
    Filed,
    FilingInProgress,
    FilingRun,
    Instrument,
    RunRecordUnreadable,
    file_rows,
)
from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    StoreMissing,
    open_run_directory,
    store_of,
)
from orchestrator.verify_cache.wire import typed_field, wire_fields
from shared.finding_area import load_area_map
from shared.project_layout import CheckoutRootError, main_checkout_of
from shared.safe_io import atomic_write_text
from verify_cache_env_census_remote import (
    GATE_SITE,
    FirstUseHosts,
    HostVerdict,
    Unreached,
    UnreachedCause,
)

from df_test_environment import EMPTY_HOME_ENV, TEMP_WORKDIR_ENV

RECORD_FORMAT = 2
#: The format C1 wrote: its hosts are always empty, so this reader still reads it.
_HOSTLESS_FORMAT = 1
#: The lane entries that run each module's tests the merge gate leaves out (large and host cost classes).
COST_CLASS_ENTRY_PREFIX = 'cost-class-off-gate-'
#: At most this many census rows are filed per FILING_INTERVAL_HOURS (verify_cache/defect_filing.py::file_rows).
FILING_CAP = 10
FILING_INTERVAL_HOURS = 24
#: The repo guard whose presence says a tree holds the working-directory switch (W1).
WORKING_DIRECTORY_SWITCH_TEST = 'tests/repo_guards/test_test_working_directory_is_temp.py'
#: How old the newest census may be for a check to pass.
CENSUS_MAX_AGE = timedelta(days=2)
#: How old a remote verify host's result may be for a check to pass.
HOST_RESULT_MAX_AGE = timedelta(days=7)
#: The share of git.offline_lane_run_timeout_secs within which the census starts a remote host's verify.
HOST_START_SHARE = 0.5
#: How much of one remaining item the checks' JSON verdict quotes.
_SHOWN_ITEM_MAX_CHARS = 120
_RECORD_PREFIX = 'census-'
_RECORD_KEYS = frozenset({'format', 'census_id', 'dispatcher', 'hosts'})
_RESULT_KEYS = frozenset(
    {
        'head', 'taken_at', 'holds_working_directory_switch', 'failing', 'not_yet', 'flakes', 'failing_plain',
        'unrunnable',
    },
)
_UNREACHED_KEYS = frozenset({'head', 'taken_at', 'cause', 'reason'})
#: The tags of a host entry in the record: a one-key mapping saying which kind of result it holds.
_REACHED_TAG = 'reached'
_UNREACHED_TAG = 'could_not_reach'

_T = TypeVar('_T')


class Variable(StrEnum):
    """One test-environment switch the census measures."""

    WORKING_DIRECTORY = 'working-directory'
    HOME_AND_GIT = 'home-and-git'

    @property
    def env_name(self) -> str:
        return _ENV_NAMES[self]

    @property
    def table(self) -> DefectTable:
        return _TABLES[self]


_ENV_NAMES = {Variable.WORKING_DIRECTORY: TEMP_WORKDIR_ENV, Variable.HOME_AND_GIT: EMPTY_HOME_ENV}
_TABLES = {
    Variable.WORKING_DIRECTORY: DefectTable.CENSUS_WORKING_DIRECTORY,
    Variable.HOME_AND_GIT: DefectTable.CENSUS_HOME_AND_GIT,
}

#: Each variable's failing tests, per site (a module prefix or a lane entry name).
Failing = Mapping[Variable, Mapping[str, tuple[str, ...]]]


def _normal_failing(failing: Failing) -> dict[Variable, dict[str, tuple[str, ...]]]:
    return {
        variable: {site: tuple(tests) for site, tests in sorted(failing.get(variable, {}).items())}
        for variable in Variable
    }


@dataclass(frozen=True)
class CensusResult:
    """One census of one machine's tree at one head: the dispatcher's, or a remote verify host's.

    failing_plain holds the tests that failed with both switches on and fail without them too at the
    same head (failing on main, or flaking); they count against neither variable. unrunnable holds
    the tests that failed with both switches on and that a narrowed re-run could not run, so were
    never compared without the switches; they count against neither variable but keep both checks
    from passing.
    """

    head: str
    taken_at: datetime
    holds_working_directory_switch: bool
    failing: Failing
    not_yet: tuple[tuple[str, str], ...] = ()
    flakes: tuple[tuple[str, str], ...] = ()
    failing_plain: tuple[tuple[str, str], ...] = ()
    unrunnable: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'failing', _normal_failing(self.failing))

    def to_json(self) -> dict[str, object]:
        return {
            'head': self.head,
            'taken_at': self.taken_at.astimezone(UTC).isoformat(),
            'holds_working_directory_switch': self.holds_working_directory_switch,
            'failing': {
                variable.value: {site: list(tests) for site, tests in sites.items()}
                for variable, sites in self.failing.items()
            },
            'not_yet': [list(pair) for pair in self.not_yet],
            'flakes': [list(pair) for pair in self.flakes],
            'failing_plain': [list(pair) for pair in self.failing_plain],
            'unrunnable': [list(pair) for pair in self.unrunnable],
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> CensusResult:
        fields = wire_fields(payload, _RESULT_KEYS, where)
        return cls(
            head=typed_field(fields, 'head', str, where),
            taken_at=_aware_time(fields, 'taken_at', where),
            holds_working_directory_switch=typed_field(fields, 'holds_working_directory_switch', bool, where),
            failing=_failing_from_json(typed_field(fields, 'failing', dict, where), f'{where}.failing'),
            not_yet=_pairs(typed_field(fields, 'not_yet', list, where), f'{where}.not_yet'),
            flakes=_pairs(typed_field(fields, 'flakes', list, where), f'{where}.flakes'),
            failing_plain=_pairs(typed_field(fields, 'failing_plain', list, where), f'{where}.failing_plain'),
            unrunnable=_pairs(typed_field(fields, 'unrunnable', list, where), f'{where}.unrunnable'),
        )


def _failing_from_json(payload: dict[str, object], where: str) -> Failing:
    fields = wire_fields(payload, frozenset(variable.value for variable in Variable), where)
    failing: dict[Variable, dict[str, tuple[str, ...]]] = {}
    for variable in Variable:
        sites = typed_field(fields, variable.value, dict, where)
        failing[variable] = {
            _string(site, f'{where}.{variable}'): _strings(tests, f'{where}.{variable}.{site}')
            for site, tests in sites.items()
        }
    return failing


def _pairs(items: list[object], where: str) -> tuple[tuple[str, str], ...]:
    pairs = []
    for index, item in enumerate(items):
        texts = _strings(item, f'{where}[{index}]')
        if len(texts) != 2:
            raise TypeError(f'{where}[{index}] must be a [site, text] pair, got {item!r}')
        pairs.append((texts[0], texts[1]))
    return tuple(pairs)


def _strings(value: object, where: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise TypeError(f'{where} must be a list, got {type(value).__name__}')
    return tuple(_string(item, where) for item in value)


def _string(value: object, where: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f'{where} must hold strings, got {type(value).__name__} {value!r}')
    return value


def _aware_time(fields: Mapping[str, object], name: str, where: str) -> datetime:
    text = typed_field(fields, name, str, where)
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        raise ValueError(f'{where}.{name} is not an ISO 8601 time: {text!r}') from None
    if moment.tzinfo is None:
        raise ValueError(f'{where}.{name} carries no UTC offset: {text!r}')
    return moment


@dataclass(frozen=True)
class HostUnreached:
    """A remote verify host a census could not verify at *head*, and why."""

    head: str
    taken_at: datetime
    cause: UnreachedCause
    reason: str

    def to_json(self) -> dict[str, object]:
        return {
            'head': self.head,
            'taken_at': self.taken_at.astimezone(UTC).isoformat(),
            'cause': self.cause.value,
            'reason': self.reason,
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> HostUnreached:
        fields = wire_fields(payload, _UNREACHED_KEYS, where)
        cause = typed_field(fields, 'cause', str, where)
        if cause not in set(UnreachedCause):
            raise ValueError(f'{where}.cause is {cause!r}, not one of {[str(known) for known in UnreachedCause]}')
        return cls(
            head=typed_field(fields, 'head', str, where),
            taken_at=_aware_time(fields, 'taken_at', where),
            cause=UnreachedCause(cause),
            reason=typed_field(fields, 'reason', str, where),
        )


HostResult = CensusResult | HostUnreached


def _host_to_json(result: HostResult) -> dict[str, object]:
    tag = _REACHED_TAG if isinstance(result, CensusResult) else _UNREACHED_TAG
    return {tag: result.to_json()}


def _host_from_json(payload: object, where: str) -> HostResult:
    if not isinstance(payload, dict) or len(payload) != 1:
        raise TypeError(f'{where} must be a mapping of one tag, {_REACHED_TAG!r} or {_UNREACHED_TAG!r}, got {payload!r}')
    [(tag, body)] = payload.items()
    if tag == _REACHED_TAG:
        return CensusResult.from_json(body, f'{where}.{tag}')
    if tag == _UNREACHED_TAG:
        return HostUnreached.from_json(body, f'{where}.{tag}')
    raise ValueError(f'{where} is tagged {tag!r}, not {_REACHED_TAG!r} or {_UNREACHED_TAG!r}')


def census_id_of(result: CensusResult) -> str:
    """A census's id: its start in UTC, so ids sort by start, then the head it measured."""
    return f'{result.taken_at.astimezone(UTC):%Y%m%dT%H%M%S%fZ}-{result.head[:12]}'


@dataclass(frozen=True)
class CensusRecord:
    """One census: the dispatcher's result, and each remote verify host's result or why it could not be reached."""

    census_id: str
    dispatcher: CensusResult
    hosts: Mapping[str, HostResult] = field(default_factory=dict)

    def to_json(self) -> dict[str, object]:
        return {
            'format': RECORD_FORMAT,
            'census_id': self.census_id,
            'dispatcher': self.dispatcher.to_json(),
            'hosts': {name: _host_to_json(result) for name, result in sorted(self.hosts.items())},
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> CensusRecord:
        fields = wire_fields(payload, _RECORD_KEYS, where)
        found_format = typed_field(fields, 'format', int, where)
        if found_format not in (_HOSTLESS_FORMAT, RECORD_FORMAT):
            raise ValueError(
                f'{where}.format is {found_format}; this reader reads formats {_HOSTLESS_FORMAT} and {RECORD_FORMAT}',
            )
        hosts = typed_field(fields, 'hosts', dict, where)
        if found_format == _HOSTLESS_FORMAT and hosts:
            raise ValueError(f'{where}.hosts must be empty in format {_HOSTLESS_FORMAT}, which held no host result')
        return cls(
            census_id=typed_field(fields, 'census_id', str, where),
            dispatcher=CensusResult.from_json(fields['dispatcher'], f'{where}.dispatcher'),
            hosts={
                _string(name, f'{where}.hosts'): _host_from_json(result, f'{where}.hosts.{name}')
                for name, result in hosts.items()
            },
        )


class CensusRecordUnreadable(Exception):
    """A census record that cannot be read; the message names the file and the field."""

    def __init__(self, path: Path, why: str) -> None:
        self.path = path
        self.why = why
        super().__init__(f'{path}: {why}')


@dataclass(frozen=True)
class CensusStore:
    """The census records of one main checkout, one file per census."""

    root: Path

    @classmethod
    def of(cls, main_checkout: Path) -> CensusStore:
        return cls(main_checkout / 'data' / 'verify_cache' / 'env_census')

    def write(self, record: CensusRecord) -> Path:
        path = self.root / f'{_RECORD_PREFIX}{record.census_id}.json'
        atomic_write_text(path, json.dumps(record.to_json(), indent=2) + '\n', mkdir=True)
        return path

    def newest(self) -> CensusRecord | None:
        paths = self._record_paths()
        return _read(paths[-1], CensusRecord.from_json, 'CensusRecord') if paths else None

    def _record_paths(self) -> list[Path]:
        """Every record file, oldest census first: a file's name sorts by its census's start."""
        if not self.root.is_dir():
            return []
        return sorted(self.root.glob(f'{_RECORD_PREFIX}*.json'))



def _read(path: Path, parse: Callable[[object, str], _T], what: str) -> _T:
    try:
        return parse(json.loads(path.read_text(encoding='utf-8')), what)
    except (OSError, TypeError, ValueError) as exc:
        raise CensusRecordUnreadable(path, str(exc)) from exc


# --- the checks: πW and πH read only the record (A7.20, INV-2) ---------------


def remaining(
    result: CensusResult, variable: Variable, now: datetime, max_age: timedelta, require_switch: bool,
) -> tuple[str, ...]:
    """What still keeps *variable*'s check from passing on *result*: one line per item."""
    items: list[str] = []
    if now - result.taken_at > max_age:
        items.append(f'its result, taken {_iso(result.taken_at)}, is older than {_days(max_age)}')
    if require_switch and not result.holds_working_directory_switch:
        items.append(
            f'its tree at {result.head} does not hold the working-directory switch ({WORKING_DIRECTORY_SWITCH_TEST})',
        )
    items += [f'{site}: not yet ({reason})' for site, reason in result.not_yet]
    items += [
        f'{site}: never compared without the switches, a re-run could not run it: {test}'
        for site, test in result.unrunnable
    ]
    items += [
        f'{site}: {len(tests)} tests fail with {variable} on: {", ".join(tests)}'
        for site, tests in result.failing[variable].items()
        if tests
    ]
    return tuple(items)


@dataclass(frozen=True)
class CheckVerdict:
    variable: Variable
    record: CensusRecord | None
    remaining: tuple[str, ...]

    @property
    def holds(self) -> bool:
        return not self.remaining

    def json_line(self) -> str:
        """The compact JSON verdict, quoting as many remaining items as fit the predicate runner's note."""
        dispatcher = None if self.record is None else self.record.dispatcher
        shown = [_clipped(item) for item in self.remaining]
        while True:
            line = json.dumps(
                {
                    'check': self.variable.value,
                    'verdict': 'pass' if self.holds else 'not yet',
                    'taken_at': None if dispatcher is None else _iso(dispatcher.taken_at),
                    'head': None if dispatcher is None else dispatcher.head,
                    'remaining': len(self.remaining),
                    'shown': shown,
                },
                separators=(',', ':'),
            )
            if len(line) <= PREDICATE_NOTE_MAX_PAYLOAD_CHARS or not shown:
                return line
            shown.pop()


def check_verdict(
    record: CensusRecord | None, variable: Variable, now: datetime, hosts: Sequence[str],
) -> CheckVerdict:
    """*variable*'s check on the newest census *record*: each enabled verify runner in *hosts* needs a result too."""
    if record is None:
        return CheckVerdict(variable, None, ('no census has been taken',))
    require_switch = variable is Variable.HOME_AND_GIT
    dispatcher = record.dispatcher
    items = list(remaining(dispatcher, variable, now, CENSUS_MAX_AGE, require_switch))
    for host in hosts:
        result = record.hosts.get(host)
        if result is None:
            items.append(f'host {host}: no census result')
        elif isinstance(result, HostUnreached):
            items.append(f'host {host}: could not reach ({result.cause}): {result.reason}')
        else:
            items += [
                f'host {host}: {item}' for item in remaining(result, variable, now, HOST_RESULT_MAX_AGE, require_switch)
            ]
    return CheckVerdict(variable, record, tuple(items))


def run_check(store: CensusStore, variable: Variable, now: datetime, hosts: Sequence[str]) -> int:
    """Print each remaining item, then the compact JSON verdict; 0 when the check passes, 75 while not yet, 1 when unreadable."""
    try:
        verdict = check_verdict(store.newest(), variable, now, hosts)
    except CensusRecordUnreadable as exc:
        print(f'cannot read the census record: {exc}', flush=True)
        return EXIT_ERROR
    for item in verdict.remaining:
        print(item)
    print(verdict.json_line(), flush=True)
    return 0 if verdict.holds else EXIT_NOT_YET


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat()


def _days(span: timedelta) -> str:
    return f'{span / timedelta(days=1):g} days'


def _clipped(text: str) -> str:
    return text if len(text) <= _SHOWN_ITEM_MAX_CHARS else f'{text[: _SHOWN_ITEM_MAX_CHARS - 3]}...'


# --- when a census runs (A7.20) ------------------------------------------------


@dataclass(frozen=True)
class CensusStores:
    """The records a census reads and writes, all in the main checkout's data directory."""

    census: CensusStore
    lane: RunRecordStore

    @classmethod
    def of(cls, main_checkout: Path) -> CensusStores:
        return cls(CensusStore.of(main_checkout), RunRecordStore(main_checkout))


def next_due(newest: CensusRecord, every_hours: float) -> datetime:
    """When the census is next due after *newest*."""
    return newest.dispatcher.taken_at + timedelta(hours=every_hours)


def is_due(newest: CensusRecord | None, every_hours: float, now: datetime) -> bool:
    """Whether a census is due at *now*, *newest* being the newest census taken, if any."""
    return newest is None or now >= next_due(newest, every_hours)


class HostDue(StrEnum):
    """Why a census verifies a remote verify host again rather than carrying its newest result."""

    MISSING = 'it has no result'
    UNREACHED = 'the last census could not reach it'
    FAILING = 'its result lists a failing test, or a site not yet or never compared'
    STALE = 'its result is older than the checks accept'
    BEFORE_SWITCH = 'its result was taken before main held the working-directory switch'


def host_due(previous: HostResult | None, now: datetime, main_holds_switch: bool) -> HostDue | None:
    """Why a host whose newest result is *previous* is verified again at *now*; None when that result is carried."""
    if previous is None:
        return HostDue.MISSING
    if isinstance(previous, HostUnreached):
        return HostDue.UNREACHED
    if previous.not_yet or previous.unrunnable or any(tests for sites in previous.failing.values() for tests in sites.values()):
        return HostDue.FAILING
    if now - previous.taken_at > HOST_RESULT_MAX_AGE:
        return HostDue.STALE
    if main_holds_switch and not previous.holds_working_directory_switch:
        return HostDue.BEFORE_SWITCH
    return None


# --- the sites and what each failed in its comparison run ------------------------


@dataclass(frozen=True)
class ModuleSite:
    """A module's merge-gate test leg, compared against the census's own re-run of it with neither switch on."""

    module: ModuleConfig

    @property
    def name(self) -> str:
        return self.module.prefix


@dataclass(frozen=True)
class LaneEntrySite:
    """A cost-class-off-gate lane entry, compared against its own newest lane pass."""

    entry: LaneCommand

    @property
    def name(self) -> str:
        return self.entry.name


Site = ModuleSite | LaneEntrySite


def census_sites(config: OrchestratorConfig) -> tuple[Site, ...]:
    """Every audit module, in prefix order, then every enabled cost-class-off-gate lane entry."""
    modules: list[Site] = [ModuleSite(mc) for mc in audit_modules(config)]
    entries: list[Site] = [
        LaneEntrySite(entry) for entry in config.git.offline_lane_commands
        if entry.enabled and entry.name.startswith(COST_CLASS_ENTRY_PREFIX)
    ]
    return (*modules, *entries)


@dataclass(frozen=True)
class NotYet:
    reason: str


@dataclass(frozen=True)
class WithoutSwitches:
    """What a comparison says of the tests that failed with both switches on: those that fail without them
    too, and those it could not run at all."""

    failing: frozenset[str]
    unrunnable: frozenset[str] = frozenset()


@dataclass(frozen=True)
class LaneBaseline:
    """A site's comparison read from *entry*'s lane pass at the head: the tests that pass failed, as its site names them."""

    entry: str
    failing: frozenset[str]

    @property
    def described(self) -> str:
        return f'the {self.entry} lane pass'

    async def failing_without(self, site: Site, failed: tuple[str, ...], runner: SuiteRunner) -> WithoutSwitches | NotYet:
        return WithoutSwitches(self.failing & frozenset(failed))


@dataclass(frozen=True)
class PlainRerun:
    """A module's comparison: the census's own re-run, at the same head, of what failed, with neither switch on."""

    @property
    def described(self) -> str:
        return "the census's own re-run with " + _env_text(Switches.NEITHER)

    async def failing_without(self, site: Site, failed: tuple[str, ...], runner: SuiteRunner) -> WithoutSwitches | NotYet:
        plain = await runner.run(site, Switches.NEITHER, failed)
        if not plain.completed:
            return NotYet(f'the re-run of its failures with neither switch on did not complete: {plain.why}')
        asked = frozenset(failed)
        return WithoutSwitches((plain.failing - plain.unrunnable) & asked, plain.unrunnable & asked)


Comparison = LaneBaseline | PlainRerun


def comparison_of(site: Site, head: str, lane: RunRecordStore, now: datetime) -> Comparison | NotYet:
    """How *site* learns what fails without the switches at *head*: a module re-runs its failures with
    neither on; a cost-class lane entry reads its own newest complete lane pass at *head*."""
    if isinstance(site, ModuleSite):
        return PlainRerun()
    return _entry_baseline(site.name, head, lane, now)


def _entry_baseline(name: str, head: str, lane: RunRecordStore, now: datetime) -> LaneBaseline | NotYet:
    detects = [
        lane_pass.detect for lane_pass in lane.passes_since(name, now - RECORD_RETENTION)
        if lane_pass.head == head and lane_pass.detect is not None
    ]
    if not detects:
        return NotYet(f'no lane pass of {name} at head {head} has a detect yet')
    detect = max(detects, key=lambda record: record.started_at)
    if not detect.session_complete or detect.ended_by != EndedBy.EXIT:
        return NotYet(
            f'the lane pass of {name} at head {head}, started {_iso(detect.started_at)}, did not complete '
            f'(ended by {detect.ended_by})',
        )
    return LaneBaseline(name, frozenset(failure.node for failure in detect.failures))


# --- measuring one site (A7.15 row 46) -------------------------------------------


@dataclass(frozen=True)
class Switches:
    """Which test-environment variables a run turns on; every run sets both explicitly."""

    on: frozenset[Variable]

    BOTH: ClassVar[Switches]
    NEITHER: ClassVar[Switches]

    @classmethod
    def alone(cls, variable: Variable) -> Switches:
        return cls(frozenset({variable}))

    @property
    def env(self) -> dict[str, str]:
        return {variable.env_name: '1' if variable in self.on else '0' for variable in Variable}


Switches.BOTH = Switches(frozenset(Variable))
Switches.NEITHER = Switches(frozenset())


@dataclass(frozen=True)
class SiteRun:
    """One run of a site: whether its session reached a verdict, the tests it named failing, why it did not
    complete, and the asked tests it could not run at all (the rest of a narrowed run still runs)."""

    completed: bool
    failing: frozenset[str]
    why: str = ''
    unrunnable: frozenset[str] = frozenset()


class SuiteRunner(Protocol):
    async def run(self, site: Site, switches: Switches, tests: tuple[str, ...] | None) -> SiteRun:
        """Run *site* with *switches*: whole when *tests* is None, else narrowed to *tests*."""
        ...


def _no_failures() -> dict[Variable, tuple[str, ...]]:
    return {variable: () for variable in Variable}


@dataclass(frozen=True)
class SiteOutcome:
    """What one site's measurement counts against each variable, the flakes it saw, the failures its comparison
    shows without the switches too, the failures a narrowed re-run could not run, what that comparison was when
    one was made, or why it is not yet measured."""

    failing: Mapping[Variable, tuple[str, ...]] = field(default_factory=_no_failures)
    flakes: tuple[str, ...] = ()
    not_yet: str | None = None
    failing_plain: tuple[str, ...] = ()
    unrunnable: tuple[str, ...] = ()
    compared_with: str = ''


async def measure_site(site: Site, comparison: Comparison | NotYet, runner: SuiteRunner) -> SiteOutcome:
    """Row 46 on one site: run it whole with both variables on, set apart what its comparison shows failing
    without them too, re-run the rest, and attribute what failed twice to the variable whose run alone
    reproduces it. Nothing is counted unreproduced (INV-3)."""
    if isinstance(comparison, NotYet):
        return SiteOutcome(not_yet=comparison.reason)
    whole = await runner.run(site, Switches.BOTH, None)
    if not whole.completed:
        return SiteOutcome(not_yet=f'its whole run with both switches on did not complete: {whole.why}')
    failed = tuple(sorted(whole.failing))
    if not failed:
        return SiteOutcome()
    without = await comparison.failing_without(site, failed, runner)
    if isinstance(without, NotYet):
        return SiteOutcome(not_yet=without.reason)
    unrunnable = tuple(test for test in failed if test in without.unrunnable)
    failing_plain = tuple(test for test in failed if test in without.failing and test not in without.unrunnable)
    candidates = tuple(test for test in failed if test not in without.failing | without.unrunnable)
    if not candidates:
        return SiteOutcome(failing_plain=failing_plain, unrunnable=unrunnable, compared_with=comparison.described)
    reproduced = await _reproduced(site, candidates, failing_plain, unrunnable, runner)
    return replace(reproduced, compared_with=comparison.described)


async def _reproduced(
    site: Site, candidates: tuple[str, ...], failing_plain: tuple[str, ...], unrunnable: tuple[str, ...],
    runner: SuiteRunner,
) -> SiteOutcome:
    """Re-run *candidates* with both variables on: what it cannot run is unrunnable, what passes is a flake,
    and what fails again is attributed."""
    rerun = await runner.run(site, Switches.BOTH, candidates)
    if not rerun.completed:
        return SiteOutcome(not_yet=f'the re-run of its new failures with both switches on did not complete: {rerun.why}')
    ran = tuple(test for test in candidates if test not in rerun.unrunnable)
    confirmed = tuple(test for test in ran if test in rerun.failing)
    flakes = tuple(test for test in ran if test not in rerun.failing)
    failing = await _attributed(site, confirmed, runner) if confirmed else _no_failures()
    return SiteOutcome(
        failing=failing,
        flakes=flakes,
        failing_plain=failing_plain,
        unrunnable=tuple(sorted({*unrunnable, *(test for test in candidates if test in rerun.unrunnable)})),
    )


async def _attributed(site: Site, confirmed: tuple[str, ...], runner: SuiteRunner) -> dict[Variable, tuple[str, ...]]:
    """Each variable's share of *confirmed*: what its alone-run named failing or could not clear; a test
    neither alone-run reproduces needs both, so it counts against both."""
    counted: dict[Variable, tuple[str, ...]] = {}
    for variable in Variable:
        alone = await runner.run(site, Switches.alone(variable), confirmed)
        counted[variable] = tuple(
            test for test in confirmed if not alone.completed or test in alone.failing | alone.unrunnable
        )
    by_neither = {test for test in confirmed if not any(test in tests for tests in counted.values())}
    return {
        variable: tuple(test for test in confirmed if test in tests or test in by_neither)
        for variable, tests in counted.items()
    }


# --- one census run ------------------------------------------------------------------


class Filer(Protocol):
    async def __call__(
        self, rows: Sequence[DefectRow], cap: int, since_last_filing_hours: float, run: FilingRun,
    ) -> Filed: ...


@dataclass(frozen=True)
class CensusInputs:
    """What one census reads: the tree it measures, its main checkout, the tree's config, and the records."""

    tree: Path
    main_checkout: Path
    config: OrchestratorConfig
    stores: CensusStores


class HostVerify(Protocol):
    async def __call__(self, host: VerifyRunnerConfig, sha: str, env: Mapping[str, str]) -> HostVerdict: ...


@dataclass(frozen=True)
class CensusSeams:
    """Where a census reaches a process, a server or the time: the suite runner, the provision, the filer, the
    head, the remote host verify, and the clock its host phase is budgeted on."""

    runner: SuiteRunner
    provision: Callable[[], Awaitable[bool]]
    filer: Filer
    head: Callable[[], str]
    hosts: HostVerify
    clock: Callable[[], float] = time.monotonic


async def run_census(inputs: CensusInputs, seams: CensusSeams, every_hours: float, now: datetime) -> int:
    """Take a census of *inputs*' tree when one is due, write its record, print what it found, and file
    what failed in this census and the one before; 0 unless it could not run."""
    try:
        newest = inputs.stores.census.newest()
    except CensusRecordUnreadable as exc:
        say(f'the census could not run: {exc}')
        return EXIT_ERROR
    if newest is not None and not is_due(newest, every_hours, now):
        say(
            f'the census is not due: the newest was taken {_iso(newest.dispatcher.taken_at)}; '
            f'next due {_iso(next_due(newest, every_hours))}',
        )
        return 0
    try:
        head = seams.head()
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        say(f'the census could not run: no head for {inputs.tree}: {exc}')
        return EXIT_ERROR
    sites = census_sites(inputs.config)
    if not any(isinstance(site, ModuleSite) for site in sites):
        say(f'the census could not run: no module under {inputs.tree} declares a test command')
        return EXIT_ERROR
    if not await seams.provision():
        return EXIT_ERROR
    holds_switch = (inputs.tree / WORKING_DIRECTORY_SWITCH_TEST).is_file()
    host_phase = _HostPhase(
        head=head, taken_at=now, holds_switch=holds_switch, verify=seams.hosts,
        clock=seams.clock, started=seams.clock(), budget_secs=host_start_budget(inputs.config),
    )
    outcomes, hosts = await asyncio.gather(
        _measured_sites(sites, head, inputs.stores.lane, seams.runner, now),
        host_phase.dispositions(newest, remote_hosts(inputs.config)),
    )
    result = _census_result(head, now, holds_switch, outcomes)
    record = CensusRecord(census_id_of(result), result, {name: host.result for name, host in hosts.items()})
    try:
        path = inputs.stores.census.write(record)
    except OSError as exc:
        say(f'the census could not write its record: {exc}')
        return EXIT_ERROR
    _report(result, path)
    _report_hosts(hosts)
    compared_with = {name: outcome.compared_with for name, outcome in outcomes.items() if outcome.compared_with}
    await _file(inputs, seams.filer, newest, record, sites, compared_with, now)
    return 0


async def _measured_sites(
    sites: Sequence[Site], head: str, lane: RunRecordStore, runner: SuiteRunner, now: datetime,
) -> dict[str, SiteOutcome]:
    return {site.name: await _measured(site, head, lane, runner, now) for site in sites}


async def _measured(site: Site, head: str, lane: RunRecordStore, runner: SuiteRunner, now: datetime) -> SiteOutcome:
    """*site*'s outcome; an exception from its measurement makes it "not yet", naming the exception,
    so one site's crash does not discard every other site's hours of measurement."""
    try:
        return await measure_site(site, comparison_of(site, head, lane, now), runner)
    except Exception as exc:
        say(f'{site.name}: its measurement raised {type(exc).__name__}: {exc}')
        return SiteOutcome(not_yet=f'its measurement raised {type(exc).__name__}: {exc}')


def remote_hosts(config: OrchestratorConfig) -> tuple[VerifyRunnerConfig, ...]:
    """The remote verify hosts the census verifies and the checks require: the enabled verify runners."""
    return tuple(config.enabled_verify_runners)


def host_result(verdict: HostVerdict, head: str, taken_at: datetime, holds_switch: bool) -> HostResult:
    """*verdict* as a host's census result. One verify with both switches on cannot tell them apart, so
    each failing test counts against both."""
    if isinstance(verdict, Unreached):
        return HostUnreached(head=head, taken_at=taken_at, cause=verdict.cause, reason=verdict.reason)
    return CensusResult(
        head=head,
        taken_at=taken_at,
        holds_working_directory_switch=holds_switch,
        failing={variable: verdict.failing for variable in Variable},
        not_yet=() if verdict.unsettled is None else ((GATE_SITE, verdict.unsettled),),
        flakes=tuple((GATE_SITE, test) for test in verdict.flakes),
    )


def host_start_budget(config: OrchestratorConfig) -> float:
    """How many seconds after its start the census's host phase may still start a host's verify."""
    return config.git.offline_lane_run_timeout_secs * HOST_START_SHARE


@dataclass(frozen=True)
class HostDisposition:
    """A roster host's result in this census and why it has it: *due* sent it to be verified, and is None when
    its newest result was carried forward."""

    result: HostResult
    due: HostDue | None


@dataclass(frozen=True)
class _HostPhase:
    """The census's remote hosts at one head: each due host verified, one at a time, while *budget_secs* on
    *clock* since *started* has not run out."""

    head: str
    taken_at: datetime
    holds_switch: bool
    verify: HostVerify
    clock: Callable[[], float]
    started: float
    budget_secs: float

    async def dispositions(
        self, previous: CensusRecord | None, roster: Sequence[VerifyRunnerConfig],
    ) -> dict[str, HostDisposition]:
        """Each roster host's disposition: its newest result carried when not due, else verified again."""
        dispositions: dict[str, HostDisposition] = {}
        for host in roster:
            before = None if previous is None else previous.hosts.get(host.name)
            due = host_due(before, self.taken_at, self.holds_switch)
            if before is not None and due is None:
                dispositions[host.name] = HostDisposition(before, None)
            else:
                verdict = await self._verdict(host)
                dispositions[host.name] = HostDisposition(
                    host_result(verdict, self.head, self.taken_at, self.holds_switch), due,
                )
        return dispositions

    async def _verdict(self, host: VerifyRunnerConfig) -> HostVerdict:
        """*host*'s verdict: out of time once the budget has run out, and unreached naming the exception when its
        verify raises, so one host's crash does not discard the dispatcher's measurement."""
        if self.clock() - self.started >= self.budget_secs:
            return Unreached(
                UnreachedCause.OUT_OF_TIME,
                f'the census starts no host verify more than {self.budget_secs:.0f}s after its host phase began',
            )
        try:
            return await self.verify(host, self.head, Switches.BOTH.env)
        except Exception as exc:
            return Unreached(UnreachedCause.CRASHED, f'{type(exc).__name__}: {exc}')


def _census_result(head: str, taken_at: datetime, holds_switch: bool, outcomes: Mapping[str, SiteOutcome]) -> CensusResult:
    return CensusResult(
        head=head,
        taken_at=taken_at,
        holds_working_directory_switch=holds_switch,
        failing={
            variable: {site: outcome.failing[variable] for site, outcome in outcomes.items() if outcome.failing[variable]}
            for variable in Variable
        },
        not_yet=tuple((site, outcome.not_yet) for site, outcome in outcomes.items() if outcome.not_yet is not None),
        flakes=tuple((site, test) for site, outcome in outcomes.items() for test in outcome.flakes),
        failing_plain=tuple((site, test) for site, outcome in outcomes.items() for test in outcome.failing_plain),
        unrunnable=tuple((site, test) for site, outcome in outcomes.items() for test in outcome.unrunnable),
    )


def _report(result: CensusResult, path: Path) -> None:
    say(f'census of head {result.head} taken {_iso(result.taken_at)}, recorded in {path}')
    for variable, sites in result.failing.items():
        for site, tests in sites.items():
            say(f'{site}: {len(tests)} tests fail only with {variable} on')
            for test in tests:
                say(f'  {test}')
    for site, reason in result.not_yet:
        say(f'{site}: not yet ({reason})')
    for site, test in result.flakes:
        say(f'{site}: flake, failed once with both switches on and passed its re-run: {test}')
    for site, test in result.failing_plain:
        say(f'{site}: fails without the switches too; counted against neither variable: {test}')
    for site, test in result.unrunnable:
        say(f'{site}: failed with both switches on and a re-run could not run it; both checks wait on it: {test}')


def _report_hosts(hosts: Mapping[str, HostDisposition]) -> None:
    """One line per host: carried from an earlier census, or why it was due and what its verify found."""
    for name, host in hosts.items():
        result = host.result
        if host.due is None:
            say(f'host {name}: carried from {_iso(result.taken_at)}: it is settled and not yet due again')
        elif isinstance(result, HostUnreached):
            say(f'host {name}: due because {host.due}; could not reach ({result.cause}): {result.reason}')
        else:
            failing = sorted({test for sites in result.failing.values() for tests in sites.values() for test in tests})
            say(f'host {name}: due because {host.due}; verified at head {result.head}: {_host_finding(result, failing)}')
            for test in failing:
                say(f'  {test}')


def _host_finding(result: CensusResult, failing: Sequence[str]) -> str:
    parts = [f'{len(failing)} tests fail with both switches on, counted against both'] if failing else []
    parts += [f'not settled: {reason}' for _, reason in result.not_yet]
    parts += [f'{len(result.flakes)} flakes passed their isolated re-run'] if result.flakes else []
    return '; '.join(parts) or 'settled, nothing fails with both switches on'


# --- filing: a test failing at one site in two censuses running (A7.20) -------------


@dataclass(frozen=True)
class Unfiled:
    site: str
    test: str
    why: str


def rows_to_file(
    previous: CensusRecord | None, current: CensusResult, tree: Path, sites: Sequence[Site],
    compared_with: Mapping[str, str],
) -> tuple[tuple[DefectRow, ...], tuple[Unfiled, ...]]:
    """One row per variable and test function among the tests failing at the same site under the same
    variable in *previous* and *current*, naming what *current* compared each site with (by site name);
    each test that cannot be written as an anchor is unfiled."""
    if previous is None:
        return (), ()
    by_name = {site.name: site for site in sites}
    grouped: dict[tuple[Variable, str], list[str]] = {}
    compared: dict[tuple[Variable, str], set[str]] = {}
    unfiled: list[Unfiled] = []
    for variable, failing in current.failing.items():
        for name, tests in failing.items():
            before = set(previous.dispatcher.failing[variable].get(name, ()))
            for test in (test for test in tests if test in before and name in by_name and name in compared_with):
                anchor = _anchor(tree, by_name[name], test)
                if isinstance(anchor, Unfiled):
                    unfiled.append(anchor)
                    continue
                grouped.setdefault((variable, anchor), []).append(test)
                compared.setdefault((variable, anchor), set()).add(compared_with[name])
    censuses = (previous.census_id, census_id_of(current))
    rows = tuple(
        _row(variable, anchor, tuple(sorted(tests)), tuple(sorted(compared[variable, anchor])), censuses)
        for (variable, anchor), tests in sorted(grouped.items())
    )
    return rows, tuple(unfiled)


def _env_text(switches: Switches) -> str:
    return ' and '.join(f'{name}={value}' for name, value in switches.env.items())


def _anchor(tree: Path, site: Site, test: str) -> str | Unfiled:
    """*test*'s function as a contract §2 anchor: repo-relative, parametrisation dropped, inner '::' written '.'."""
    if isinstance(site, ModuleSite):
        nodeid = qualified_test_id(tree, site.name, test)
        if nodeid is None:
            return Unfiled(site.name, test, f'it names no file under {tree}')
        path, _, member = nodeid.partition('::')
    else:
        relative, _, member = test.partition('::')
        path = posixpath.normpath(posixpath.join(site.entry.cwd, relative))
    function = member.partition('[')[0].replace('::', '.')
    anchor = f'{path}::{function}' if function else path
    try:
        CodeSite(anchor)
    except ValueError as exc:
        return Unfiled(site.name, test, str(exc))
    return anchor


def _row(
    variable: Variable, anchor: str, tests: tuple[str, ...], compared: tuple[str, ...], censuses: tuple[str, str],
) -> DefectRow:
    """One filed row, stating what the census measured: a failure with both variables on, counted against
    *variable*, that its site's comparison at the same head did not show."""
    return DefectRow(
        site=CodeSite(anchor),
        table=variable.table,
        tests=tests,
        seconds=0.0,
        statement=(
            f'{anchor} fails with {_env_text(Switches.BOTH)} (counted against {variable}) and did not fail in '
            f'{"; ".join(compared)} at the same head, in census {censuses[0]} and census {censuses[1]}. '
            f'Reproduce with both set (scripts/verify_cache_env_census.py).'
        ),
    )


async def _file(
    inputs: CensusInputs, filer: Filer, previous: CensusRecord | None, record: CensusRecord, sites: Sequence[Site],
    compared_with: Mapping[str, str], now: datetime,
) -> None:
    """File what failed in *previous* and *record* alike; every attempt runs, so open tickets resolve."""
    rows, unfiled = rows_to_file(previous, record.dispatcher, inputs.tree, sites, compared_with)
    for item in unfiled:
        say(f'{item.site}: not filed: {item.test}: {item.why}')
    run = FilingRun(inputs.main_checkout, Instrument.CENSUS, record.census_id, now, load_area_map(inputs.main_checkout))
    try:
        filed = await filer(rows, FILING_CAP, FILING_INTERVAL_HOURS, run)
    except (FilingInProgress, RunRecordUnreadable) as exc:
        say(f'filing skipped: {exc}')
        return
    counts = ', '.join(f'{state}: {count}' for state, count in filed.counts().items())
    say(f'filing of {len(rows)} rows: {counts}')
    if filed.lookup_failure is not None:
        say(f'the task server did not answer the key lookup: {filed.lookup_failure}')


# --- the real seams and the command line ------------------------------------------


@dataclass(frozen=True)
class RealSuiteRunner:
    """Runs a module as the audit runs it (with the switches in a config copy's verify_env), and a
    cost-class lane entry in its own cwd with only the gate PATH and the switches added."""

    tree: Path
    config: OrchestratorConfig
    log_dir: Path

    async def run(self, site: Site, switches: Switches, tests: tuple[str, ...] | None) -> SiteRun:
        if tests is not None and not tests:
            raise NothingToNarrowTo(site.name)
        log_dir = Path(tempfile.mkdtemp(prefix=f'{site.name.replace("/", "--")}-', dir=self.log_dir))
        if isinstance(site, ModuleSite):
            return await self._run_module(site.module, switches, tests, log_dir)
        return await self._run_entry(site.entry, switches, tests, log_dir)

    async def _run_module(
        self, mc: ModuleConfig, switches: Switches, tests: tuple[str, ...] | None, log_dir: Path,
    ) -> SiteRun:
        config = self.config.model_copy(update={'verify_env': {**self.config.verify_env, **switches.env}})
        if tests is None:
            return _site_run(await run_selected_modules(self.tree, config, AuditSelection((mc,)), log_dir))
        asked = {str(PytestNode(mc.prefix, test)): test for test in tests}
        selection = select_runs(self.tree, config, list(asked))
        unrunnable = frozenset(asked.get(item.node, item.node) for item in selection.unrunnable)
        if not selection.modules:
            return SiteRun(completed=True, failing=frozenset(), unrunnable=unrunnable)
        runs = await run_selected_modules(self.tree, config, selection, log_dir)
        return replace(_site_run(runs), unrunnable=unrunnable)

    async def _run_entry(
        self, entry: LaneCommand, switches: Switches, tests: tuple[str, ...] | None, log_dir: Path,
    ) -> SiteRun:
        cwd = await asyncio.to_thread(command_cwd, self.tree, entry)
        command = entry.command
        if tests is not None and _narrows_by_pytest_ids(entry, tests):
            command = serial_confirm_command(entry, tests, invocation_dir=cwd, junit_path=log_dir / 'confirm.junit.xml')
        path = {'PATH': gate_path(os.environ['PATH'])} if 'PATH' in os.environ else {}
        child = ModuleConfig(prefix=entry.name, test_command=command)
        timeout = self.config.git.offline_lane_run_timeout_secs
        site_run = _site_run([await run_module(cwd, child, {**path, **switches.env}, timeout, log_dir)])
        if tests is None or command != entry.command:
            return site_run
        return SiteRun(site_run.completed, site_run.failing & frozenset(tests), site_run.why)


def _narrows_by_pytest_ids(entry: LaneCommand, tests: Sequence[str]) -> bool:
    """Whether *entry* narrows to *tests* in the lane's pytest confirm form (offline_lane_confirm.py::_confirm_plan);
    any other entry runs whole, and its run is intersected with *tests*."""
    return narrowing(entry) is Narrowing.PYTEST and round_trip_failure(entry, tests) is None


class NothingToNarrowTo(ValueError):
    """A narrowed run asked of no test: select_runs would read an empty selection as every module."""

    def __init__(self, site: str) -> None:
        super().__init__(f'a narrowed run of {site} names no test')


def _site_run(runs: Sequence[ModuleRun]) -> SiteRun:
    """One site's runs as one SiteRun: complete only when each session reached a verdict (ModuleRun.completed)."""
    incomplete = [run for run in runs if not run.completed]
    why = '; '.join(
        f'{run.module} rc={run.returncode} ended={run.ended} log={run.log_path}'
        + (f': {run.output_tail[-1]}' if run.output_tail else '')
        for run in incomplete
    )
    return SiteRun(
        completed=bool(runs) and not incomplete,
        failing=frozenset(failure.node_id for run in runs for failure in run.failures),
        why=why if runs else 'nothing ran',
    )


@dataclass
class _LoggedRunner:
    """The real runner, given the census's log directory in the observation store at its first run,
    so a census that does not run leaves no directory behind."""

    tree: Path
    config: OrchestratorConfig
    store: ObservationStore
    started_at: datetime
    _runner: RealSuiteRunner | None = None

    async def run(self, site: Site, switches: Switches, tests: tuple[str, ...] | None) -> SiteRun:
        if self._runner is None:
            run_dir = await asyncio.to_thread(open_run_directory, self.store, self.started_at)
            self._runner = RealSuiteRunner(self.tree, self.config, run_dir.path)
        return await self._runner.run(site, switches, tests)


_DEFAULT_CONFIG = _repo_root.REPO_ROOT / PROJECT_CONFIG_FILENAME


def _parser() -> PredicateParser:
    parser = PredicateParser(
        prog='verify_cache_env_census.py',
        description='Take the test-environment census, or check what it found.',
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--every-hours', type=float, help='take a census when the newest is this many hours old')
    mode.add_argument(
        '--check', choices=[variable.value for variable in Variable], help='check one switch against the newest census',
    )
    parser.add_argument('--config', type=Path, default=_DEFAULT_CONFIG, help='the orchestrator config of the tree')
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        config = load_config(args.config)
        drop_runner_only_env(os.environ)
        tree = Path(config.project_root)
        main_checkout = main_checkout_of(tree)
    except (CheckoutRootError, OSError, ValueError) as exc:
        say(f'cannot resolve the config or the main checkout: {exc}')
        return EXIT_ERROR
    now = datetime.now(UTC)
    if args.check is not None:
        roster = [runner.name for runner in remote_hosts(config)]
        return run_check(CensusStore.of(main_checkout), Variable(args.check), now, roster)
    store = store_of(tree)
    if isinstance(store, StoreMissing):
        say(f'the census could not run: {store.reason}')
        return EXIT_ERROR
    seams = CensusSeams(
        runner=_LoggedRunner(tree, config, store, now),
        provision=functools.partial(provision, tree, config),
        filer=functools.partial(file_rows, config.fused_memory.url),
        head=functools.partial(checkout_head, tree),
        hosts=FirstUseHosts(config, main_checkout).verify,
    )
    inputs = CensusInputs(tree, main_checkout, config, CensusStores.of(main_checkout))
    return asyncio.run(run_census(inputs, seams, args.every_hours, now))


def say(line: str) -> None:
    """Print *line* as a comment with no node separator, so the lane's failure parse reads nothing from it (row 46)."""
    for part in line.splitlines() or ['']:
        print(f'# {unlinked(part)}', flush=True)


if __name__ == '__main__':
    sys.exit(main())
