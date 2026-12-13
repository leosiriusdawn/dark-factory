"""The observation store: one directory per audit run or observed pass, outside every tree, holding its logs
and a detect's or an observed pass's record (plans/verify-result-cache-prd-a7-per-test.md A7.0, A7.14)."""

from __future__ import annotations

import contextlib
import json
import os
import resource
import shutil
import subprocess
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import TypeVar

from shared.project_layout import CheckoutRootError, main_checkout_of, orchestrator_data_dir
from shared.safe_io import atomic_write_text

from orchestrator.deployed_sha import checkout_head
from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache.wire import typed_field, wire_fields

STORE_DIRNAME = 'verify-cache-observations'

#: How long a run directory is kept, by its own mtime: past the fourteen days of observed passes
#: the stage-1 capstone counts (plans/verify-result-cache-prd-a7-per-test.md A7.10), with room to re-check late.
RETENTION = timedelta(days=30)

RECORD_FORMAT = 2
_RECORD_NAME = 'pass.json'
_NOTES_NAME = 'store.log'
_STARTED_NAME = 'started.json'
_STARTED_FORMAT = 1
FALLBACK_PREFIX = 'df-verify-cache-audit-'
OBSERVED_PASS_PREFIX = 'observed-'

_FORMAT_1_KEYS = frozenset({'format', 'head', 'observed', 'started_at', 'modules'})
_RECORD_KEYS_BY_FORMAT = {1: _FORMAT_1_KEYS, RECORD_FORMAT: _FORMAT_1_KEYS | {'observation'}}
_MODULE_KEYS = frozenset({'module', 'cpu_user', 'cpu_system', 'ended', 'completed'})
_TEST_REF_KEYS = frozenset({'module', 'test'})
_NOT_RUN_KEYS = frozenset({'module', 'reason'})
_SECOND_RUN_KEYS = frozenset({'modules', 'not_run', 'left_observations'})
_FLAG_NAMES = ('failed_only_observed', 'failed_unobserved_too', 'rerun_without_verdict', 'no_longer_observed')
_OBSERVATION_KEYS = frozenset({'shim', 'not_run', 'left_observations', 'second', *_FLAG_NAMES})
_STARTED_KEYS = frozenset({'format', 'started_at'})

_E = TypeVar('_E', bound=StrEnum)


class Observed(StrEnum):
    YES = 'yes'
    NO = 'no'


@dataclass(frozen=True)
class CpuTimes:
    """User and system CPU seconds of this process's reaped descendants, so a run cut short by a kill is a lower bound."""

    user: float
    system: float

    @classmethod
    def of_reaped_children(cls) -> CpuTimes:
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        return cls(usage.ru_utime, usage.ru_stime)

    def since(self, earlier: CpuTimes) -> CpuTimes:
        return CpuTimes(self.user - earlier.user, self.system - earlier.system)


@dataclass(frozen=True)
class ModulePass:
    """One module's test leg in a pass: its CPU, how it ended, and whether its session reached a verdict."""

    module: str
    cpu: CpuTimes
    ended: EndedBy
    completed: bool

    def to_json(self) -> dict[str, object]:
        return {
            'module': self.module,
            'cpu_user': float(self.cpu.user),
            'cpu_system': float(self.cpu.system),
            'ended': self.ended.value,
            'completed': self.completed,
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> ModulePass:
        fields = wire_fields(payload, _MODULE_KEYS, where)
        cpu = CpuTimes(typed_field(fields, 'cpu_user', float, where), typed_field(fields, 'cpu_system', float, where))
        return cls(
            typed_field(fields, 'module', str, where),
            cpu,
            _member(EndedBy, fields, 'ended', where),
            typed_field(fields, 'completed', bool, where),
        )


@dataclass(frozen=True, order=True)
class TestRef:
    """One test of one audit module: the module's prefix and the test's pytest node id within it."""

    __test__ = False

    module: str
    test: str

    def to_json(self) -> dict[str, object]:
        return {'module': self.module, 'test': self.test}

    @classmethod
    def from_json(cls, payload: object, where: str) -> TestRef:
        fields = wire_fields(payload, _TEST_REF_KEYS, where)
        return cls(typed_field(fields, 'module', str, where), typed_field(fields, 'test', str, where))


class NotRunReason(StrEnum):
    """Why an observed pass did not run a module: its limit did not fit the budget, or the pass stopped."""

    BUDGET = 'budget'
    STOPPED = 'stopped'


@dataclass(frozen=True)
class ModuleNotRun:
    module: str
    reason: NotRunReason

    def to_json(self) -> dict[str, object]:
        return {'module': self.module, 'reason': self.reason.value}

    @classmethod
    def from_json(cls, payload: object, where: str) -> ModuleNotRun:
        fields = wire_fields(payload, _NOT_RUN_KEYS, where)
        return cls(typed_field(fields, 'module', str, where), _member(NotRunReason, fields, 'reason', where))


@dataclass(frozen=True)
class ShimBuilt:
    """The child-trace shim built for a pass, so its legs' children were traced."""

    path: Path


@dataclass(frozen=True)
class ShimNotBuilt:
    """Why no child-trace shim was built, so a pass's children went untraced."""

    reason: str


Shim = ShimBuilt | ShimNotBuilt


def _shim_json(shim: Shim) -> dict[str, object]:
    if isinstance(shim, ShimBuilt):
        return {'built': str(shim.path)}
    return {'not_built': shim.reason}


def _shim_from_json(payload: object, where: str) -> Shim:
    if isinstance(payload, dict) and set(payload) == {'built'}:
        return ShimBuilt(Path(typed_field(payload, 'built', str, where)))
    fields = wire_fields(payload, frozenset({'not_built'}), where)
    return ShimNotBuilt(typed_field(fields, 'not_built', str, where))


class PassRun(StrEnum):
    """Which of a pass's observed runs: the daily first, or the weekly second at the same head."""

    FIRST = 'first'
    SECOND = 'second'


@dataclass(frozen=True)
class SecondRun:
    """A pass's second observed run at the same head: its legs, the modules it did not run, and those that left observations."""

    modules: tuple[ModulePass, ...]
    not_run: tuple[ModuleNotRun, ...]
    left_observations: frozenset[str]

    def to_json(self) -> dict[str, object]:
        return {
            'modules': [module.to_json() for module in self.modules],
            'not_run': [module.to_json() for module in self.not_run],
            'left_observations': sorted(self.left_observations),
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> SecondRun:
        fields = wire_fields(payload, _SECOND_RUN_KEYS, where)
        return cls(
            _items(fields, 'modules', ModulePass.from_json, where),
            _items(fields, 'not_run', ModuleNotRun.from_json, where),
            _names(fields, 'left_observations', where),
        )


@dataclass(frozen=True)
class PassObservation:
    """What an observed pass adds to its record: the shim, the first run's modules not run and those that
    left observations, the re-run's flags on tests that failed under observation, and the weekly second run.
    """

    shim: Shim
    not_run: tuple[ModuleNotRun, ...]
    left_observations: frozenset[str]
    failed_only_observed: frozenset[TestRef]
    failed_unobserved_too: frozenset[TestRef]
    rerun_without_verdict: frozenset[TestRef]
    no_longer_observed: frozenset[TestRef]
    second: SecondRun | None

    def to_json(self) -> dict[str, object]:
        flags = {name: [ref.to_json() for ref in sorted(getattr(self, name))] for name in _FLAG_NAMES}
        return {
            'shim': _shim_json(self.shim),
            'not_run': [module.to_json() for module in self.not_run],
            'left_observations': sorted(self.left_observations),
            **flags,
            'second': None if self.second is None else self.second.to_json(),
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> PassObservation:
        fields = wire_fields(payload, _OBSERVATION_KEYS, where)
        flags = {name: frozenset(_items(fields, name, TestRef.from_json, where)) for name in _FLAG_NAMES}
        second = fields['second']
        return cls(
            shim=_shim_from_json(fields['shim'], f'{where}.shim'),
            not_run=_items(fields, 'not_run', ModuleNotRun.from_json, where),
            left_observations=_names(fields, 'left_observations', where),
            second=None if second is None else SecondRun.from_json(second, f'{where}.second'),
            **flags,
        )


@dataclass(frozen=True)
class PassRecord:
    """What one audit or observed pass ran: the head it ran at, whether it was observed, when it started, and each module's test leg.

    An observed pass, and only an observed one, carries its ``observation``; ``modules`` is its first run.
    """

    head: str
    observed: Observed
    started_at: datetime
    modules: tuple[ModulePass, ...]
    observation: PassObservation | None = None

    def __post_init__(self) -> None:
        if (self.observed is Observed.YES) != (self.observation is not None):
            present = 'None' if self.observation is None else 'present'
            raise ValueError(f'PassRecord.observed is {self.observed.value!r} but its observation is {present}')

    def to_json(self) -> dict[str, object]:
        return {
            'format': RECORD_FORMAT,
            'head': self.head,
            'observed': self.observed.value,
            'started_at': self.started_at.astimezone(UTC).isoformat(),
            'modules': [module.to_json() for module in self.modules],
            'observation': None if self.observation is None else self.observation.to_json(),
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> PassRecord:
        fields = wire_fields(payload, _record_keys(payload), where)
        found_format = typed_field(fields, 'format', int, where)
        if found_format not in _RECORD_KEYS_BY_FORMAT:
            raise ValueError(f'{where}.format is {found_format}; this reader reads formats {sorted(_RECORD_KEYS_BY_FORMAT)}')
        observation = fields.get('observation')
        return cls(
            typed_field(fields, 'head', str, where),
            _member(Observed, fields, 'observed', where),
            _aware_time(fields, 'started_at', where),
            _items(fields, 'modules', ModulePass.from_json, where),
            None if observation is None else PassObservation.from_json(observation, f'{where}.observation'),
        )


def _record_keys(payload: object) -> frozenset[str]:
    """The keys a record of *payload*'s declared format must have; the current format's when it declares none it knows."""
    found = payload.get('format') if isinstance(payload, dict) else None
    if isinstance(found, int) and not isinstance(found, bool) and found in _RECORD_KEYS_BY_FORMAT:
        return _RECORD_KEYS_BY_FORMAT[found]
    return _RECORD_KEYS_BY_FORMAT[RECORD_FORMAT]


_D = TypeVar('_D')


def _items(fields: Mapping[str, object], name: str, decode: Callable[[object, str], _D], where: str) -> tuple[_D, ...]:
    return tuple(decode(item, f'{where}.{name}[{index}]') for index, item in enumerate(typed_field(fields, name, list, where)))


def _names(fields: Mapping[str, object], name: str, where: str) -> frozenset[str]:
    items = typed_field(fields, name, list, where)
    for index, item in enumerate(items):
        if not isinstance(item, str):
            raise TypeError(f'{where}.{name}[{index}] must be str, got {type(item).__name__} {item!r}')
    return frozenset(items)


@dataclass(frozen=True)
class Usable:
    """An observed pass usable as a sample: *usable* of its *modules* completed and left observations, more than half."""

    usable: int
    modules: int


@dataclass(frozen=True)
class Unusable:
    """A pass not usable as an observed sample; ``missing`` gives one line per module that did not count, or why none could."""

    missing: tuple[str, ...]


def usability(record: PassRecord) -> Usable | Unusable:
    """The one definition of a usable observed pass: more than half of all the audit's modules, run or not,
    completed their first observed session and left observations.
    """
    observation = record.observation
    if observation is None:
        return Unusable(('not an observed pass',))
    uncounted = [
        reason for module in record.modules if (reason := _why_not_counted(module, observation.left_observations))
    ]
    not_run = [f'{module.module}: not run ({module.reason.value})' for module in observation.not_run]
    total = len(record.modules) + len(observation.not_run)
    if total == 0:
        return Unusable(('the pass knew no audit module',))
    usable = len(record.modules) - len(uncounted)
    if 2 * usable > total:
        return Usable(usable, total)
    return Unusable((*uncounted, *not_run))


def _why_not_counted(module: ModulePass, left_observations: Iterable[str]) -> str | None:
    if not module.completed:
        return f'{module.module}: did not complete (ended by {module.ended.value})'
    if module.module not in left_observations:
        return f'{module.module}: left no observations'
    return None


def observation_dir(run_dir: Path, run: PassRun, module: str) -> Path:
    """Where *module*'s observer writes during *run* of the pass in *run_dir*: one directory per run and module,
    since every module's pytest workers share names and the observer creates its files exclusively.
    """
    return run_dir / 'observations' / run.value / module.replace('/', '--')


def _member(kind: type[_E], fields: Mapping[str, object], name: str, where: str) -> _E:
    text = typed_field(fields, name, str, where)
    try:
        return kind(text)
    except ValueError:
        raise ValueError(f'{where}.{name} must be one of {[member.value for member in kind]}, got {text!r}') from None


def _aware_time(fields: Mapping[str, object], name: str, where: str) -> datetime:
    text = typed_field(fields, name, str, where)
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        raise ValueError(f'{where}.{name} is not an ISO 8601 time: {text!r}') from None
    if moment.tzinfo is None:
        raise ValueError(f'{where}.{name} carries no UTC offset: {text!r}')
    return moment


class MalformedPassRecord(ValueError):
    """A pass record file the store cannot read as a PassRecord; the message names the file and the field."""


def make_run_directory(parent: Path, started_at: datetime, prefix: str = '') -> Path:
    """A new, empty directory under *parent*, made if absent, for one run started at *started_at*.

    Its name is *prefix*, then the start, then a unique tail, so two runs never share one and a
    listing sorts by start; ``_prune`` keys on the same *prefix*.
    """
    parent.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f'{prefix}{started_at.astimezone(UTC):%Y%m%dT%H%M%SZ}-', dir=parent))


@dataclass(frozen=True)
class Pruned:
    """The run directories one prune removed, and each it could not remove with why; the parent itself when it could not be listed."""

    removed: tuple[Path, ...]
    failed: tuple[tuple[Path, str], ...]


def _prune(parent: Path, now: datetime, prefix: str = '') -> Pruned:
    """Remove each real sub-directory of *parent* whose name starts with *prefix* and that was last
    modified more than RETENTION before *now*, each on its own; one that cannot be removed is left and reported.
    """
    cutoff = (now - RETENTION).timestamp()
    try:
        candidates = [entry for entry in _sub_directories(parent) if entry.name.startswith(prefix)]
    except OSError as exc:
        return Pruned((), ((parent, _described(exc)),))
    removed: list[Path] = []
    failed: list[tuple[Path, str]] = []
    for entry in candidates:
        path = Path(entry.path)
        try:
            if entry.stat(follow_symlinks=False).st_mtime < cutoff:
                shutil.rmtree(path)
                removed.append(path)
        except OSError as exc:
            failed.append((path, _described(exc)))
    return Pruned(tuple(removed), tuple(failed))


def _sub_directories(parent: Path) -> list[os.DirEntry[str]]:
    """*parent*'s real sub-directories; none when *parent* does not exist yet."""
    if not parent.is_dir():
        return []
    with os.scandir(parent) as entries:
        return [entry for entry in entries if entry.is_dir(follow_symlinks=False)]


@dataclass(frozen=True)
class StoredPass:
    """One pass in the store: the run directory holding its record, and the record."""

    directory: Path
    record: PassRecord


@dataclass(frozen=True)
class ObservationStore:
    """The store's root: one sub-directory per audit run or observed pass, a detect's or an observed pass's holding its pass record."""

    root: Path

    def new_run_directory(self, started_at: datetime) -> Path:
        return make_run_directory(self.root, started_at)

    def write_record(self, run_dir: Path, record: PassRecord) -> None:
        atomic_write_text(run_dir / _RECORD_NAME, json.dumps(record.to_json(), indent=2) + '\n')

    def passes(self) -> tuple[StoredPass, ...]:
        """Every pass directory with its record, oldest pass first; a directory without one (a confirm's) is skipped."""
        directories = [Path(entry.path) for entry in _sub_directories(self.root)]
        found = [
            StoredPass(directory, _read_record(directory / _RECORD_NAME))
            for directory in directories
            if (directory / _RECORD_NAME).is_file()
        ]
        return tuple(sorted(found, key=lambda stored: stored.record.started_at))

    def records(self) -> tuple[PassRecord, ...]:
        """Every pass directory's record, oldest pass first; a directory without one (a confirm's) is skipped."""
        return tuple(stored.record for stored in self.passes())

    def prune(self, now: datetime) -> Pruned:
        """Remove every run directory last modified more than RETENTION before *now*, each on its own."""
        return _prune(self.root, now)

    def start_observed_pass(self, started_at: datetime) -> Path:
        """A new directory for an observed pass about to start its test legs, marked with its start."""
        run_dir = make_run_directory(self.root, started_at, OBSERVED_PASS_PREFIX)
        marker = {'format': _STARTED_FORMAT, 'started_at': started_at.astimezone(UTC).isoformat()}
        atomic_write_text(run_dir / _STARTED_NAME, json.dumps(marker) + '\n')
        return run_dir

    def observed_pass_starts(self) -> tuple[datetime, ...]:
        """When each observed pass in the store started its test legs, oldest first, whether or not it finished."""
        markers = [
            Path(entry.path) / _STARTED_NAME
            for entry in _sub_directories(self.root)
            if entry.name.startswith(OBSERVED_PASS_PREFIX)
        ]
        return tuple(sorted(_read_start(path) for path in markers if path.is_file()))


@dataclass(frozen=True)
class StoreMissing:
    """Why a tree has no observation store."""

    reason: str


def store_of(tree: Path) -> ObservationStore | StoreMissing:
    """The observation store in the data directory of *tree*'s main checkout, so it outlives a recycled lane tree."""
    try:
        checkout = main_checkout_of(tree)
    except CheckoutRootError as exc:
        return StoreMissing(f'no main checkout for {tree}: {exc}')
    return ObservationStore(orchestrator_data_dir(checkout) / STORE_DIRNAME)


def _read_record(path: Path) -> PassRecord:
    try:
        return PassRecord.from_json(json.loads(path.read_text(encoding='utf-8')), 'PassRecord')
    except (TypeError, ValueError) as exc:
        raise MalformedPassRecord(f'{path}: {exc}') from exc


def _read_start(path: Path) -> datetime:
    where = 'StartedPass'
    try:
        fields = wire_fields(json.loads(path.read_text(encoding='utf-8')), _STARTED_KEYS, where)
        found_format = typed_field(fields, 'format', int, where)
        if found_format != _STARTED_FORMAT:
            raise ValueError(f'{where}.format is {found_format}; this reader reads format {_STARTED_FORMAT}')
        return _aware_time(fields, 'started_at', where)
    except (TypeError, ValueError) as exc:
        raise MalformedPassRecord(f'{path}: {exc}') from exc


@dataclass(frozen=True)
class RunDirectory:
    """Where one audit run's logs go; ``store`` is None when the run fell back outside the store.

    Its store.log is the only place a store problem is told (I20): the lane reads the audit's
    stdout and stderr as its report, so nothing here prints or logs.
    """

    path: Path
    started_at: datetime
    store: ObservationStore | None

    def note(self, problem: str) -> None:
        """Append *problem* to this run's store.log; the last resort, so a failure to write it is dropped."""
        with contextlib.suppress(OSError), (self.path / _NOTES_NAME).open('a', encoding='utf-8') as notes:
            notes.write(f'{problem}\n')

    def record_pass(self, tree: Path, observed: Observed, modules: Sequence[ModulePass]) -> None:
        """Write this run's pass record for *tree*'s head into its directory, or note why it could not."""
        if self.store is None:
            self.note('no pass record written: this run has no observation store')
            return
        try:
            record = PassRecord(checkout_head(tree), observed, self.started_at, tuple(modules))
            self.store.write_record(self.path, record)
        except (OSError, subprocess.CalledProcessError) as exc:
            self.note(f'no pass record written for {tree}: {_described(exc)}')


def open_run_directory(store: ObservationStore | StoreMissing, started_at: datetime) -> RunDirectory:
    """A new directory for one audit run's logs: in *store*, once pruned, or under the system temp dir
    when the store is missing or unusable, so the logs never land in a tree.

    The fallback directories are pruned on the store's RETENTION too, so a store that stays
    broken does not fill the temp dir. Each problem is noted in the directory's store.log and
    none raises; only a failure to make the fallback directory itself does.
    """
    if isinstance(store, StoreMissing):
        return _fallback(started_at, (store.reason,))
    problems = _pruning_problems(store.prune(started_at))
    try:
        path = store.new_run_directory(started_at)
    except OSError as exc:
        return _fallback(started_at, (*problems, f'store {store.root} unusable: {_described(exc)}'))
    return _noted(RunDirectory(path, started_at, store), problems)


def _pruning_problems(pruned: Pruned) -> tuple[str, ...]:
    return tuple(f'could not prune {path}: {why}' for path, why in pruned.failed)


def _fallback(started_at: datetime, problems: Sequence[str]) -> RunDirectory:
    temp = Path(tempfile.gettempdir())
    pruning = _pruning_problems(_prune(temp, started_at, FALLBACK_PREFIX))
    path = make_run_directory(temp, started_at, FALLBACK_PREFIX)
    return _noted(RunDirectory(path, started_at, None), (*problems, *pruning))


def _noted(run: RunDirectory, problems: Sequence[str]) -> RunDirectory:
    for problem in problems:
        run.note(problem)
    return run


def _described(exc: OSError | subprocess.CalledProcessError) -> str:
    text = f'{type(exc).__name__}: {exc}'
    if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
        return f'{text} {str(exc.stderr).strip()}'
    return text
