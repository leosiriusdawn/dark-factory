"""The observation store: one directory per audit run, outside every tree, holding its logs and a detect's pass record (plans/verify-result-cache-prd-a7-per-test.md A7.0, A7.14)."""

from __future__ import annotations

import json
import os
import resource
import shutil
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import TypeVar

from shared.project_layout import CheckoutRootError, main_checkout_of, orchestrator_data_dir
from shared.safe_io import atomic_write_text

from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache.wire import typed_field, wire_fields

STORE_DIRNAME = 'verify-cache-observations'

#: How long a run directory is kept, by its own mtime: past the fourteen days of observed passes
#: the stage-1 capstone counts (plans/verify-result-cache-prd-a7-per-test.md A7.10), with room to re-check late.
RETENTION = timedelta(days=30)

RECORD_FORMAT = 1
_RECORD_NAME = 'pass.json'

_RECORD_KEYS = frozenset({'format', 'head', 'observed', 'started_at', 'modules'})
_MODULE_KEYS = frozenset({'module', 'cpu_user', 'cpu_system', 'ended', 'completed'})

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


@dataclass(frozen=True)
class PassRecord:
    """What one audit pass ran: the head it audited, whether it was observed, when it started, and each module's test leg."""

    head: str
    observed: Observed
    started_at: datetime
    modules: tuple[ModulePass, ...]

    def to_json(self) -> dict[str, object]:
        return {
            'format': RECORD_FORMAT,
            'head': self.head,
            'observed': self.observed.value,
            'started_at': self.started_at.astimezone(UTC).isoformat(),
            'modules': [module.to_json() for module in self.modules],
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> PassRecord:
        fields = wire_fields(payload, _RECORD_KEYS, where)
        found_format = typed_field(fields, 'format', int, where)
        if found_format != RECORD_FORMAT:
            raise ValueError(f'{where}.format is {found_format}; this reader reads format {RECORD_FORMAT}')
        modules = typed_field(fields, 'modules', list, where)
        return cls(
            typed_field(fields, 'head', str, where),
            _member(Observed, fields, 'observed', where),
            _aware_time(fields, 'started_at', where),
            tuple(ModulePass.from_json(module, f'{where}.modules[{index}]') for index, module in enumerate(modules)),
        )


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


def _stamp(started_at: datetime) -> str:
    """*started_at* as the leading part of a run directory's name, so a listing sorts by start."""
    return f'{started_at.astimezone(UTC):%Y%m%dT%H%M%SZ}-'


@dataclass(frozen=True)
class Pruned:
    """The run directories one prune removed, and each it could not remove with why."""

    removed: tuple[Path, ...]
    failed: tuple[tuple[Path, str], ...]


@dataclass(frozen=True)
class ObservationStore:
    """The store's root: one sub-directory per audit run, a detect's holding its pass record."""

    root: Path

    def new_pass_directory(self, started_at: datetime) -> Path:
        self.root.mkdir(parents=True, exist_ok=True)
        return Path(tempfile.mkdtemp(prefix=_stamp(started_at), dir=self.root))

    def write_record(self, pass_dir: Path, record: PassRecord) -> None:
        atomic_write_text(pass_dir / _RECORD_NAME, json.dumps(record.to_json(), indent=2) + '\n')

    def records(self) -> tuple[PassRecord, ...]:
        """Every pass directory's record, oldest pass first; a directory without one (a confirm's) is skipped."""
        paths = [Path(entry.path) / _RECORD_NAME for entry in self._run_directories()]
        found = [_read_record(path) for path in paths if path.is_file()]
        return tuple(sorted(found, key=lambda record: record.started_at))

    def prune(self, now: datetime) -> Pruned:
        """Remove every run directory last modified more than RETENTION before *now*, each on its own.

        A directory that cannot be removed is left and reported; a failure to list the root raises OSError.
        """
        cutoff = (now - RETENTION).timestamp()
        removed: list[Path] = []
        failed: list[tuple[Path, str]] = []
        for entry in self._run_directories():
            path = Path(entry.path)
            try:
                if entry.stat(follow_symlinks=False).st_mtime < cutoff:
                    shutil.rmtree(path)
                    removed.append(path)
            except OSError as exc:
                failed.append((path, f'{type(exc).__name__}: {exc}'))
        return Pruned(tuple(removed), tuple(failed))

    def _run_directories(self) -> list[os.DirEntry[str]]:
        """The root's real sub-directories; none when the root does not exist yet."""
        if not self.root.is_dir():
            return []
        with os.scandir(self.root) as entries:
            return [entry for entry in entries if entry.is_dir(follow_symlinks=False)]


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
