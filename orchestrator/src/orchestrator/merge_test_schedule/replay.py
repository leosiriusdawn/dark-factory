"""The subset replay: a log-mode move's selection replayed on its own commit, its record and the record's public reader.

See plans/rotating-merge-test-schedule-prd.md section 6.4 and scenario 17.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from shared.project_layout import orchestrator_data_dir
from shared.safe_io import atomic_write_text

from orchestrator.merge_test_schedule.model import require_aware
from orchestrator.verify_cache.observation_store import (
    MalformedPassRecord,
    ModulePass,
    ObservationStore,
    PlainPass,
    StoreMissing,
)
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields

#: The offline-lane entry name, as verify_cache/audit_run.py::AUDIT_COMMAND names the audit's; it prefixes
#: every line the command prints that names no test.
REPLAY_COMMAND = 'merge-schedule-replay'

REPLAYS_DIRNAME = 'merge-schedule-replays'
RECORD_FORMAT = 1

#: How many failing test ids one record keeps; the rest are counted in ``failing_overflow``.
FAILING_CAP = 50

_TIMING_KEYS = frozenset({'module', 'wall_seconds', 'cpu_seconds', 'completed', 'collected_nothing', 'excluded'})
_BASELINE_KEYS = frozenset({'head', 'started_at', 'wall_seconds', 'cpu_seconds', 'apart_seconds'})
_RECORD_KEYS = frozenset({
    'format', 'run_key', 'tip_commit', 'moved_at', 'started_at', 'host', 'modules', 'left_out', 'applied',
    'trimmed', 'wall_seconds', 'cpu_seconds', 'baseline', 'no_baseline', 'merge_verify_wall_seconds', 'failing',
    'failing_overflow',
})


@dataclass(frozen=True)
class ModuleTiming:
    """One replayed module's test leg: its wall and CPU seconds, how it ended, and the files it left out."""

    module: str
    wall_seconds: float
    cpu_seconds: float
    completed: bool
    collected_nothing: bool
    excluded: tuple[str, ...]

    def to_json(self) -> dict[str, object]:
        return {
            'module': self.module,
            'wall_seconds': float(self.wall_seconds),
            'cpu_seconds': float(self.cpu_seconds),
            'completed': self.completed,
            'collected_nothing': self.collected_nothing,
            'excluded': list(self.excluded),
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> ModuleTiming:
        fields = wire_fields(payload, _TIMING_KEYS, where)
        return cls(
            module=typed_field(fields, 'module', str, where),
            wall_seconds=typed_field(fields, 'wall_seconds', float, where),
            cpu_seconds=typed_field(fields, 'cpu_seconds', float, where),
            completed=typed_field(fields, 'completed', bool, where),
            collected_nothing=typed_field(fields, 'collected_nothing', bool, where),
            excluded=_strings(fields, 'excluded', where),
        )


@dataclass(frozen=True)
class Baseline:
    """The nearest usable plain pass, summed over the replayed modules, and how far its start was from the replay's."""

    head: str
    started_at: datetime
    wall_seconds: float
    cpu_seconds: float
    apart_seconds: float

    def __post_init__(self) -> None:
        require_aware('Baseline.started_at', self.started_at)

    def to_json(self) -> dict[str, object]:
        return {
            'head': self.head,
            'started_at': self.started_at.astimezone(UTC).isoformat(),
            'wall_seconds': float(self.wall_seconds),
            'cpu_seconds': float(self.cpu_seconds),
            'apart_seconds': float(self.apart_seconds),
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> Baseline:
        fields = wire_fields(payload, _BASELINE_KEYS, where)
        return cls(
            head=typed_field(fields, 'head', str, where),
            started_at=_aware_time(fields, 'started_at', where),
            wall_seconds=typed_field(fields, 'wall_seconds', float, where),
            cpu_seconds=typed_field(fields, 'cpu_seconds', float, where),
            apart_seconds=typed_field(fields, 'apart_seconds', float, where),
        )


@dataclass(frozen=True)
class NoBaseline:
    reason: str


@dataclass(frozen=True)
class ReplayRecord:
    """One subset replay: the move it replayed, what it left out, its timings beside the baseline's and the
    merge verify's own, and the ids that failed."""

    run_key: str
    tip_commit: str
    moved_at: datetime
    started_at: datetime
    host: str
    modules: tuple[ModuleTiming, ...]
    left_out: int
    applied: int
    trimmed: int
    wall_seconds: float
    cpu_seconds: float
    baseline: Baseline | None
    no_baseline: str | None
    merge_verify_wall_seconds: float | None
    failing: tuple[str, ...]
    failing_overflow: int

    def __post_init__(self) -> None:
        require_aware('ReplayRecord.moved_at', self.moved_at)
        require_aware('ReplayRecord.started_at', self.started_at)

    def to_json(self) -> dict[str, object]:
        return {
            'format': RECORD_FORMAT,
            'run_key': self.run_key,
            'tip_commit': self.tip_commit,
            'moved_at': self.moved_at.astimezone(UTC).isoformat(),
            'started_at': self.started_at.astimezone(UTC).isoformat(),
            'host': self.host,
            'modules': [module.to_json() for module in self.modules],
            'left_out': self.left_out,
            'applied': self.applied,
            'trimmed': self.trimmed,
            'wall_seconds': float(self.wall_seconds),
            'cpu_seconds': float(self.cpu_seconds),
            'baseline': None if self.baseline is None else self.baseline.to_json(),
            'no_baseline': self.no_baseline,
            'merge_verify_wall_seconds': _optional_float(self.merge_verify_wall_seconds),
            'failing': list(self.failing),
            'failing_overflow': self.failing_overflow,
        }

    @classmethod
    def from_json(cls, payload: object, where: str) -> ReplayRecord:
        fields = wire_fields(payload, _RECORD_KEYS, where)
        found_format = typed_field(fields, 'format', int, where)
        if found_format != RECORD_FORMAT:
            raise ValueError(f'{where}.format is {found_format}; this reader reads format {RECORD_FORMAT}')
        baseline = fields['baseline']
        return cls(
            run_key=typed_field(fields, 'run_key', str, where),
            tip_commit=typed_field(fields, 'tip_commit', str, where),
            moved_at=_aware_time(fields, 'moved_at', where),
            started_at=_aware_time(fields, 'started_at', where),
            host=typed_field(fields, 'host', str, where),
            modules=tuple(
                ModuleTiming.from_json(item, f'{where}.modules[{index}]')
                for index, item in enumerate(typed_field(fields, 'modules', list, where))
            ),
            left_out=typed_field(fields, 'left_out', int, where),
            applied=typed_field(fields, 'applied', int, where),
            trimmed=typed_field(fields, 'trimmed', int, where),
            wall_seconds=typed_field(fields, 'wall_seconds', float, where),
            cpu_seconds=typed_field(fields, 'cpu_seconds', float, where),
            baseline=None if baseline is None else Baseline.from_json(baseline, f'{where}.baseline'),
            no_baseline=optional_field(fields, 'no_baseline', str, where),
            merge_verify_wall_seconds=optional_field(fields, 'merge_verify_wall_seconds', float, where),
            failing=_strings(fields, 'failing', where),
            failing_overflow=typed_field(fields, 'failing_overflow', int, where),
        )


class MalformedReplayRecord(ValueError):
    """A replay record file that does not read as a ReplayRecord; the message names the file and the field."""


def replays_dir(main_checkout: Path) -> Path:
    """Where the main checkout keeps replay records: beside the offline lane's data, not inside it."""
    return orchestrator_data_dir(main_checkout) / REPLAYS_DIRNAME


def write_replay_record(main_checkout: Path, record: ReplayRecord) -> Path:
    """Write *record* under ``replays_dir(main_checkout)``, named by its start and run key; returns the file."""
    path = replays_dir(main_checkout) / f'{record.started_at.astimezone(UTC):%Y%m%dT%H%M%SZ}-{record.run_key[:12]}.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(path, json.dumps(record.to_json(), indent=2) + '\n')
    return path


def replay_records(main_checkout: Path) -> tuple[ReplayRecord, ...]:
    """Every replay record of *main_checkout*, oldest first: the one reader of the records (leaf A5 reads them here).

    Raises MalformedReplayRecord, naming the file, when any record does not read.
    """
    directory = replays_dir(main_checkout)
    if not directory.is_dir():
        return ()
    records = [_read_record(path) for path in sorted(directory.glob('*.json')) if path.is_file()]
    return tuple(sorted(records, key=lambda record: record.started_at))


def baseline_for(store: ObservationStore | StoreMissing, modules: Sequence[str], at: datetime) -> Baseline | NoBaseline:
    """The plain pass of task 13736 nearest *at*, summed over *modules*, or why there is none to compare against."""
    if isinstance(store, StoreMissing):
        return NoBaseline(f'no observation store: {store.reason}')
    try:
        plain = store.nearest_plain_pass(at)
    except (MalformedPassRecord, OSError) as exc:
        return NoBaseline(f'the observation store does not read: {exc}')
    if plain is None:
        return NoBaseline(f'no usable plain pass in {store.root} yet')
    return _summed(plain, modules, at)


def _summed(plain: PlainPass, modules: Sequence[str], at: datetime) -> Baseline | NoBaseline:
    by_module = {module.module: module for module in plain.modules}
    untimed = [why for name in dict.fromkeys(modules) if (why := _why_untimed(name, by_module.get(name)))]
    if untimed:
        return NoBaseline(f'the plain pass started {plain.started_at.isoformat()} cannot time {"; ".join(untimed)}')
    timed = [by_module[name] for name in dict.fromkeys(modules)]
    return Baseline(
        head=plain.head,
        started_at=plain.started_at,
        wall_seconds=sum(module.wall_seconds or 0.0 for module in timed),
        cpu_seconds=sum(module.cpu.user + module.cpu.system for module in timed),
        apart_seconds=abs((at - plain.started_at).total_seconds()),
    )


def _why_untimed(name: str, module: ModulePass | None) -> str | None:
    if module is None:
        return f'{name}: not in that pass'
    if not module.completed:
        return f'{name}: did not complete there (ended by {module.ended.value})'
    if module.wall_seconds is None:
        return f'{name}: its wall seconds were not measured'
    return None


def _read_record(path: Path) -> ReplayRecord:
    try:
        return ReplayRecord.from_json(json.loads(path.read_text(encoding='utf-8')), 'ReplayRecord')
    except (TypeError, ValueError) as exc:
        raise MalformedReplayRecord(f'{path}: {exc}') from exc


def _aware_time(fields: Mapping[str, object], name: str, where: str) -> datetime:
    text = typed_field(fields, name, str, where)
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        raise ValueError(f'{where}.{name} is not an ISO 8601 time: {text!r}') from None
    if moment.utcoffset() is None:
        raise ValueError(f'{where}.{name} carries no UTC offset: {text!r}')
    return moment


def _strings(fields: Mapping[str, object], name: str, where: str) -> tuple[str, ...]:
    items = typed_field(fields, name, list, where)
    if not all(isinstance(item, str) for item in items):
        raise TypeError(f'{where}.{name} must be a list of strings, got {items!r}')
    return tuple(items)


def _optional_float(value: float | None) -> float | None:
    return None if value is None else float(value)
