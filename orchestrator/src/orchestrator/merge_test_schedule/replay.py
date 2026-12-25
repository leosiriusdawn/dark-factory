"""The subset replay: a log-mode move's selection replayed on its own commit, its record and the record's public reader.

See plans/rotating-merge-test-schedule-prd.md section 6.4 and scenario 17.
"""

from __future__ import annotations

import json
import socket
import sqlite3
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeAlias

from shared.lane_probe import NO_VERDICT_EXIT_STATUS
from shared.project_layout import (
    CheckoutRootError,
    main_checkout_of,
    orchestrator_data_dir,
    runs_db,
)
from shared.safe_io import atomic_write_text

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import EphemeralWorktreeError, GitOps, WorktreeKind
from orchestrator.merge_test_schedule import replay_run
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import Mode, require_aware
from orchestrator.merge_test_schedule.plan import (
    ScheduleUnavailable,
    enumerate_test_files,
    excluded_from_bits,
)
from orchestrator.merge_test_schedule.replay_run import NotReplayable, ReplayedLeg, ScheduledLeg
from orchestrator.merge_test_schedule.state import (
    MainMove,
    ScheduleStore,
    effective_mode,
    read_mode_state,
    read_model_fit,
    read_newest_moves,
    schedule_db_path,
)
from orchestrator.verify_cache import audit_run
from orchestrator.verify_cache.audit_nodes import PytestNode
from orchestrator.verify_cache.observation_store import (
    MalformedPassRecord,
    ModulePass,
    ObservationStore,
    PlainPass,
    StoreMissing,
    open_run_directory,
    store_of,
)
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields
from orchestrator.verify_exclusion import LeftOutFiles

#: The offline-lane entry name, as verify_cache/audit_run.py::AUDIT_COMMAND names the audit's; it prefixes
#: every line the command prints that names no test.
REPLAY_COMMAND = 'merge-schedule-replay'

REPLAYS_DIRNAME = 'merge-schedule-replays'
LOGS_DIRNAME = 'logs'
RECORD_FORMAT = 1

#: How many failing test ids one record keeps; the rest are counted in ``failing_overflow``.
FAILING_CAP = 50

#: How many of main's newest moves the replay looks through for one to replay.
MOVE_SCAN = 50

#: How long before the oldest scanned move the one read of merge_verify rows reaches back: a move's verdict
#: is matched by commit and run key, so the window only bounds the read.
VERDICT_WINDOW = timedelta(days=1)

EXIT_OK = 0
#: A replay that ran red, or could not run at all; only the first names a test.
EXIT_FAILED = 1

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
    """One subset replay: the move it replayed, what it left out, its timings beside the baseline's (or why
    there is none: exactly one of ``baseline`` and ``no_baseline`` is set) and the merge verify's own, and
    the ids that failed."""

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
        if (self.baseline is None) == (self.no_baseline is None):
            raise ValueError(
                'ReplayRecord carries exactly one of baseline and no_baseline, got '
                f'baseline={self.baseline!r} and no_baseline={self.no_baseline!r}',
            )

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


def replay_logs_dir(main_checkout: Path) -> Path:
    """Where each replay and confirm keeps its module logs, one run directory each, pruned by age."""
    return replays_dir(main_checkout) / LOGS_DIRNAME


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


# The command: `orchestrator merge-test-schedule replay`, the offline lane's merge-schedule-replay entry.
# Every line it prints that is not a failure line goes through `say`, a '# ' comment naming no test,
# so the lane's failure parse (verify.py::parse_pytest_failures) reads only the replay's real failures.


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class _DidNotRun:
    """The replay chose not to run a leg: a gate, the daily cap, no replayable move, or no replayable plan."""

    why: str

    def report(self, exit_status: int) -> int:
        """Say why it did not run; *exit_status* is the caller's did-not-run status."""
        say(f'{REPLAY_COMMAND}: did not run: {self.why}')
        return exit_status


@dataclass(frozen=True)
class _CouldNotRun:
    """The replay could not run a leg: something it reads or makes failed."""

    why: str

    def report(self) -> int:
        """Say why it could not run; EXIT_FAILED, naming no test."""
        say(f'{REPLAY_COMMAND}: could not run: {self.why}')
        return EXIT_FAILED


_Stop: TypeAlias = _DidNotRun | _CouldNotRun
"""Why the replay ends before it runs a leg."""


def _stopped(stop: _Stop, did_not_run: int) -> int:
    """Report *stop*: EXIT_FAILED when it could not run, else *did_not_run*."""
    return stop.report(did_not_run) if isinstance(stop, _DidNotRun) else stop.report()


@dataclass(frozen=True)
class _Landing:
    """A log-mode move that carries a selection, its optional fields narrowed (record_move writes the digest
    and the bits together)."""

    move: MainMove
    run_key: str
    enumeration_digest: str
    excluded_bits: str


def _landing_of(move: MainMove) -> _Landing | None:
    """*move* as a log-mode landing with a selection; None for a direct-commit advance, a landing with no
    selection, or a move in another mode."""
    if move.mode is not Mode.LOG or move.run_key is None:
        return None
    if move.enumeration_digest is None or move.excluded_bits is None:
        return None
    return _Landing(move, move.run_key, move.enumeration_digest, move.excluded_bits)


@dataclass(frozen=True)
class _Row:
    """The landing the replay replays: its commit, run key and move time, what it left out of which
    enumeration, and its own verdict's wall time."""

    tip: str
    run_key: str
    moved_at: datetime
    enumeration: tuple[str, ...]
    left_out: LeftOutFiles
    merge_verify_wall_seconds: float | None


async def run_replay(
    config: OrchestratorConfig,
    nodes: Sequence[str] = (),
    *,
    clock: Callable[[], datetime] = _utc_now,
    lane_reads_no_verdict: bool = False,
) -> int:
    """Replay the newest replayable log-mode move's selection on that move's own commit, its left-out files
    really out, and record its timings beside the nearest plain pass's; returns the exit status.

    Plans nothing, writes no coverage and advances no cursor. Exits 1 when a leg failed or it could not
    run, and 0 when every replayed leg passed or collected nothing and at least one ran a test. When it did
    not run (the mode is not log, the day's replay_runs_per_day are spent, no move qualifies, the move's bits
    do not decode, the config is not replayable) or no leg ran a test, it exits the offline lane's
    no-verdict status (``shared/src/shared/lane_probe.py::NO_VERDICT_EXIT_STATUS``) when
    *lane_reads_no_verdict*, so a capped or gated lane detect never clears a held red, and 0 otherwise.
    Given *nodes* (the lane's confirm appends the ids it prints), it runs only those tests on the commit
    the newest replay record replayed, the detect's own, so a landing since then does not move it; it
    writes no record, is not counted against the daily cap, and exits 0 when it did not run, because the
    lane's confirm reads an exit 0 that printed no summary as inconclusive
    (``orchestrator/src/orchestrator/offline_lane_confirm.py::inconclusive_reason``).
    """
    did_not_run = NO_VERDICT_EXIT_STATUS if lane_reads_no_verdict and not nodes else EXIT_OK
    started_at = clock()
    main = _main_checkout(config)
    if isinstance(main, _CouldNotRun):
        return main.report()
    store = ScheduleStore(schedule_db_path(main))
    stop = await _mode_gate(config, store)
    if stop is not None:
        return _stopped(stop, did_not_run)
    if nodes:
        return await _confirm_on_replayed(config, main, nodes, started_at, clock)
    row = await _counted_row(config, main, store, started_at)
    if isinstance(row, _Stop):
        return _stopped(row, did_not_run)
    return await _replay_row(config, main, row, started_at, clock, did_not_run)


def _main_checkout(config: OrchestratorConfig) -> Path | _CouldNotRun:
    try:
        return main_checkout_of(Path(config.project_root))
    except CheckoutRootError as exc:
        return _CouldNotRun(f'no main checkout for {config.project_root}: {exc}')


async def _mode_gate(config: OrchestratorConfig, store: ScheduleStore) -> _Stop | None:
    state = await read_mode_state(store)
    if isinstance(state, ScheduleUnavailable):
        return _CouldNotRun(f'the schedule mode state does not read: {state.detail}')
    configured = config.merge_test_schedule.mode
    mode = effective_mode(configured, state)
    if mode is not Mode.LOG:
        return _DidNotRun(f'the effective mode is {mode.value} (configured {configured.value}); a replay runs only in log')
    return None


async def _counted_row(config: OrchestratorConfig, main: Path, store: ScheduleStore, now: datetime) -> _Row | _Stop:
    """The row to replay once the daily cap passes."""
    stop = _cap_gate(config, main, now)
    if stop is not None:
        return stop
    return await _chosen_row(config, main, store)


def _cap_gate(config: OrchestratorConfig, main: Path, now: datetime) -> _Stop | None:
    cap = config.merge_test_schedule.replay_runs_per_day
    try:
        records = replay_records(main)
    except MalformedReplayRecord as exc:
        return _CouldNotRun(f'a replay record does not read: {exc}')
    day = now.astimezone(UTC).date()
    ran = sum(1 for record in records if record.started_at.astimezone(UTC).date() == day)
    if ran >= cap:
        return _DidNotRun(f'{ran} replays already ran on {day.isoformat()} (UTC) and replay_runs_per_day is {cap}')
    return None


def _replayed_tip(main: Path) -> str | _CouldNotRun:
    """The commit the newest replay record replayed: the detect's, whose printed ids a confirm re-runs."""
    try:
        records = replay_records(main)
    except MalformedReplayRecord as exc:
        return _CouldNotRun(f'a replay record does not read: {exc}')
    if not records:
        return _CouldNotRun('no replay record names the commit to confirm on')
    return records[-1].tip_commit


async def _chosen_row(config: OrchestratorConfig, main: Path, store: ScheduleStore) -> _Row | _Stop:
    """The newest of the newest MOVE_SCAN moves that is a log-mode landing with a selection and whose run key
    is the passed verdict of its own commit, decoded against that commit's enumeration."""
    moves = await read_newest_moves(store, MOVE_SCAN)
    if isinstance(moves, ScheduleUnavailable):
        return _CouldNotRun(f'the schedule store does not read: {moves.detail}')
    landings = [landing for move in moves if (landing := _landing_of(move)) is not None]
    verdicts = _passed_verdicts(main, landings)
    if isinstance(verdicts, _CouldNotRun):
        return verdicts
    for landing in landings:
        key = (landing.move.tip_commit, landing.run_key)
        if key in verdicts:
            return await _decoded(config, main, store, landing, verdicts[key])
    return _DidNotRun(
        f'no row among the newest {len(moves)} moves of main is a log-mode landing with a selection whose run '
        "key is its own commit's passed merge verify",
    )


def _passed_verdicts(main: Path, landings: Sequence[_Landing]) -> dict[tuple[str, str], float | None] | _CouldNotRun:
    """Each passed merge_verify row's wall seconds by (merge_sha, schedule run key), the newest row's on a
    repeat, read once from the main checkout's runs.db back to VERDICT_WINDOW before the oldest of *landings*.

    Empty when there is no landing or no runs.db; runs.db is never created here.
    """
    path = runs_db(main)
    if not landings or not path.is_file():
        return {}
    since = min(landing.move.moved_at for landing in landings) - VERDICT_WINDOW
    try:
        rows = EventStore(path, run_id=REPLAY_COMMAND).fetch_events_since(EventType.merge_verify, since, fire_safe=False)
    except (sqlite3.Error, OSError, ValueError) as exc:
        return _CouldNotRun(f'runs.db does not read: {exc!r}')
    walls: dict[tuple[str, str], float | None] = {}
    for row in rows:
        data = row['data']
        key = _passed_key(data)
        if key is not None:
            walls[key] = _wall_seconds(data)
    return walls


def _passed_key(data: object) -> tuple[str, str] | None:
    """A passed merge_verify row's (merge_sha, schedule run key); None for any other row."""
    if not isinstance(data, dict) or data.get('passed') is not True:
        return None
    schedule = data.get('schedule')
    sha, run_key = data.get('merge_sha'), schedule.get('run_key') if isinstance(schedule, dict) else None
    if not isinstance(sha, str) or not isinstance(run_key, str):
        return None
    return sha, run_key


def _wall_seconds(data: Mapping[str, object]) -> float | None:
    duration_ms = data.get('duration_ms')
    if isinstance(duration_ms, int | float) and not isinstance(duration_ms, bool):
        return duration_ms / 1000
    return None


async def _decoded(
    config: OrchestratorConfig, main: Path, store: ScheduleStore, landing: _Landing, verdict_wall: float | None,
) -> _Row | _Stop:
    """*landing*'s left-out files, decoded from its bits against its own commit's enumeration (checked by digest)."""
    tip = landing.move.tip_commit
    entries = GitCli(main, config.git.main_branch).tree_entries(tip)
    if entries is None:
        return _CouldNotRun(f'git could not list the tree of {tip}')
    enumeration = enumerate_test_files(entries)
    left_out = excluded_from_bits(landing.excluded_bits, landing.enumeration_digest, enumeration)
    if isinstance(left_out, ScheduleUnavailable):
        return _DidNotRun(f'the move to {tip} (run key {landing.run_key}) is skipped: {left_out.detail}')
    seconds = await _trim_seconds(store)
    return _Row(
        tip=tip, run_key=landing.run_key, moved_at=landing.move.moved_at, enumeration=enumeration,
        left_out=LeftOutFiles({path: seconds.get(path, 0.0) for path in sorted(left_out)}),
        merge_verify_wall_seconds=verdict_wall,
    )


async def _trim_seconds(store: ScheduleStore) -> Mapping[str, float]:
    """Each file's fitted seconds, which order a trim cheapest first; none, said, when no fit reads."""
    fit = await read_model_fit(store)
    if isinstance(fit, ScheduleUnavailable):
        say(f'{REPLAY_COMMAND}: no model fit orders a trim ({fit.detail}); every left-out file counts 0.0s, '
            'so a trim drops by path')
        return {}
    return fit.seconds


async def _confirm_on_replayed(
    config: OrchestratorConfig, main: Path, nodes: Sequence[str], started_at: datetime, clock: Callable[[], datetime],
) -> int:
    """Run only *nodes* on the commit the newest replay record replayed."""
    tip = _replayed_tip(main)
    if isinstance(tip, _CouldNotRun):
        return tip.report()

    async def confirm(tree: Path, log_dir: Path) -> int:
        return await _confirm(tree, config, nodes, log_dir, clock)

    return await _in_tree(config, main, tip, started_at, confirm)


async def _replay_row(
    config: OrchestratorConfig, main: Path, row: _Row, started_at: datetime, clock: Callable[[], datetime],
    did_not_run: int,
) -> int:
    async def replay(tree: Path, log_dir: Path) -> int:
        return await _replay(tree, config, main, row, started_at, clock, log_dir, did_not_run)

    return await _in_tree(config, main, row.tip, started_at, replay)


async def _in_tree(
    config: OrchestratorConfig, main: Path, tip: str, started_at: datetime,
    body: Callable[[Path, Path], Awaitable[int]],
) -> int:
    """Run *body* on a provisioned throwaway worktree of the main checkout at *tip*, with a fresh log directory."""
    log_dir = _log_directory(main, started_at)
    try:
        async with GitOps(config.git, main).ephemeral_worktree(WorktreeKind.SUBSET_REPLAY, tip) as tree:
            if not await audit_run.provision(tree, config):
                return EXIT_FAILED
            return await body(tree, log_dir)
    except EphemeralWorktreeError as exc:
        return _CouldNotRun(f'no worktree at {tip}: {exc}').report()


def _log_directory(main: Path, started_at: datetime) -> Path:
    """A new directory for one replay's or confirm's module logs, made as an audit run's log directory is:
    run directories older than observation_store.RETENTION are pruned first, and a prune problem is noted
    in the new directory's store.log."""
    return open_run_directory(ObservationStore(replay_logs_dir(main)), started_at).path


async def _confirm(
    tree: Path, config: OrchestratorConfig, nodes: Sequence[str], log_dir: Path, clock: Callable[[], datetime],
) -> int:
    """Run only *nodes* on *tree*, in the audit's narrowed confirm form; 0 iff every one ran and passed."""
    selection = audit_run.select_runs(tree, config, nodes)
    if selection.legs:
        say(f'{REPLAY_COMMAND}: a replay runs test legs only, so it did not run {", ".join(map(str, selection.legs))}')
    began = clock()
    runs = await audit_run.run_selected_modules(tree, config, selection, log_dir)
    _print(audit_run.render_report(runs, (clock() - began).total_seconds(), selection.unrunnable))
    passed = bool(runs) and all(run.returncode == 0 for run in runs)
    return EXIT_OK if passed and not selection.unrunnable and not selection.legs else EXIT_FAILED


async def _replay(
    tree: Path, config: OrchestratorConfig, main: Path, row: _Row, started_at: datetime,
    clock: Callable[[], datetime], log_dir: Path, did_not_run: int,
) -> int:
    """Run *row*'s scheduled test legs on *tree*, report them, and write the replay's record.

    A replay in which no leg ran a test exits *did_not_run*, as a stop that did not run does.
    """
    legs = replay_run.scheduled_test_runs(tree, config, row.enumeration, row.left_out)
    if isinstance(legs, NotReplayable):
        return _DidNotRun(legs.reason).report(did_not_run)
    replayed = await replay_run.run_legs(tree, config, legs, clock=clock, log_dir=log_dir)
    ran = [leg for leg in replayed if not leg.collected_nothing]
    _print(audit_run.render_report([leg.module_run for leg in ran], sum(leg.wall_seconds for leg in ran)))
    for leg in replayed:
        if leg.collected_nothing:
            say(f'{leg.module_run.module}: collected nothing; every file it collects was left out ({len(leg.excluded)})')
    baseline = baseline_for(store_of(Path(config.project_root)), [leg.module_run.module for leg in ran], started_at)
    record = _record_of(row, legs, replayed, baseline, started_at)
    _say_timings(record)
    write_replay_record(main, record)
    if not ran:
        say(f'{REPLAY_COMMAND}: the replay ran no test')
        return did_not_run
    green = all(leg.collected_nothing or leg.module_run.returncode == 0 for leg in replayed)
    return EXIT_OK if green else EXIT_FAILED


def _record_of(
    row: _Row, legs: Sequence[ScheduledLeg], replayed: Sequence[ReplayedLeg], baseline: Baseline | NoBaseline,
    started_at: datetime,
) -> ReplayRecord:
    ran = [leg for leg in replayed if not leg.collected_nothing]
    failing = [str(PytestNode(leg.module_run.module, f.node_id)) for leg in ran for f in leg.module_run.failures]
    return ReplayRecord(
        run_key=row.run_key,
        tip_commit=row.tip,
        moved_at=row.moved_at,
        started_at=started_at,
        host=socket.gethostname(),
        modules=tuple(_timing_of(leg) for leg in replayed),
        left_out=len(row.left_out.left_out_seconds),
        applied=len({path for leg in replayed for path in leg.excluded}),
        trimmed=sum(leg.run.trimmed_exclusions for leg in legs),
        wall_seconds=sum(leg.wall_seconds for leg in ran),
        cpu_seconds=sum(leg.cpu_seconds for leg in ran),
        baseline=baseline if isinstance(baseline, Baseline) else None,
        no_baseline=baseline.reason if isinstance(baseline, NoBaseline) else None,
        merge_verify_wall_seconds=row.merge_verify_wall_seconds,
        failing=tuple(failing[:FAILING_CAP]),
        failing_overflow=max(0, len(failing) - FAILING_CAP),
    )


def _timing_of(leg: ReplayedLeg) -> ModuleTiming:
    return ModuleTiming(
        module=leg.module_run.module,
        wall_seconds=leg.wall_seconds,
        cpu_seconds=leg.cpu_seconds,
        completed=leg.module_run.completed,
        collected_nothing=leg.collected_nothing,
        excluded=leg.excluded,
    )


def _say_timings(record: ReplayRecord) -> None:
    say(
        f'{REPLAY_COMMAND}: replayed the move to {record.tip_commit} (run key {record.run_key}), '
        f'{record.applied} of {record.left_out} left-out files out ({record.trimmed} trimmed to fit)',
    )
    say(f'{REPLAY_COMMAND}: replay wall {record.wall_seconds:.1f}s, cpu {record.cpu_seconds:.1f}s')
    if record.baseline is None:
        say(f'{REPLAY_COMMAND}: no baseline: {record.no_baseline}')
    else:
        base = record.baseline
        say(
            f'{REPLAY_COMMAND}: plain pass at {base.head} started {base.started_at.isoformat()} '
            f'({base.apart_seconds:.0f}s apart): wall {base.wall_seconds:.1f}s, cpu {base.cpu_seconds:.1f}s',
        )
    verdict = record.merge_verify_wall_seconds
    say(f'{REPLAY_COMMAND}: merge verify wall ' + ('unknown' if verdict is None else f'{verdict:.1f}s'))


def _print(lines: Sequence[str]) -> None:
    for line in lines:
        print(line, flush=True)
