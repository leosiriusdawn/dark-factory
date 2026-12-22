"""The subset replay: a log-mode move's selection replayed on its own commit, its record and the record's public reader.

See plans/rotating-merge-test-schedule-prd.md section 6.4 and scenario 17.
"""

from __future__ import annotations

import json
import socket
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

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
from orchestrator.merge_test_schedule.model import Mode, ModelFit, require_aware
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
    make_run_directory,
    store_of,
)
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields
from orchestrator.verify_exclusion import LeftOutFiles

#: The offline-lane entry name, as verify_cache/audit_run.py::AUDIT_COMMAND names the audit's; it prefixes
#: every line the command prints that names no test.
REPLAY_COMMAND = 'merge-schedule-replay'

REPLAYS_DIRNAME = 'merge-schedule-replays'
RECORD_FORMAT = 1

#: How many failing test ids one record keeps; the rest are counted in ``failing_overflow``.
FAILING_CAP = 50

#: How many of main's newest moves the replay looks through for one to replay.
MOVE_SCAN = 50

#: How long before a move its merge verify may have run and still be read as that move's verdict.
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


# The command: `orchestrator merge-test-schedule replay`, the offline lane's merge-schedule-replay entry.
# Every line it prints that is not a failure line goes through `say`, a '# ' comment naming no test,
# so the lane's failure parse (verify.py::parse_pytest_failures) reads only the replay's real failures.


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class _Stop:
    """Why the replay ends before it runs a leg, and its exit status: 0 did not run, EXIT_FAILED could not run."""

    why: str
    exit_code: int = EXIT_OK

    def report(self) -> int:
        outcome = 'did not run' if self.exit_code == EXIT_OK else 'could not run'
        say(f'{REPLAY_COMMAND}: {outcome}: {self.why}')
        return self.exit_code


@dataclass(frozen=True)
class _Row:
    """The move the replay replays, what it left out of which enumeration, and its own verdict's wall time."""

    move: MainMove
    enumeration: tuple[str, ...]
    left_out: LeftOutFiles
    merge_verify_wall_seconds: float | None

    @property
    def tip(self) -> str:
        return self.move.tip_commit


async def run_replay(
    config: OrchestratorConfig, nodes: Sequence[str] = (), *, clock: Callable[[], datetime] = _utc_now,
) -> int:
    """Replay the newest replayable log-mode move's selection on that move's own commit, its left-out files
    really out, and record its timings beside the nearest plain pass's; returns the exit status.

    Plans nothing, writes no coverage and advances no cursor. Exits 0 when a gate stops it (the mode is
    not log, the day's replay_runs_per_day are spent, no move qualifies, the move's bits do not decode) or
    when every replayed leg passed or collected nothing; 1 when a leg failed or it could not run. Given
    *nodes* (the lane's confirm appends the ids it prints), it runs only those tests on the same commit,
    writes no record and is not counted against the daily cap.
    """
    started_at = clock()
    main = _main_checkout(config)
    if isinstance(main, _Stop):
        return main.report()
    store = ScheduleStore(schedule_db_path(main))
    row = await _gated_row(config, main, store, started_at, counted=not nodes)
    if isinstance(row, _Stop):
        return row.report()
    return await _run_on_row(config, main, row, nodes, started_at, clock)


def _main_checkout(config: OrchestratorConfig) -> Path | _Stop:
    try:
        return main_checkout_of(Path(config.project_root))
    except CheckoutRootError as exc:
        return _Stop(f'no main checkout for {config.project_root}: {exc}', EXIT_FAILED)


async def _gated_row(
    config: OrchestratorConfig, main: Path, store: ScheduleStore, now: datetime, *, counted: bool,
) -> _Row | _Stop:
    """The row to replay once every gate passes, in order: the mode, the daily cap (when *counted*), a row."""
    stop = await _mode_gate(config, store)
    if stop is None and counted:
        stop = _cap_gate(config, main, now)
    if stop is not None:
        return stop
    return await _chosen_row(config, main, store)


async def _mode_gate(config: OrchestratorConfig, store: ScheduleStore) -> _Stop | None:
    state = await read_mode_state(store)
    if isinstance(state, ScheduleUnavailable):
        return _Stop(f'the schedule mode state does not read: {state.detail}', EXIT_FAILED)
    configured = config.merge_test_schedule.mode
    mode = effective_mode(configured, state)
    if mode is not Mode.LOG:
        return _Stop(f'the effective mode is {mode.value} (configured {configured.value}); a replay runs only in log')
    return None


def _cap_gate(config: OrchestratorConfig, main: Path, now: datetime) -> _Stop | None:
    cap = config.merge_test_schedule.replay_runs_per_day
    try:
        records = replay_records(main)
    except MalformedReplayRecord as exc:
        return _Stop(f'a replay record does not read: {exc}', EXIT_FAILED)
    day = now.astimezone(UTC).date()
    ran = sum(1 for record in records if record.started_at.astimezone(UTC).date() == day)
    if ran >= cap:
        return _Stop(f'{ran} replays already ran on {day.isoformat()} (UTC) and replay_runs_per_day is {cap}')
    return None


async def _chosen_row(config: OrchestratorConfig, main: Path, store: ScheduleStore) -> _Row | _Stop:
    """The newest of the newest MOVE_SCAN moves that is a log-mode landing with a selection and whose run key
    is the passed verdict of its own commit, decoded against that commit's enumeration."""
    moves = await read_newest_moves(store, MOVE_SCAN)
    if isinstance(moves, ScheduleUnavailable):
        return _Stop(f'the schedule store does not read: {moves.detail}', EXIT_FAILED)
    landings = [move for move in moves if _is_log_landing(move)]
    verdicts = _verdict_reader(main)
    for move in landings:
        verdict = _own_verdict(verdicts, move)
        if isinstance(verdict, _Stop):
            return verdict
        if verdict is not None:
            return await _decoded(config, main, store, move, verdict.wall_seconds)
    return _Stop(
        f'no row among the newest {len(moves)} moves of main is a log-mode landing with a selection whose run '
        "key is its own commit's passed merge verify",
    )


def _is_log_landing(move: MainMove) -> bool:
    return move.run_key is not None and move.excluded_bits is not None and move.mode is Mode.LOG


@dataclass(frozen=True)
class _Verdict:
    wall_seconds: float | None


def _verdict_reader(main: Path) -> EventStore | None:
    """The main checkout's runs.db, None when it does not exist; it is never created here."""
    path = runs_db(main)
    if not path.is_file():
        return None
    return EventStore(path, run_id=REPLAY_COMMAND)


def _own_verdict(events: EventStore | None, move: MainMove) -> _Verdict | None | _Stop:
    """The newest passed merge_verify row that verified *move*'s own tip under *move*'s run key."""
    if events is None:
        return None
    try:
        rows = events.fetch_events_since(EventType.merge_verify, move.moved_at - VERDICT_WINDOW, fire_safe=False)
    except sqlite3.Error as exc:
        return _Stop(f'runs.db does not read: {exc}', EXIT_FAILED)
    own = [row['data'] for row in rows if _is_own_verdict(row['data'], move)]
    if not own:
        return None
    duration_ms = own[-1].get('duration_ms')
    measured = isinstance(duration_ms, int | float) and not isinstance(duration_ms, bool)
    return _Verdict(duration_ms / 1000 if measured else None)


def _is_own_verdict(data: Mapping[str, Any], move: MainMove) -> bool:
    schedule = data.get('schedule')
    return (
        data.get('passed') is True
        and data.get('merge_sha') == move.tip_commit
        and isinstance(schedule, dict)
        and schedule.get('run_key') == move.run_key
    )


async def _decoded(
    config: OrchestratorConfig, main: Path, store: ScheduleStore, move: MainMove, verdict_wall: float | None,
) -> _Row | _Stop:
    """*move*'s left-out files, decoded from its bits against its own commit's enumeration (checked by digest)."""
    entries = GitCli(main, config.git.main_branch).tree_entries(move.tip_commit)
    if entries is None:
        return _Stop(f'git could not list the tree of {move.tip_commit}', EXIT_FAILED)
    enumeration = enumerate_test_files(entries)
    assert move.excluded_bits is not None
    left_out = excluded_from_bits(move.excluded_bits, move.enumeration_digest or '', enumeration)
    if isinstance(left_out, ScheduleUnavailable):
        return _Stop(f'the move to {move.tip_commit} (run key {move.run_key}) is skipped: {left_out.detail}')
    fit = await read_model_fit(store)
    seconds = fit.seconds if isinstance(fit, ModelFit) else {}
    return _Row(
        move, enumeration, LeftOutFiles({path: seconds.get(path, 0.0) for path in sorted(left_out)}), verdict_wall,
    )


async def _run_on_row(
    config: OrchestratorConfig, main: Path, row: _Row, nodes: Sequence[str], started_at: datetime,
    clock: Callable[[], datetime],
) -> int:
    """Replay *row* (or confirm *nodes*) in a provisioned throwaway worktree of the main checkout at its tip."""
    log_dir = make_run_directory(replays_dir(main) / 'logs', started_at)
    try:
        async with GitOps(config.git, main).ephemeral_worktree(WorktreeKind.SUBSET_REPLAY, row.tip) as tree:
            if not await audit_run.provision(tree, config):
                return EXIT_FAILED
            if nodes:
                return await _confirm(tree, config, nodes, log_dir, clock)
            return await _replay(tree, config, main, row, started_at, clock, log_dir)
    except EphemeralWorktreeError as exc:
        return _Stop(f'no worktree at {row.tip}: {exc}', EXIT_FAILED).report()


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
    clock: Callable[[], datetime], log_dir: Path,
) -> int:
    """Run *row*'s scheduled test legs on *tree*, report them, and write the replay's record."""
    legs = replay_run.scheduled_test_runs(tree, config, row.enumeration, row.left_out)
    if isinstance(legs, NotReplayable):
        return _Stop(legs.reason).report()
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
    green = all(leg.collected_nothing or leg.module_run.returncode == 0 for leg in replayed)
    return EXIT_OK if green else EXIT_FAILED


def _record_of(
    row: _Row, legs: Sequence[ScheduledLeg], replayed: Sequence[ReplayedLeg], baseline: Baseline | NoBaseline,
    started_at: datetime,
) -> ReplayRecord:
    ran = [leg for leg in replayed if not leg.collected_nothing]
    failing = [str(PytestNode(leg.module_run.module, f.node_id)) for leg in ran for f in leg.module_run.failures]
    return ReplayRecord(
        run_key=row.move.run_key or '',
        tip_commit=row.tip,
        moved_at=row.move.moved_at,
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
