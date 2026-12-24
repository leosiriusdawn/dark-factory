"""The schedule readout's scene (task 12430): a project root that is a real git repo on main, with its runs.db
and schedule store written only through the producers' public writers.

merge_verify rows go through ``EventStore.emit`` with ``record.schedule_block`` blocks over ``plan_selection``
of a small pure snapshot, and file_coverage rows through ``state.record_verdict``. ``EventStore.emit`` stamps a
row with the wall clock, so ``verify_row`` restamps the row it wrote to the scene's time; that UPDATE is the one
write here that no producer makes. Imports no test file and no merge-lane module; its helpers are
_git_fixtures, _scene_git, _merge_test_schedule_fit and _flake_ledger_fakes.
"""
from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml
from _flake_ledger_fakes import FakeLedgerTaskClient
from _git_fixtures import RepoSeed, seed_repo
from _merge_test_schedule_fit import model_fit
from _scene_git import commit, git
from shared.project_layout import runs_db, verify_outcomes_db

from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeSuppression,
    FlakeVerdict,
    ledger_db_path,
    open_debt,
    read_debt,
    record_flake_occurrence,
)
from orchestrator.guard_state import guard_path
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.leaks import DetectedBy, LeakClass, LeakRow
from orchestrator.merge_test_schedule.model import FileClass, Mode, ModelFit, RunReason
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    FileState,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    is_rotation_turn,
    plan_selection,
)
from orchestrator.merge_test_schedule.record import ScheduledDispatch, schedule_block
from orchestrator.merge_test_schedule.replay import (
    REPLAY_COMMAND,
    Baseline,
    ModuleTiming,
    ReplayRecord,
    write_replay_record,
)
from orchestrator.merge_test_schedule.state import (
    BoundCheck,
    ScheduleStore,
    WouldLeakRow,
    classify_leak,
    open_leak,
    read_newest_moves,
    record_move,
    record_verdict,
    record_would_leaks,
    schedule_db_path,
    settle_would_leaks,
    write_model_fit,
)
from orchestrator.merge_test_schedule.wire import ScheduleReport
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.offline_lane_episode_state import (
    EPISODES_FILE,
    CommandRecord,
    Episode,
    EpisodeStore,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_outcome_store import NodeExecution, Outcome, RunIdentity, Stage, record_leg

NOW = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
#: An hour inside the default 14-day window.
RECENT = NOW - timedelta(hours=1)
#: A day outside the default 14-day window.
STALE = NOW - timedelta(days=15)
CONFIG = MergeTestScheduleConfig()


def _module_yaml(prefix: str) -> str:
    return yaml.safe_dump({'test_command': f'uv run --directory {prefix} pytest tests/ -q'})


def _test(name: str) -> str:
    return f'def test_{name}():\n    pass\n'


A1, A2 = 'alpha/tests/test_a1.py', 'alpha/tests/test_a2.py'
B1, B2 = 'beta/tests/test_b1.py', 'beta/tests/test_b2.py'
TEST_FILES = (A1, A2, B1, B2)

FILES: Mapping[str, str] = {
    # data/ holds the project's stores, which a commit made with `git add -A` must not take.
    '.gitignore': 'data/\ndark-factory-orchestrator.yaml\n',
    'README.md': 'readout scene\n',
    'alpha/orchestrator.yaml': _module_yaml('alpha'),
    'beta/orchestrator.yaml': _module_yaml('beta'),
    **{path: _test(Path(path).stem.removeprefix('test_')) for path in TEST_FILES},
}

#: Each test file's fitted seconds in the scene's default fit.
SECONDS: Mapping[str, float] = {A1: 10.0, A2: 20.0, B1: 30.0, B2: 40.0}
#: U of the scene's default fit.
FULL_RUN = 200.0


def quiet_cursor(start: int = 1, period: int = CONFIG.bound_main_moves) -> int:
    """The first cursor from *start* at which no scene test file has its rotation turn."""
    cursor = start
    while any(is_rotation_turn(path, cursor, period) for path in TEST_FILES):
        cursor += 1
    return cursor


QUIET = quiet_cursor()


@dataclass(frozen=True)
class ReadoutScene:
    root: Path

    @classmethod
    def build(cls, dest: Path) -> ReadoutScene:
        seed_repo(dest, RepoSeed(files=tuple(sorted(FILES.items())), message='init'))
        return cls(dest)

    @property
    def store(self) -> ScheduleStore:
        return ScheduleStore(schedule_db_path(self.root))

    @property
    def runs_db(self) -> Path:
        return runs_db(self.root)

    def head(self) -> str:
        return git(self.root, 'rev-parse', 'HEAD')

    @property
    def config_path(self) -> Path:
        return self.root / 'dark-factory-orchestrator.yaml'

    def write_config(self, **schedule: object) -> Path:
        """The project's config yaml, its merge_test_schedule section log mode plus *schedule*."""
        self.config_path.write_text(yaml.safe_dump({
            'project_root': str(self.root),
            'merge_verify_breadth': 'full',
            'verify_cold_preprovision_command': '',
            'git': {'worktree_dir': str(self.root.parent / 'readout-trees')},
            'merge_test_schedule': {'mode': 'log', **schedule},
        }))
        return self.config_path

    def fit(self, full_run_seconds: float = FULL_RUN, **fields: Any) -> ModelFit:
        """A fit stored through state.write_model_fit, returned with its assigned id."""
        fields.setdefault('seconds', SECONDS)
        chosen = model_fit(full_run_seconds=full_run_seconds, fit_id=0, **fields)
        return asyncio.run(write_model_fit(self.store, chosen, {'file_runs': len(chosen.seconds)}))

    def emit(self, event_type: EventType, data: dict[str, Any], *, at: datetime, task_id: str = '1') -> int:
        """Write one event through EventStore, then restamp it to *at*; returns its row id."""
        row_id = EventStore(self.runs_db, run_id='readout-scene').emit(event_type, task_id=task_id, data=data)
        assert row_id is not None, f'EventStore could not write {event_type}'
        with sqlite3.connect(self.runs_db) as conn:
            conn.execute('UPDATE events SET timestamp = ? WHERE id = ?', (at.isoformat(), row_id))
        conn.close()
        return row_id

    def rewrite_event(self, row_id: int, *, timestamp: str | None = None, data: str | None = None) -> None:
        """Overwrite one stored event's timestamp or data text as given, the way only a broken producer would."""
        with sqlite3.connect(self.runs_db) as conn:
            if timestamp is not None:
                conn.execute('UPDATE events SET timestamp = ? WHERE id = ?', (timestamp, row_id))
            if data is not None:
                conn.execute('UPDATE events SET data = ? WHERE id = ?', (data, row_id))
        conn.close()

    def verify_row(
        self,
        block: Mapping[str, Any] | None,
        *,
        at: datetime = RECENT,
        runner: str = 'local',
        merge_sha: str = 'm' * 40,
        passed: bool = True,
        attempt: int = 1,
        task_id: str = '1',
    ) -> int:
        """One merge_verify row with verify_runner.py::_emit's leading keys, and *block* when given."""
        data: dict[str, Any] = {
            'runner': runner, 'merge_sha': merge_sha, 'passed': passed, 'duration_ms': 1000, 'attempt': attempt,
        }
        if block is not None:
            data['schedule'] = dict(block)
        return self.emit(EventType.merge_verify, data, at=at, task_id=task_id)

    def landing(self, request_id: str, *, state: str = 'done', at: datetime = RECENT) -> int:
        """One merge_finalized row with the payload's request_id and state (types.py::merge_finalized_data)."""
        data = {'request_id': request_id, 'branch': f'task/{request_id}', 'state': state, 'merge_sha': None}
        return self.emit(EventType.merge_finalized, data, at=at)

    def would_leaks(self, *rows: WouldLeakRow) -> None:
        asyncio.run(record_would_leaks(self.store, rows))

    def settle(self, run_key: str) -> int:
        return asyncio.run(settle_would_leaks(self.store, run_key))

    def move(
        self,
        run_key: str,
        *,
        at: datetime = RECENT,
        members: int = 1,
        selection: MergeTestSelection | None = None,
        config: MergeTestScheduleConfig = CONFIG,
    ) -> tuple[str, BoundCheck]:
        """Commit on main, then record main's move to it through state.record_move; returns the tip and check."""
        tip = commit(self.root, f'move {run_key}', {'README.md': f'moved by {run_key} at {at.isoformat()}\n'})
        if selection is not None and selection.tip_commit != tip:
            selection = dataclasses.replace(selection, tip_commit=tip)
        check = asyncio.run(
            record_move(
                self.store, GitCli(self.root, 'main'), tip, members, run_key, Mode.LOG, selection, now=at,
                config=config,
            ),
        )
        return tip, check

    def trip(self, tripped_at: datetime | None, reason: str | None, rearmed_at: datetime | None = None) -> None:
        """The stop rule's mode_state row; no producer writes it before leaf B, so a plain sqlite insert does."""
        assert self.store.path.exists(), 'write through a producer first, so the store has its schema'
        with sqlite3.connect(self.store.path) as conn:
            conn.execute(
                'INSERT OR REPLACE INTO mode_state (id, tripped_at, trip_reason, rearmed_at) VALUES (1, ?, ?, ?)',
                (
                    None if tripped_at is None else tripped_at.isoformat(), reason,
                    None if rearmed_at is None else rearmed_at.isoformat(),
                ),
            )
        conn.close()

    def write_fit(self, fit: ModelFit) -> ModelFit:
        """*fit* stored as the newest fit through state.write_model_fit, returned with its assigned id."""
        return asyncio.run(write_model_fit(self.store, fit, {'file_runs': len(fit.seconds)}))

    def move_seq(self, run_key: str) -> int:
        """The seq of the main_move row *run_key* recorded."""
        moves = asyncio.run(read_newest_moves(self.store, 1000))
        assert not isinstance(moves, ScheduleUnavailable), moves
        return next(move.seq for move in moves if move.run_key == run_key)

    def breach_event(self, run_key: str, tip: str, breaches: Iterable[Mapping[str, Any]], *, at: datetime = RECENT) -> int:
        """A merge_schedule_bound_breach row with record.py::_announce_breach's payload."""
        listed = [dict(entry) for entry in breaches]
        data = {'run_key': run_key, 'tip_commit': tip, 'count': len(listed), 'breaches': listed}
        return self.emit(EventType.merge_schedule_bound_breach, data, at=at)

    def control_run(self, data: dict[str, Any], *, at: datetime = RECENT) -> int:
        """A ``control_run`` row (PRD §6.6). No EventType declares it before leaf B1 (task 12435), so the row is
        emitted through EventStore as another type and then retyped, beside the restamp ``emit`` makes."""
        row_id = self.emit(EventType.merge_verify, data, at=at)
        with sqlite3.connect(self.runs_db) as conn:
            conn.execute("UPDATE events SET event_type = 'control_run' WHERE id = ?", (row_id,))
        conn.close()
        return row_id

    def leak(
        self, episode_id: str, *, leak_class: str = 'SCHEDULE', cause_task_id: str | None = None,
        move_seq: int | None = None, file: str = A1,
    ) -> None:
        """One leak row of *file*, opened and then classed through state.py's leak writers."""
        pending = LeakRow(
            episode_id=episode_id, file=file, leak_class=LeakClass.PENDING, cause_sha=None, cause_task_id=None,
            detected_by=DetectedBy.ROOT_CONTROL, move_seq=None, members_exposed=None, opened_at=RECENT,
        )
        assert asyncio.run(open_leak(self.store, pending))
        classified = classify_leak(
            self.store, episode_id, file, leak_class=LeakClass(leak_class), cause_sha=None,
            cause_task_id=cause_task_id, move_seq=move_seq, last_green_sha=None, classified_at=RECENT,
        )
        assert asyncio.run(classified) is not None

    def outcome_run(
        self,
        run_key: str,
        sha: str,
        legs: Mapping[str, Mapping[str, float]],
        *,
        at: datetime = RECENT,
        stage: Stage = Stage.MERGE,
        runner: str = 'local',
    ) -> None:
        """One verify run in task 12332's outcome store through record_leg: per leg, each node's seconds."""
        run = RunIdentity(
            run_key=run_key, stage=stage, runner=runner, task_id='1', attempt=1, sha=sha,
            base_sha=None if stage is Stage.MERGE else 'b' * 40, chain_task_ids=None,
        )
        for leg, nodes in legs.items():
            executions = [NodeExecution(node, Outcome.PASS, seconds) for node, seconds in nodes.items()]
            assert record_leg(
                verify_outcomes_db(self.root), run, leg=leg, segment=None, executions=executions, recorded_at=at,
            )

    def own(self, *nodes: str, task_id: str = '9001') -> None:
        """The lane's red path owning *nodes*: merge-schedule-replay episodes with a covering task, saved through
        EpisodeStore as offline_lane_episode_state.py writes them (precedent: _lane_episode_fakes.py)."""
        episodes = {node: _covered_episode(node, task_id) for node in nodes}
        record = dataclasses.replace(CommandRecord.empty(REPLAY_COMMAND), episodes=episodes)
        EpisodeStore(self.root, clock=lambda: NOW).save(record)

    def episodes_path(self) -> Path:
        path = guard_path(self.root, EPISODES_FILE)
        assert path is not None
        return path

    def red(self, test_id: str, *, at: datetime = RECENT) -> None:
        """An isolation red of *test_id* in the flake ledger, through record_flake_occurrence."""
        suppression = FlakeSuppression(
            verdict=FlakeVerdict.fails_in_isolation, test_ids=(test_id,), observed_at=at.isoformat(),
            call_site=FlakeCallSite.merge_gate, runner='local', psi_cpu_some10=None, unconfirmable_reason=None,
        )
        record_flake_occurrence(ledger_db_path(self.root), 'scene', suppression, merge_sha=None, task_id='1')

    def debt_owner(self, test_id: str) -> str:
        """Open flake debt for *test_id* through the ledger's open_debt, whose task client files its owner."""
        ledger = ledger_db_path(self.root)
        asyncio.run(open_debt(ledger, 'scene', test_id, task_client=FakeLedgerTaskClient(), now=RECENT))
        row = read_debt(ledger, test_id)
        assert row is not None and row.owner_task_id is not None, row
        return row.owner_task_id

    def replay(self, record: ReplayRecord) -> Path:
        return write_replay_record(self.root, record)

    def add_files(self, files: Mapping[str, str]) -> str:
        """Write *files* (repo-relative path to content) and commit them, so the checkout really holds them."""
        return commit(self.root, 'add files', dict(files))

    def cover(self, run_key: str, paths: Iterable[str] = TEST_FILES, *, at: datetime = RECENT) -> None:
        """file_coverage rows for *paths* under *run_key*, through state.record_verdict."""
        asyncio.run(
            record_verdict(
                self.store, GitCli(self.root, 'main'), None, {'alpha': frozenset(paths)}, self.head(), run_key,
                Mode.LOG, now=at, config=CONFIG,
            ),
        )


@dataclass(frozen=True)
class Files:
    """Which scene test files a snapshot makes run, and why; every other file is covered and not due."""

    changed: tuple[str, ...] = ()
    no_coverage: tuple[str, ...] = ()
    bound: tuple[str, ...] = ()


#: No file runs for a reason of its own: each is covered and not bound due.
NOTHING_DUE = Files()


def _state(path: str, files: Files, bound: int) -> FileState:
    return FileState(
        path=path,
        uncovered_members=None if path in files.no_coverage else 0,
        uncovered_moves=bound - 1 if path in files.bound else 0,
        last_red_at=None, guard=False, gate_only=False, changed=path in files.changed,
    )


def _snapshot(
    *, cursor: int, new_members: int, taken_at: datetime, files: Files, bound: int,
    helper_changed: frozenset[str], root_input_changed: bool,
) -> ScheduleSnapshot:
    return ScheduleSnapshot(
        tip_commit='c' * 40, new_members=new_members, cursor=cursor,
        files=tuple(_state(path, files, bound) for path in sorted(TEST_FILES)),
        helper_changed_modules=helper_changed, root_input_changed=root_input_changed, must_run=frozenset(),
        full_breadth=False, taken_at=taken_at,
    )


def _verdict(report: ScheduleReport | None, passed: bool = True) -> VerifyResult:
    return VerifyResult(
        passed=passed, test_output='', lint_output='', type_output='', summary='', schedule_report=report,
    )


def planned_block(
    run_key: str,
    *,
    fit: ModelFit | None = None,
    cursor: int = QUIET,
    new_members: int = 1,
    files: Files = NOTHING_DUE,
    report: ScheduleReport | None = None,
    runner_is_local: bool = True,
    config: MergeTestScheduleConfig = CONFIG,
    taken_at: datetime = RECENT,
    helper_changed: frozenset[str] = frozenset(),
    root_input_changed: bool = False,
) -> dict[str, Any]:
    """A planned log-mode block from the real producer, over a pure snapshot of the scene's test files."""
    chosen = model_fit(seconds=SECONDS, full_run_seconds=FULL_RUN) if fit is None else fit
    params = config.schedule_params()
    snapshot = _snapshot(
        cursor=cursor, new_members=new_members, taken_at=taken_at, files=files, bound=params.bound_main_moves,
        helper_changed=helper_changed, root_input_changed=root_input_changed,
    )
    dispatch = ScheduledDispatch(
        run_key=run_key, configured=Mode.LOG, mode=Mode.LOG, params=params, snapshot=snapshot,
        planned=plan_selection(snapshot, chosen, params), tree=None,
    )
    return schedule_block(dispatch, _verdict(report), runner_is_local=runner_is_local)


def unavailable_block(
    run_key: str, reason: ScheduleUnavailableReason = ScheduleUnavailableReason.NO_MODEL_FIT,
) -> dict[str, Any]:
    """An unavailable block from the real producer."""
    dispatch = ScheduledDispatch(
        run_key=run_key, configured=Mode.LOG, mode=Mode.LOG, params=CONFIG.schedule_params(), snapshot=None,
        planned=ScheduleUnavailable(reason, f'scene: {reason.value}'), tree=None,
    )
    return schedule_block(dispatch, _verdict(None), runner_is_local=True)


def would_leak(
    run_key: str,
    file: str,
    *,
    observed_at: datetime,
    cursor: int,
    heat: int,
    requests: Iterable[str] = (),
    tasks: Iterable[str] = (),
) -> WouldLeakRow:
    """A would-leak as record.py writes one; record_would_leaks computes its join and leaves it unsettled."""
    return WouldLeakRow(
        run_key=run_key, file=file, cls='rest', cursor=cursor, heat_from_cursor=heat, settled=False, joined_to=None,
        observed_at=observed_at, request_ids=frozenset(requests), task_ids=frozenset(tasks),
    )


def matched_report() -> ScheduleReport:
    return ScheduleReport(digest_matched=True, would_exclude=0)


def mismatched_report() -> ScheduleReport:
    return ScheduleReport(digest_matched=False, would_exclude=0)


def snapshot_tree(root: Path) -> dict[str, bytes]:
    """Every file under *root*, ``.git`` included, by relative path, with its bytes."""
    return {
        str(path.relative_to(root)): path.read_bytes() for path in sorted(root.rglob('*')) if path.is_file()
    }


def assert_read_only(before: Mapping[str, bytes], after: Mapping[str, bytes]) -> None:
    """Every file present before is unchanged; the only new ones are -wal/-shm sidecars of a db present before,
    and a new -wal is empty: a reader that wrote a frame would leave one in it."""
    changed = sorted(path for path, content in before.items() if after.get(path) != content)
    assert not changed, f'the readout changed or removed {changed}'
    new = sorted(set(after) - set(before))
    stray = [
        path for path in new
        if not (path.endswith(('-wal', '-shm')) and path[:-4] in before)
    ]
    assert not stray, f'the readout created {stray}'
    written = [path for path in new if path.endswith('-wal') and after[path]]
    assert not written, f'the readout wrote frames into {written}'


def selection(tip: str, excluded: Iterable[str], fit_id: int = 1) -> MergeTestSelection:
    """A lane selection at *tip* that runs every scene test file but *excluded*."""
    left_out = frozenset(excluded)
    return MergeTestSelection(
        tip_commit=tip, cursor=1, fit_id=fit_id, enumeration_digest='scene-digest',
        decisions=tuple(
            FileDecision(
                path=path, cls=FileClass.REST, run=None if path in left_out else RunReason.CHANGED, value=-1.0,
                seconds=SECONDS[path],
            )
            for path in sorted(TEST_FILES)
        ),
        trimmed=0,
    )


def replay_record(
    run_key: str,
    *,
    started_at: datetime = RECENT,
    wall_seconds: float = 50.0,
    baseline_wall: float | None = 100.0,
    apart_seconds: float = 30.0,
    completed: bool = True,
    failing: tuple[str, ...] = (),
    failing_overflow: int = 0,
) -> ReplayRecord:
    """A replay of *run_key*'s move with one module; a plain-pass baseline unless *baseline_wall* is None."""
    baseline = None if baseline_wall is None else Baseline(
        head='h' * 40, started_at=started_at, wall_seconds=baseline_wall, cpu_seconds=baseline_wall,
        apart_seconds=apart_seconds,
    )
    return ReplayRecord(
        run_key=run_key, tip_commit='t' * 40, moved_at=started_at - timedelta(minutes=5), started_at=started_at,
        host='scene-host',
        modules=(ModuleTiming('alpha', wall_seconds, wall_seconds, completed, collected_nothing=False, excluded=(A2,)),),
        left_out=1, applied=1, trimmed=0, wall_seconds=wall_seconds, cpu_seconds=wall_seconds,
        baseline=baseline, no_baseline='no plain pass on this host' if baseline is None else None,
        merge_verify_wall_seconds=None, failing=failing, failing_overflow=failing_overflow,
    )


def _covered_episode(node: str, task_id: str) -> Episode:
    return Episode(
        node=node, kind='failed', counted_passes=('p0',), last_counted_started_at=RECENT, first_red_head='h' * 40,
        reproduced_heads=('h' * 40,), last_green_head=None, had_outage_pass=False, covering_task_id=task_id,
        planning_committed=True, filed_at=RECENT, filing_due=False, filing_due_since=None, escalation_id=None,
        notes=(), prior_task_ids=(), ended_at=None, last_refreshed_at=RECENT,
    )


#: The turn-on scenes' landing minimum: stop.window_landings lowered from 300 so a scene stays small.
TURN_ON_LANDINGS = 5
#: A failing id of the turn-on replay, as replay.py records one (module::node).
FAILING = 'alpha::tests/test_a1.py::test_a1'
#: One module-relative test path that both modules can hold: a twin across alpha and beta.
TWIN = 'tests/test_twin.py'


def all_marks_met(
    scene: ReadoutScene,
    *,
    landings: int = TURN_ON_LANDINGS,
    blocks: bool = True,
    moves: bool = True,
    replays: bool = True,
    baseline: bool = True,
    replay_wall: float = 50.0,
    owned: bool = True,
    failing_overflow: int = 0,
    failing: str = FAILING,
) -> Path:
    """A scene meeting every turn-on mark, each knob taking one producer or one figure away; returns the config.

    rk1 ran A1 only (10 of U 200), so its replay may take (1 - 0.95/2) x 100 = 52.5 s; the lane move left out a
    covered file, so no bound breach; the replay's one failure, *failing*, is owned by a lane episode.
    """
    config = scene.write_config(stop={'window_landings': TURN_ON_LANDINGS})
    fit = scene.fit()
    for n in range(landings):
        scene.landing(f'req-{n}')
    if blocks:
        scene.verify_row(planned_block('rk1', fit=fit, files=Files(changed=(A1,))))
        scene.verify_row(planned_block('rk2', fit=fit))
    if moves:
        scene.cover('rk-cover')
        scene.move('mk1', selection=selection('0' * 40, (A1,)))
    if replays:
        scene.replay(replay_record(
            'rk1', wall_seconds=replay_wall, baseline_wall=100.0 if baseline else None, failing=(failing,),
            failing_overflow=failing_overflow,
        ))
    if owned:
        scene.own(failing)
    return config
