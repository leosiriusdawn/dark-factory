"""The schedule readout's scene (task 12430): a project root that is a real git repo on main, with its runs.db
and schedule store written only through the producers' public writers.

merge_verify rows go through ``EventStore.emit`` with ``record.schedule_block`` blocks over ``plan_selection``
of a small pure snapshot, and file_coverage rows through ``state.record_verdict``. ``EventStore.emit`` stamps a
row with the wall clock, so ``verify_row`` restamps the row it wrote to the scene's time; that UPDATE is the one
write here that no producer makes. Imports no test file and no merge-lane module.
"""
from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml
from _git_fixtures import RepoSeed, seed_repo
from _merge_test_schedule_fit import model_fit
from _scene_git import git
from shared.project_layout import runs_db

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_test_schedule.model import Mode, ModelFit
from orchestrator.merge_test_schedule.plan import (
    FileState,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    plan_selection,
)
from orchestrator.merge_test_schedule.record import ScheduledDispatch, schedule_block
from orchestrator.merge_test_schedule.state import ScheduleStore, record_verdict, schedule_db_path
from orchestrator.merge_test_schedule.wire import ScheduleReport
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify import VerifyResult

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
    '.gitignore': 'data/\n',
    'README.md': 'readout scene\n',
    'alpha/orchestrator.yaml': _module_yaml('alpha'),
    'beta/orchestrator.yaml': _module_yaml('beta'),
    **{path: _test(Path(path).stem.removeprefix('test_')) for path in TEST_FILES},
}

#: Each test file's fitted seconds in the scene's default fit.
SECONDS: Mapping[str, float] = {A1: 10.0, A2: 20.0, B1: 30.0, B2: 40.0}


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

    def emit(self, event_type: EventType, data: dict[str, Any], *, at: datetime, task_id: str = '1') -> int:
        """Write one event through EventStore, then restamp it to *at*; returns its row id."""
        row_id = EventStore(self.runs_db, run_id='readout-scene').emit(event_type, task_id=task_id, data=data)
        assert row_id is not None, f'EventStore could not write {event_type}'
        with sqlite3.connect(self.runs_db) as conn:
            conn.execute('UPDATE events SET timestamp = ? WHERE id = ?', (at.isoformat(), row_id))
        conn.close()
        return row_id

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

    def cover(self, run_key: str, paths: Iterable[str] = TEST_FILES, *, at: datetime = RECENT) -> None:
        """file_coverage rows for *paths* under *run_key*, through state.record_verdict."""
        asyncio.run(
            record_verdict(
                self.store, None, {'alpha': frozenset(paths)}, self.head(), run_key, Mode.LOG, now=at,
            ),
        )


def _snapshot(*, cursor: int, new_members: int, taken_at: datetime) -> ScheduleSnapshot:
    files = tuple(
        FileState(
            path=path, uncovered_members=0, uncovered_moves=0, last_red_at=None, guard=False, gate_only=False,
            changed=False,
        )
        for path in sorted(TEST_FILES)
    )
    return ScheduleSnapshot(
        tip_commit='c' * 40, new_members=new_members, cursor=cursor, files=files,
        helper_changed_modules=frozenset(), root_input_changed=False, must_run=frozenset(), full_breadth=False,
        taken_at=taken_at,
    )


def _verdict(report: ScheduleReport | None, passed: bool = True) -> VerifyResult:
    return VerifyResult(
        passed=passed, test_output='', lint_output='', type_output='', summary='', schedule_report=report,
    )


def planned_block(
    run_key: str,
    *,
    fit: ModelFit | None = None,
    cursor: int = 1,
    new_members: int = 1,
    report: ScheduleReport | None = None,
    runner_is_local: bool = True,
    config: MergeTestScheduleConfig = CONFIG,
    taken_at: datetime = RECENT,
) -> dict[str, Any]:
    """A planned log-mode block from the real producer, over a pure snapshot of the scene's test files."""
    chosen = model_fit(seconds=SECONDS) if fit is None else fit
    params = config.schedule_params()
    snapshot = _snapshot(cursor=cursor, new_members=new_members, taken_at=taken_at)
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
    """Every file present before is unchanged; the only new ones are -wal/-shm sidecars of a db present before."""
    changed = sorted(path for path, content in before.items() if after.get(path) != content)
    assert not changed, f'the readout changed or removed {changed}'
    new = sorted(set(after) - set(before))
    stray = [
        path for path in new
        if not (path.endswith(('-wal', '-shm')) and path[:-4] in before)
    ]
    assert not stray, f'the readout created {stray}'
