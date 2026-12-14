"""Builders for what the stage-1 report's figures read, each written through its real writer.

A repository is a main checkout with one linked lane, so every commit made on main is readable
from the lane tree. runs.db is created through the real EventStore schema and given merge_verify
rows at chosen times, each with an optional `schedule` block. Observed passes, with or without a
second run, and plain passes go into an ObservationStore through its own writers. Imports no test module.
"""
from __future__ import annotations

import dataclasses
import json
import sqlite3
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from _git_checkouts import main_checkout_with_lane
from _orch_helpers import assert_isolated_git_repo, git_env_with_ceiling
from _scene_git import git
from _stage1_report_fixtures import PassSpec, header, observed_pass
from df_observation_file import ObservationWriter, Record

from orchestrator.event_store import EventStore, EventType
from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    ModulePass,
    ObservationStore,
    Observed,
    PassRecord,
    PassRun,
    SecondRun,
    Writer,
    observation_dir,
)

ROOT_PYPROJECT = '[tool.pyright]\nextraPaths = []\n'
_IDENTITY = ('-c', 'user.email=t@t', '-c', 'user.name=t')


@dataclass(frozen=True)
class FixtureRepo:
    """A main checkout whose root pyproject declares no extra import paths, and one linked lane tree."""

    checkout: Path
    lane: Path

    @classmethod
    def create(cls, root: Path) -> FixtureRepo:
        checkout, lane = main_checkout_with_lane(root)
        repo = cls(checkout, lane)
        repo.commit_on_main({'pyproject.toml': ROOT_PYPROJECT}, 'root pyproject')
        return repo

    def commit_on_main(self, files: Mapping[str, str | None], message: str) -> str:
        """Commit each path's content on the checkout's branch, deleting a path whose content is None; the new sha."""
        for rel, content in files.items():
            target = self.checkout / rel
            if content is None:
                git(self.checkout, 'rm', '-q', '--', rel)
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
            git(self.checkout, 'add', '--', rel)
        git(self.checkout, *_IDENTITY, 'commit', '-q', '--allow-empty', '-m', message)
        return git(self.checkout, 'rev-parse', 'HEAD')

    def commit_on_main_at(self, files: Mapping[str, str], message: str, at: datetime) -> str:
        """Commit *files* on the checkout's branch with author and committer dates *at*; the new sha."""
        self._stage(files)
        _git_at(self.checkout, at, *_IDENTITY, 'commit', '-q', '--allow-empty', '-m', message)
        return git(self.checkout, 'rev-parse', 'HEAD')

    def merge_on_main_at(self, files: Mapping[str, str], message: str, at: datetime) -> str:
        """Commit *files* on a branch off the checkout's branch a day before *at*, then land it with a --no-ff merge
        dated *at*; the merge commit's sha."""
        main = git(self.checkout, 'symbolic-ref', '--short', 'HEAD')
        branch = f'side-{git(self.checkout, "rev-parse", "--short", "HEAD")}'
        git(self.checkout, 'checkout', '-q', '-b', branch)
        self._stage(files)
        _git_at(self.checkout, at - timedelta(days=1), *_IDENTITY, 'commit', '-q', '-m', f'{message} (branch)')
        git(self.checkout, 'checkout', '-q', main)
        _git_at(self.checkout, at, *_IDENTITY, 'merge', '-q', '--no-ff', '-m', message, branch)
        return git(self.checkout, 'rev-parse', 'HEAD')

    def _stage(self, files: Mapping[str, str]) -> None:
        for rel, content in files.items():
            target = self.checkout / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
            git(self.checkout, 'add', '--', rel)


def _git_at(root: Path, at: datetime, *args: str) -> None:
    """``git *args`` in *root* with author and committer dates *at*, confined as _scene_git.git confines it."""
    assert_isolated_git_repo(root)
    stamp = at.isoformat()
    env = {**git_env_with_ceiling(root), 'GIT_AUTHOR_DATE': stamp, 'GIT_COMMITTER_DATE': stamp}
    proc = subprocess.run(['git', *args], cwd=str(root), capture_output=True, env=env, text=True, check=False)
    assert proc.returncode == 0, f'git {" ".join(args)} failed: {proc.stderr.strip()}'


@dataclass(frozen=True)
class MergeVerifyRow:
    """One merge_verify event as runs.db holds it: when, which merge commit, whether it passed, and its task."""

    at: datetime
    merge_sha: str | None
    passed: bool = True
    task_id: str | None = None
    schedule: Mapping[str, object] | None = None


def _merge_verify_data(row: MergeVerifyRow) -> str:
    data: dict[str, object] = {'merge_sha': row.merge_sha, 'passed': row.passed}
    if row.schedule is not None:
        data['schedule'] = dict(row.schedule)
    return json.dumps(data)


def write_merge_verifies(runs_db: Path, rows: Sequence[MergeVerifyRow]) -> None:
    """Create *runs_db* with the real schema and insert *rows* as merge_verify events, in order, at their own times."""
    EventStore(runs_db, 'fixture')
    connection = sqlite3.connect(str(runs_db))
    try:
        connection.executemany(
            'INSERT INTO events (timestamp, run_id, task_id, event_type, data) VALUES (?, ?, ?, ?, ?)',
            [
                (
                    row.at.astimezone(UTC).isoformat(),
                    'fixture',
                    row.task_id,
                    EventType.merge_verify.value,
                    _merge_verify_data(row),
                )
                for row in rows
            ],
        )
        connection.commit()
    finally:
        connection.close()


def observed_pass_at(
    store: ObservationStore,
    spec: PassSpec,
    head: str,
    started_at: datetime,
    second: Mapping[str, Sequence[Record]] | None = None,
) -> Path:
    """*spec* written as an observed pass at *head* started at *started_at*; its run directory.

    When *second* is given, each of its modules ran and completed a second run that left its records
    as one worker's file, and the pass's record says so.
    """
    run_dir = observed_pass(store, dataclasses.replace(spec, head=head, started_at=started_at))
    if second is None:
        return run_dir
    for module, records in sorted(second.items()):
        directory = observation_dir(run_dir, PassRun.SECOND, module)
        directory.mkdir(parents=True, exist_ok=True)
        ObservationWriter(directory, header()).append(records)
    record = _record_in(store, run_dir)
    assert record.observation is not None
    second_run = SecondRun(tuple(_completed(module) for module in second), (), frozenset(second))
    observation = dataclasses.replace(record.observation, second=second_run)
    store.write_record(run_dir, dataclasses.replace(record, observation=observation))
    return run_dir


def plain_pass_at(
    store: ObservationStore,
    head: str,
    started_at: datetime,
    modules: Sequence[str],
    *,
    cpu: Mapping[str, CpuTimes] | None = None,
    incomplete: frozenset[str] = frozenset(),
) -> Path:
    """A plain pass of observe-run at *head*, each of *modules* completed unless in *incomplete*, with its CPU from
    *cpu* (one user second otherwise); usable while more than half complete. Its run directory."""
    run_dir = store.start_pass(started_at, Observed.NO)
    legs = tuple(
        _completed(module, (cpu or {}).get(module, _ONE_SECOND), completed=module not in incomplete)
        for module in modules
    )
    store.write_record(run_dir, PassRecord(head, Observed.NO, started_at, legs, writer=Writer.OBSERVE_RUN))
    return run_dir


_ONE_SECOND = CpuTimes(1.0, 0.0)


def _completed(module: str, cpu: CpuTimes = _ONE_SECOND, *, completed: bool = True) -> ModulePass:
    return ModulePass(module, cpu, EndedBy.EXIT if completed else EndedBy.TIMEOUT, completed)


def _record_in(store: ObservationStore, run_dir: Path) -> PassRecord:
    return next(stored.record for stored in store.passes() if stored.directory == run_dir)
