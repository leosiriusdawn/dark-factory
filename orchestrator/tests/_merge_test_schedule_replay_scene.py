"""The subset replay's scene (task 12428): a fixture main repository, a linked worktree of it, and the main
checkout's schedule store, runs.db and observation store, all built through public APIs.

Modules alpha and beta run `uv run --directory <m> pytest tests/ -q` through the `uv` shim of
_pytest_ignore_fixtures.py. alpha's tests/test_a.py fails only when tests/test_b.py is not collected.
Imports no test file and no merge-lane module.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import _pytest_ignore_fixtures as fixtures
import pytest
import yaml
from _git_fixtures import RepoSeed, seed_repo
from _scene_git import commit, git
from shared.lane_probe import NO_VERDICT_VARIABLE
from shared.project_layout import runs_db

from orchestrator.config import OrchestratorConfig, load_config
from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import FileClass, Mode, RunReason
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    MergeTestSelection,
    enumerate_test_files,
    enumeration_digest,
)
from orchestrator.merge_test_schedule.state import ScheduleStore, record_move, schedule_db_path
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    ModulePass,
    ObservationStore,
    Observed,
    PassRecord,
    Writer,
    store_of,
)

MOVED_AT = fixtures.T0 - timedelta(hours=1)
PLAIN_AT = fixtures.T0 - timedelta(minutes=30)
RUN_KEY = 'replayed-run-key-0001'
MERGE_VERIFY_MS = 42_500

#: The one test that fails only when alpha/tests/test_b.py is not collected.
SUBSET_ONLY = 'alpha::tests/test_a.py::test_a'
LEFT_OUT = ('alpha/tests/test_b.py', 'beta/tests/test_d.py')
#: A selection with no subset-only failure: test_a's flag-setter stays in.
GREEN_LEFT_OUT = ('alpha/tests/test_c.py', 'beta/tests/test_d.py')

#: The plain pass's module timings: (wall, cpu user, cpu system). gamma is not replayed.
PLAIN_MODULES = {'alpha': (4.0, 3.0, 1.0), 'beta': (6.0, 2.0, 0.5), 'gamma': (50.0, 9.0, 9.0)}

def _module_yaml(prefix: str) -> str:
    return yaml.safe_dump({'test_command': f'uv run --directory {prefix} pytest tests/ -q'})


FILES: Mapping[str, str] = {
    # data/ holds the main checkout's stores, which a commit made with `git add -A` must not take.
    '.gitignore': 'data/\n',
    'README.md': 'scene\n',
    'alpha/orchestrator.yaml': _module_yaml('alpha'),
    'beta/orchestrator.yaml': _module_yaml('beta'),
    'alpha/tests/test_a.py': fixtures.NEEDS_B_TEST,
    'alpha/tests/test_b.py': fixtures.SETS_FLAG_TEST,
    'alpha/tests/test_c.py': fixtures.recording_test('alpha/tests/test_c.py'),
    'beta/tests/test_d.py': fixtures.recording_test('beta/tests/test_d.py'),
    'beta/tests/test_e.py': fixtures.recording_test('beta/tests/test_e.py'),
}

#: Every test file of both modules: a selection that leaves all of them out runs no test.
EVERY_TEST_FILE = tuple(sorted(path for path in FILES if '/tests/' in path))


@dataclass
class ReplayScene:
    """The main checkout, the linked worktree used as config.project_root, and the replayed row."""

    tmp_path: Path
    main: Path
    worktree: Path
    marker: Path
    tip: str
    enumeration: tuple[str, ...]
    schedule: dict[str, object] = field(default_factory=lambda: {'mode': 'log', 'replay_runs_per_day': 2})

    @property
    def store(self) -> ScheduleStore:
        return ScheduleStore(schedule_db_path(self.main))

    @property
    def git(self) -> GitCli:
        return GitCli(self.main, 'main')

    @property
    def config_path(self) -> Path:
        return self.tmp_path / 'dark-factory-orchestrator.yaml'

    def write_config(self, **schedule: object) -> Path:
        """The scene's config yaml, its merge_test_schedule section updated by *schedule*."""
        self.schedule.update(schedule)
        self.config_path.write_text(yaml.safe_dump({
            'project_root': str(self.worktree),
            'merge_verify_breadth': 'full',
            'verify_cold_preprovision_command': '',
            'git': {'worktree_dir': str(self.tmp_path / 'replay-trees')},
            'merge_test_schedule': dict(self.schedule),
        }))
        return self.config_path

    def config(self, **schedule: object) -> OrchestratorConfig:
        config = load_config(self.write_config(**schedule))
        assert Path(config.project_root) == self.worktree
        return config

    def selection(self, tip: str, left_out: Iterable[str], *, digest: str | None = None) -> MergeTestSelection:
        """A selection over *tip*'s enumeration leaving *left_out* out."""
        enumeration = enumerate_test_files(self._tree(tip))
        out = frozenset(left_out)
        assert out <= set(enumeration), out - set(enumeration)
        return MergeTestSelection(
            tip_commit=tip, cursor=1, fit_id=1,
            enumeration_digest=enumeration_digest(enumeration) if digest is None else digest,
            decisions=tuple(
                FileDecision(path=path, cls=FileClass.REST, run=None if path in out else RunReason.VALUE,
                             value=0.0, seconds=1.0)
                for path in enumeration
            ),
            trimmed=0,
        )

    async def move(
        self, tip: str, run_key: str, *, mode: Mode = Mode.LOG, left_out: Iterable[str] | None = LEFT_OUT,
        moved_from: str | None = None, digest: str | None = None, now: datetime = MOVED_AT,
    ) -> None:
        """Record main's move to *tip* as a landing records it; *left_out* None is a landing with no selection."""
        selection = None if left_out is None else self.selection(tip, left_out, digest=digest)
        await record_move(
            self.store, self.git, tip, members=1, run_key=run_key, mode=mode, selection=selection,
            now=now, config=MergeTestScheduleConfig(), moved_from=moved_from,
        )

    def verdict(self, merge_sha: str, run_key: str, *, passed: bool = True, duration_ms: int = MERGE_VERIFY_MS) -> None:
        """A merge_verify row in the main checkout's runs.db, as verify_runner.py emits one."""
        row = EventStore(runs_db(self.main), run_id='replay-scene').emit(
            EventType.merge_verify, task_id='1',
            data={'merge_sha': merge_sha, 'passed': passed, 'duration_ms': duration_ms,
                  'schedule': {'mode': 'log', 'status': 'planned', 'run_key': run_key}},
        )
        assert row is not None

    def plain_pass(self, *, at: datetime = PLAIN_AT, modules: Mapping[str, tuple[float, float, float]] = PLAIN_MODULES):
        """A plain pass of observe-run in the main checkout's observation store."""
        store = self.observation_store
        record = PassRecord(
            self.tip, Observed.NO, at,
            tuple(
                ModulePass(name, CpuTimes(user, system), EndedBy.EXIT, True, wall_seconds=wall)
                for name, (wall, user, system) in modules.items()
            ),
            writer=Writer.OBSERVE_RUN,
        )
        store.write_record(store.new_run_directory(at), record)

    @property
    def observation_store(self) -> ObservationStore:
        store = store_of(self.worktree)
        assert isinstance(store, ObservationStore), store
        return store

    def advance_main(self, text: str) -> str:
        """A new commit on main that changes no test file."""
        return self.commit_on_main(f'advance {text}', {'README.md': f'{text}\n'})

    def commit_on_main(self, message: str, files: Mapping[str, str]) -> str:
        """A new commit on main writing *files*; its sha."""
        return commit(self.main, message, dict(files))

    def recorded(self) -> set[str]:
        return fixtures.recorded(self.marker)

    def _tree(self, tip: str) -> Mapping[str, str]:
        entries = self.git.tree_entries(tip)
        assert entries is not None
        return entries


async def build_scene(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, left_out: Iterable[str] = LEFT_OUT,
    verdict_passed: bool = True, plain_pass: bool = True, digest: str | None = None,
) -> ReplayScene:
    """The replay scene with its one replayable row: the move to main's head, its passed verdict, a plain pass.

    The lane's no-verdict handshake is removed from the environment, so a scene run inside a lane detect stays hermetic.
    """
    monkeypatch.delenv(NO_VERDICT_VARIABLE, raising=False)
    main = tmp_path / 'main'
    seed_repo(main, RepoSeed(files=tuple(sorted(FILES.items())), message='init'))
    worktree = tmp_path / 'lane'
    git(main, 'worktree', 'add', '-q', '-b', 'lane', str(worktree), 'main')
    marker = tmp_path / 'marker.txt'
    fixtures.install_fixture_env(monkeypatch, tmp_path / 'bin', marker)
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(worktree))
    tip = git(main, 'rev-parse', 'HEAD')
    scene = ReplayScene(
        tmp_path=tmp_path, main=main, worktree=worktree, marker=marker, tip=tip,
        enumeration=enumerate_test_files(GitCli(main, 'main').tree_entries(tip) or {}),
    )
    await scene.move(tip, RUN_KEY, left_out=left_out, digest=digest)
    scene.verdict(tip, RUN_KEY, passed=verdict_passed)
    if plain_pass:
        scene.plain_pass()
    scene.write_config()
    return scene
