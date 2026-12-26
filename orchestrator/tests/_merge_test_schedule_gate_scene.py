"""A real-git scene for the merge test schedule at the merge gate (plans/rotating-merge-test-schedule-prd.md §7).

One scene is a throwaway repository with three modules, ``a``, ``b`` and the gate-only ``tests/repo_guards``, a
config in a given schedule mode with a fit written to the scene's store, and the lane's public entry,
``merge_lane/post_merge_verify.py::run_post_merge_verify``. A "merge" is a commit on a detached worktree built on a
given commit, so trees can be stacked; a landing fast-forwards main and records the move through
``record.record_landing``. Verdicts come from ``_merge_lane_fakes.FakeVerifier`` scripts built per module.

It imports ``merge_lane`` modules, so the merge-lane ratchet counts its private reads: it makes none.
"""
from __future__ import annotations

import asyncio
import dataclasses
import itertools
import json
import sqlite3
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import FakeRemoteRunner, FakeVerifier, VerifyScript
from _merge_test_schedule_fit import model_fit
from _scene_git import commit, git
from escalation.queue import EscalationQueue
from shared.branch_names import QueuedBranch
from shared.run_events import EventType

from orchestrator import verify_runner
from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.post_merge_verify import run_post_merge_verify
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_test_schedule.model import Mode, RunReason
from orchestrator.merge_test_schedule.plan import enumerate_test_files, excluded_from_bits
from orchestrator.merge_test_schedule.record import (
    ScheduledDispatch,
    ScheduleLanding,
    ScheduleTree,
    record_landing,
)
from orchestrator.merge_test_schedule.run_reason_code import (
    RUN_REASONS_FIELD,
    FileRunCode,
    decode_run_reasons,
)
from orchestrator.merge_test_schedule.state import (
    BoundCheck,
    ScheduleStore,
    schedule_db_path,
    write_model_fit,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import Leg, module_leg_unit

A, B, GUARDS = 'a', 'b', 'tests/repo_guards'
PREFIXES = (A, B, GUARDS)
A_FILES = tuple(f'a/tests/test_a{i}.py' for i in range(6))
B_FILES = tuple(f'b/tests/test_b{i}.py' for i in range(6))
GUARD_FILES = ('tests/repo_guards/test_guard.py',)
TEST_FILES = tuple(sorted((*A_FILES, *B_FILES, *GUARD_FILES)))
A_CONFTEST = 'a/conftest.py'

#: Every file runs far longer than any stake, so a file with coverage runs only when something forces it.
SLOW_SECONDS = 1e6


def _test_body(path: str) -> str:
    return f'def test_{Path(path).stem}(): pass\n'


SEED_FILES: Mapping[str, str] = {
    **{path: _test_body(path) for path in TEST_FILES},
    A_CONFTEST: '# a conftest\n',
    'a/src/x.py': 'X = 1\n',
    'uv.lock': 'lock 0\n',
    'README.md': '# scene\n',
}


def scene_modules(test_command: str = 'true') -> list[ModuleConfig]:
    return [ModuleConfig(prefix=prefix, test_command=test_command) for prefix in PREFIXES]


def green(modules: Iterable[str] = PREFIXES, summary: str = 'green') -> VerifyResult:
    """A passing verify whose module test legs all ran green."""
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary=summary,
        units=tuple(module_leg_unit(module, Leg.TEST, 0) for module in modules),
    )


def red(failing: Mapping[str, Sequence[str]], modules: Iterable[str] = PREFIXES) -> VerifyResult:
    """A test-failure red: each module in *failing* red on the named repo-relative files, every other one green.

    Each failing id names its file relative to its module, as a junit or pytest node id does.
    """
    by_module = {
        module: [f'{path[len(module) + 1:]}::test_{Path(path).stem}' for path in paths]
        for module, paths in failing.items()
    }
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='red', category='test_failure',
        units=tuple(module_leg_unit(module, Leg.TEST, 1 if module in failing else 0) for module in modules),
        failing_test_ids=[test_id for ids in by_module.values() for test_id in ids],
        failing_test_ids_by_module=by_module,
    )


def answering(result: VerifyResult, **script: Any) -> FakeVerifier:
    return FakeVerifier(VerifyScript(result=result, **script))


def _git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees',
        push_after_advance=False,
    )


@dataclasses.dataclass(frozen=True)
class Merged:
    """One request's merge: its worktree at *merge_sha*, built on *onto*, and the request."""

    task_id: str
    req: MergeRequest
    merge_wt: Path
    merge_sha: str
    onto: str
    changed: tuple[str, ...]


@dataclasses.dataclass(frozen=True)
class Verified:
    """What one gate verify answered: its outcome, and the verdict the lane was handed, None if it raised."""

    merged: Merged
    outcome: MergeOutcome | None
    result: VerifyResult | None

    @property
    def dispatch(self) -> ScheduledDispatch | None:
        return None if self.result is None else self.result.schedule_dispatch

    @property
    def verdict(self) -> VerifyResult:
        assert self.result is not None, 'the verify delivered no verdict'
        return self.result

    @property
    def scheduled(self) -> ScheduledDispatch:
        dispatch = self.dispatch
        assert dispatch is not None, 'the verdict carries no schedule dispatch'
        return dispatch


@dataclasses.dataclass
class GateScene:
    root: Path
    work: Path
    config: OrchestratorConfig
    git_ops: GitOps
    modules: list[ModuleConfig]
    events: EventStore
    escalations: EscalationQueue
    worktree_serial: itertools.count = dataclasses.field(default_factory=itertools.count)

    # --- the repository -------------------------------------------------------------------------------------

    def head(self) -> str:
        return git(self.root, 'rev-parse', 'main')

    def commit_on_main(self, files: Mapping[str, str], message: str = 'direct') -> str:
        """A commit straight onto main, the way an advance the lane did not make lands."""
        return commit(self.root, message, dict(files))

    def merge(self, task_id: str, files: Mapping[str, str], *, onto: str | None = None) -> Merged:
        """Task *task_id*'s merge: *files* committed on a detached worktree at *onto* (main's head by default)."""
        base = self.head() if onto is None else onto
        merge_wt = self.work / f'_merge-{task_id}-{next(self.worktree_serial)}'
        git(self.root, 'worktree', 'add', '-q', '--detach', str(merge_wt), base)
        sha = commit(merge_wt, f'merge {task_id}', dict(files))
        req = MergeRequest(
            task_id=task_id,
            branch=QueuedBranch.parse(f'task/{task_id}', self.config.git.branch_prefix),
            worktree=merge_wt,
            pre_rebased=False,
            task_files=sorted(files),
            module_configs=list(self.modules),
            config=self.config,
            result=_placeholder_future(),
        )
        return Merged(task_id, req, merge_wt, sha, base, tuple(sorted(files)))

    def tree(self, merged: Merged, *, built_on: Sequence[Merged] = (), extra_members: int = 0) -> TestedTree:
        """The tested tree of *merged*: built-on members first, then *extra_members* built-on stand-ins, then its own.

        Its root is the main commit under the lowest merge.
        """
        lowest = built_on[0] if built_on else merged
        below = tuple(
            TreeMember(request_id=f'req-{m.task_id}', task_id=m.task_id, merge_commit=m.merge_sha, tip=None, own=False)
            for m in built_on
        )
        stand_ins = tuple(
            TreeMember(request_id=f'req-extra-{i}', task_id=f'extra-{i}', merge_commit=merged.merge_sha, tip=None,
                       own=False)
            for i in range(extra_members)
        )
        own = TreeMember(request_id=f'req-{merged.task_id}', task_id=merged.task_id, merge_commit=merged.merge_sha,
                         tip=None, own=True)
        return TestedTree(base_commit=merged.onto, root_commit=lowest.onto, members=(*below, *stand_ins, own))

    # --- the gate -------------------------------------------------------------------------------------------

    async def verify(
        self,
        merged: Merged,
        verifier: FakeVerifier,
        *,
        tree: TestedTree | None = None,
        live_trees: Iterable[TestedTree] = (),
        no_tree: bool = False,
        runner: Any = None,
    ) -> Verified:
        """``run_post_merge_verify`` on *merged*, with its tested tree (its own one-member tree by default)."""
        tested = None if no_tree else (tree or self.tree(merged))
        delivered: list[VerifyResult] = []
        outcome = await run_post_merge_verify(
            self.git_ops, merged.req, merged.merge_wt,
            timeouts={}, enospc_retries={}, max_timeouts=3, max_enospc=1,
            verifier=verifier, event_store=self.events, escalation_queue=self.escalations,
            merge_sha=merged.merge_sha, runner=runner,
            verdict_sink=lambda _facts, verify: delivered.append(verify),
            schedule_tree=None if tested is None else ScheduleTree.of(tested, [tested, *live_trees]),
        )
        return Verified(merged, outcome, delivered[-1] if delivered else None)

    async def land(self, verified: Verified | Merged, *, members: int = 1) -> BoundCheck | None:
        """Fast-forward main to the verified merge and record that one move."""
        merged = verified.merged if isinstance(verified, Verified) else verified
        dispatch = verified.dispatch if isinstance(verified, Verified) else None
        moved_from = self.head()
        git(self.root, 'merge', '-q', '--ff-only', merged.merge_sha)
        return await self.record(dispatch, merged.merge_sha, moved_from=moved_from, members=members,
                                 task_id=merged.task_id)

    async def move(self, *, dispatch: ScheduledDispatch | None = None, members: int = 1, tag: str = '') -> str:
        """One recorded move of main: a commit touching no test file, landed through ``record_landing``."""
        moved_from = self.head()
        tip = self.commit_on_main({'README.md': f'# scene {moved_from} {tag}\n'}, 'move')
        await self.record(dispatch, tip, moved_from=moved_from, members=members, task_id='mover')
        return tip

    async def record(
        self, dispatch: ScheduledDispatch | None, tip: str, *, moved_from: str | None, members: int, task_id: str,
    ) -> BoundCheck | None:
        return await record_landing(
            self.config,
            ScheduleLanding(dispatch=dispatch, tip_commit=tip, moved_from=moved_from, members=members,
                            task_id=task_id),
            event_store=self.events, escalation_queue=self.escalations, now=datetime.now(UTC),
        )

    # --- what was recorded ----------------------------------------------------------------------------------

    @property
    def store(self) -> ScheduleStore:
        return ScheduleStore(schedule_db_path(self.root))

    def merge_verify_rows(self) -> list[dict[str, Any]]:
        return self.events.fetch_events_by_type(EventType.merge_verify)

    def block(self) -> dict[str, Any]:
        """The newest merge_verify row's schedule block."""
        return self.merge_verify_rows()[-1]['data']['schedule']

    def enumeration(self, commit_sha: str) -> tuple[str, ...]:
        return enumerate_test_files(git(self.root, 'ls-tree', '-r', '--name-only', commit_sha).splitlines())

    def reasons(self, block: Mapping[str, Any], commit_sha: str) -> Mapping[str, FileRunCode]:
        decoded = decode_run_reasons(block[RUN_REASONS_FIELD], block['enumeration_digest'],
                                     self.enumeration(commit_sha))
        assert isinstance(decoded, Mapping), decoded
        return decoded

    def run_of(self, block: Mapping[str, Any], commit_sha: str) -> dict[str, RunReason | None]:
        return {path: code.reason for path, code in self.reasons(block, commit_sha).items()}

    def excluded(self, block: Mapping[str, Any], commit_sha: str) -> frozenset[str]:
        decoded = excluded_from_bits(block['excluded_bits'], block['enumeration_digest'], self.enumeration(commit_sha))
        assert isinstance(decoded, frozenset), decoded
        return decoded

    def coverage(self) -> dict[str, str]:
        return dict(self._query('SELECT path, covered_commit FROM file_coverage'))

    def moves(self) -> list[tuple[str, int, str | None]]:
        return [tuple(row) for row in self._query('SELECT tip_commit, members, run_key FROM main_move ORDER BY seq')]

    def _query(self, sql: str) -> list[tuple[Any, ...]]:
        path = self.store.path
        if not path.exists():
            return []
        conn = sqlite3.connect(f'{path.as_uri()}?mode=ro', uri=True)
        try:
            return conn.execute(sql).fetchall()
        finally:
            conn.close()


def _placeholder_future() -> asyncio.Future[MergeOutcome]:
    return asyncio.get_running_loop().create_future()


async def open_gate_scene(
    tmp_path: Path,
    *,
    mode: str = 'log',
    seconds: Mapping[str, float] | Callable[[str], float] | None = None,
    fit: bool = True,
    test_command: str = 'true',
    **config_fields: Any,
) -> GateScene:
    """A fresh scene in *mode*; with *fit*, a model fit timing every file at *seconds* (``SLOW_SECONDS`` by default)."""
    root = seed_repo(tmp_path / 'repo', RepoSeed(files=tuple(sorted(SEED_FILES.items())), message='init'))
    work = tmp_path / 'work'
    work.mkdir(parents=True)
    config = OrchestratorConfig(
        project_root=root, git=_git_config(),
        escalate_preexisting_main_break=config_fields.pop('escalate_preexisting_main_break', False),
        verify_cross_check_remote_green=False,
        merge_test_schedule=MergeTestScheduleConfig(mode=Mode(mode)),
        **config_fields,
    )
    scene = GateScene(
        root=root, work=work, config=config, git_ops=GitOps(_git_config(), root),
        modules=scene_modules(test_command), events=EventStore(work / 'runs.db', run_id='gate-scene'),
        escalations=EscalationQueue(work / 'escalations'),
    )
    if fit:
        timing = seconds if callable(seconds) else (lambda path: (seconds or {}).get(path, SLOW_SECONDS))
        await write_model_fit(scene.store, model_fit(seconds={path: timing(path) for path in TEST_FILES}),
                              {'file_runs': 0})
    return scene


class RoundTripRemote(FakeRemoteRunner):
    """A remote host that verifies through the remote entry, on its own checkout, after a spec JSON round trip.

    It records each spec it was handed and the module prefixes its ``run_scoped`` was given.
    """

    def __init__(self, scene: GateScene, verdict: Callable[[Sequence[str]], VerifyResult] = green) -> None:
        super().__init__('laptop')
        self.scene = scene
        self.verdict = verdict
        self.specs: list[verify_runner.MergeVerifySpec] = []
        self.scoped_modules: list[tuple[str, ...]] = []

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.calls.append(merge_sha)
        received = verify_runner.spec_from_json(verify_runner.spec_to_json(spec))
        self.specs.append(received)
        checkout = self.scene.work / f'remote-{len(self.calls)}'
        git(self.scene.root, 'worktree', 'add', '-q', '--detach', str(checkout), merge_sha)

        async def run_scoped(_worktree, _config, module_configs, *_args, **_kwargs) -> VerifyResult:
            prefixes = tuple(module.prefix for module in module_configs)
            self.scoped_modules.append(prefixes)
            return self.verdict(prefixes)

        return await verify_runner.run_merge_verify_on_worktree(
            checkout, self.scene.config, received, merge_sha=merge_sha,
            run_scoped=run_scoped, run_unscoped=FakeVerifier().run_unscoped_typechecks,
        )


def rows_json(block: Mapping[str, Any]) -> Any:
    """*block* as it reads back from an event row."""
    return json.loads(json.dumps(block))
