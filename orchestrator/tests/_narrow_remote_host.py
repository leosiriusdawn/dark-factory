"""Real narrow merge-gate decisions, and a remote host that runs them, for task 14033's tests.

:func:`seeded_decision` commits a change on top of a repo registering a ``pkg`` module (by default
``_narrow_gate_fixtures.py``'s) and asks ``verify.narrow_merge_gate_decision`` for its gate, so a
test handles the plan the dispatcher would really build rather than a hand-built one.

:class:`NarrowRemoteHost` is a remote verify host behind a REAL ``RemoteRunner``: its ssh
``verify-merge`` answer is computed by decoding the spec on its stdin and running
``verify_runner.run_merge_verify_on_worktree`` on a checkout of the pushed sha.
"""
from __future__ import annotations

import asyncio
import itertools
import subprocess
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml
from _gate_fixtures import gate_argv, gated_remote_runner
from _git_fixtures import RepoSeed, seed_repo
from _narrow_gate_fixtures import REGISTERED_MODULE, scene_config_with_registry
from shared.junit_cases import CaseOutcome, CaseTimingTable, JunitCase

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.leg_timings import LegCaseTimings
from orchestrator.narrow_gate_plan import NarrowGateDecision
from orchestrator.narrow_gate_wire import NarrowGateWire
from orchestrator.verify import VerifyResult, narrow_merge_gate_decision
from orchestrator.verify_cmd import ToolKind
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name
from orchestrator.verify_plan import planned_run_leg
from orchestrator.verify_runner import (
    MergeVerifySpec,
    RemoteRunner,
    result_to_json,
    run_merge_verify_on_worktree,
    spec_from_json,
)

DOCS_CHANGE = {'docs/x.md': 'x\n'}
COMMENTS_CHANGE = {'pkg/src/pkg/mod.py': '"""Module."""\n# a comment\nx = 1\n'}

# A module whose narrow docs plan really runs: a bare ``pytest`` (put on PATH by
# _verify_cache_fixtures.put_pytest_on_path, the launcher the verify path gives --junitxml) over
# its whole-tree guard family, one test.
RUNNABLE_GUARD = 'pkg/tests/test_guard.py'
RUNNABLE_MODULE: dict[str, str] = {
    'pkg/orchestrator.yaml': yaml.safe_dump({'test_command': 'pytest pkg/tests -q'}),
    'pkg/src/pkg/mod.py': '"""Module."""\nx = 1\n',
    RUNNABLE_GUARD: (
        'import pytest\n\npytestmark = pytest.mark.whole_tree_guard\n\n\n'
        'def test_the_tree_is_whole():\n    assert True\n'
    ),
}


def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-c', 'user.name=t', '-c', 'user.email=t@t', *args],
        cwd=repo, check=True, capture_output=True, text=True,
    ).stdout.strip()


@dataclass(frozen=True)
class SeededDecision:
    """A narrow decision, the repo it was decided over, and the commits it spans."""

    decision: NarrowGateDecision
    config: OrchestratorConfig
    repo: Path
    base_sha: str
    merge_sha: str


async def seeded_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: dict[str, str],
    *, module: Mapping[str, str] = REGISTERED_MODULE,
) -> SeededDecision:
    """The narrow merge gate's decision for *change* committed on the main of a repo seeded with *module*."""
    repo = seed_repo(tmp_path / 'repo', RepoSeed(
        files=(
            ('.gitignore', '.task/\n.pytest_cache/\n__pycache__/\ndata/\n'),
            ('README.md', '# Test\n'), ('docs/a.md', 'a\n'), *module.items(),
        ),
        message='Initial commit',
    ))
    # The autouse config isolation pins ORCH_PROJECT_ROOT to tmp_path, which outranks the yaml's
    # project_root; module discovery must walk the repo.
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
    base = _git(repo, 'rev-parse', 'HEAD')
    for path, text in change.items():
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text(text)
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-q', '-m', 'change')
    merge = _git(repo, 'rev-parse', 'HEAD')
    config = scene_config_with_registry(
        tmp_path / 'dark-factory-orchestrator.yaml', repo, git_config(),
        narrow_merge_gate={'enabled': True, 'docs_paths': ['docs/**']},
        verify_cold_preprovision_command='',
    )
    decision = await narrow_merge_gate_decision(repo, config, base_sha=base, merge_sha=merge)
    assert decision.resolution.is_narrow, decision
    return SeededDecision(decision, config, repo, base, merge)


def evidenced_verdict(wire: NarrowGateWire, *, passed: bool = True) -> VerifyResult:
    """A verdict on *wire*'s plan carrying its per-command evidence: plan identity, a unit per
    planned command, and a junit table with one executed case per pytest test leg."""
    commanded = [run for run in wire.plan.runs if run.cmd is not None]
    return VerifyResult(
        passed=passed, test_output='', lint_output='', type_output='',
        summary='All checks passed' if passed else 'Failures: 1 failed',
        category='passed' if passed else 'test_failure',
        failing_test_ids=[], skipped_test_ids=[],
        narrow_gate=wire.resolution, plan=wire.plan.to_dict(),
        units=tuple(
            VerifyUnit(
                module_leg_name(run.module_prefix, leg), UnitTier.MODULE, None,
                UnitOutcome.RAN_GREEN if passed else UnitOutcome.RAN_RED,
            )
            for run in commanded if (leg := planned_run_leg(run)) is not None
        ),
        case_timings=tuple(
            LegCaseTimings(run.module_prefix, None, CaseTimingTable(
                floor_secs=0.0, rows_below_floor=0,
                cases=(JunitCase('tests.test_guard', 'test_guard', 0.25, CaseOutcome.PASSED),),
            ))
            for run in commanded
            if run.cmd is not None and run.cmd.tool is ToolKind.PYTEST and planned_run_leg(run) is Leg.TEST
        ),
    )


RunScoped = Callable[..., Awaitable[VerifyResult]]


class NarrowRemoteHost:
    """A remote verify host over *repo*, reached through a real ``RemoteRunner`` (:attr:`runner`).

    Git pushes are answered. The ssh ``verify-merge`` decodes the spec on its stdin, records it in
    :attr:`specs`, checks *repo* out at the pushed sha (or at *checkout_sha*, standing for a
    host whose checkout is not the commit it was sent) and answers the verdict
    ``run_merge_verify_on_worktree`` gives there under *host_config*, recorded in
    :attr:`verdicts`. *run_scoped* defaults to the real ``verify.run_scoped_verification``;
    *answer* rewrites the verdict before it is sent, standing for a host that reports
    something other than what it ran.
    """

    def __init__(
        self,
        repo: Path,
        host_config: OrchestratorConfig,
        *,
        name: str = 'laptop',
        run_scoped: RunScoped | None = None,
        run_unscoped: Callable[..., Awaitable[Any]] | None = None,
        checkout_sha: str | None = None,
        answer: Callable[[VerifyResult], VerifyResult] | None = None,
    ) -> None:
        self.repo = repo
        self.host_config = host_config
        self.run_scoped = run_scoped
        self.run_unscoped = run_unscoped
        self.checkout_sha = checkout_sha
        self.answer = answer
        self.specs: list[MergeVerifySpec] = []
        self.verdicts: list[VerifyResult] = []
        self._checkouts = itertools.count()
        self.runner: RemoteRunner = gated_remote_runner(
            name, f'{name}.local', 'origin', str(repo),
            run=self._run, ssh_run=self._ssh_run, id_factory=lambda: 'narrow-remote',
        )

    @property
    def name(self) -> str:
        return self.runner.name

    async def _run(self, argv: list[str], *, cwd: Any = None) -> tuple[int, str, str]:
        if argv[0] != 'git':
            raise AssertionError(f'the narrow remote host answers verify-merge only; got {argv!r}')
        return 0, '', ''

    async def _ssh_run(self, argv: list[str], *, stdin_head: bytes) -> tuple[int, str, str]:
        command = gate_argv(argv[-1])
        if command[0] != 'verify-merge':
            raise AssertionError(f'the narrow remote host answers verify-merge only; got {command[:1]!r}')
        merge_sha = command[command.index('--sha') + 1]
        spec = spec_from_json(stdin_head.decode())
        self.specs.append(spec)
        verdict = await self.verify_on_checkout(spec, merge_sha)
        sent = verdict if self.answer is None else self.answer(verdict)
        return 0, result_to_json(sent), ''

    async def verify_on_checkout(self, spec: MergeVerifySpec, merge_sha: str) -> VerifyResult:
        """What this host's ``verify-merge`` computes for *spec* of *merge_sha*, recorded in :attr:`verdicts`."""
        worktree = await asyncio.to_thread(self._checkout, self.checkout_sha or merge_sha)
        verdict = await run_merge_verify_on_worktree(
            worktree, self.host_config, spec, merge_sha=merge_sha,
            run_scoped=self.run_scoped, run_unscoped=self.run_unscoped,
        )
        self.verdicts.append(verdict)
        return verdict

    def _checkout(self, sha: str) -> Path:
        worktree = self.repo.parent / f'remote-checkout-{next(self._checkouts)}'
        _git(self.repo, 'worktree', 'add', '-q', '--detach', str(worktree), sha)
        return worktree
