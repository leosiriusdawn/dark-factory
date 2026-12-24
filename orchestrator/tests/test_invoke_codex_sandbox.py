"""A sandboxed codex child's env and confinement, driven through invoke_agent(backend='codex').

The env half pins where codex keeps its sqlite state. The confinement half
(task 15129) pins that a read-only role under an outer sandbox runs codex's
bypass inside a cell that grants no tree write, and keeps ``-s read-only``
when nothing wraps it (plans/os-sandbox-codex-home-writer-audit.md
§Read-only roles in a cell).
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from _var_tmp_scratch import var_tmp_scratch_dir
from shared.cli_result import SubprocessResult
from shared.sandbox import landlock
from shared.testing_sandbox import fake_sandbox_probes

from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.invoke import invoke_agent
from orchestrator.agents.roles import ARCHITECT, IMPLEMENTER
from orchestrator.agents.write_set import compute_write_set, ensure_sandbox_dirs

_SQLITE_VARS = ('CODEX_SQLITE_HOME', 'SQLITE_TMPDIR')


def _runner() -> AsyncMock:
    return AsyncMock(return_value=SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=1))


async def _spawned_env(cwd: Path, sandbox_modules: list[str] | None) -> dict[str, str]:
    run = _runner()
    await invoke_agent(
        prompt='p', system_prompt='s', cwd=cwd, model='gpt-6-astra', backend='codex',
        sandbox_modules=sandbox_modules, runner=run,
    )
    return run.call_args.args[2]


@pytest.mark.asyncio
class TestCodexSandboxEnv:
    async def test_a_sandboxed_codex_keeps_its_sqlite_state_and_temp_in_the_worktree_task_dir(
        self, tmp_path: Path,
    ):
        sandbox_dispatch.set_backend('none')

        env = await _spawned_env(tmp_path, [])

        expected = str(tmp_path / '.task' / 'codex-sqlite')
        assert env['CODEX_SQLITE_HOME'] == expected
        assert env['SQLITE_TMPDIR'] == expected

    async def test_an_unsandboxed_codex_keeps_codexs_default_sqlite_home(
        self, tmp_path: Path, monkeypatch,
    ):
        for var in _SQLITE_VARS:
            monkeypatch.delenv(var, raising=False)

        env = await _spawned_env(tmp_path, None)

        assert not set(_SQLITE_VARS) & env.keys()


_BYPASS = '--dangerously-bypass-approvals-and-sandbox'


class _Lane:
    """A hand-built linked worktree (no real git): the lane, its common git dir and the extras a cell gets."""

    def __init__(self, base: Path) -> None:
        base = base.resolve()
        self.common_git = base / 'common' / '.git'
        self.git_dirs = [
            self.common_git / 'objects',
            self.common_git / 'refs' / 'heads' / 'task',
            self.common_git / 'logs' / 'refs' / 'heads' / 'task',
            self.common_git / 'worktrees' / 'lane',
        ]
        for git_dir in self.git_dirs:
            git_dir.mkdir(parents=True)
        self.root = base / 'lane'
        self.root.mkdir()
        (self.root / '.git').write_text(f'gitdir: {self.common_git / "worktrees" / "lane"}\n')
        self.meta = base / '.task-meta' / 'lane'
        self.meta.mkdir(parents=True)
        self.extras = [str(self.root), *(str(d) for d in self.git_dirs), str(self.meta), '/tmp']


async def _spawned_argv(lane: _Lane, role, sandbox_modules: list[str] | None) -> list[str]:
    run = _runner()
    await invoke_agent(
        prompt='p', system_prompt='s', cwd=lane.root, model='gpt-6-astra', backend='codex',
        allowed_tools=role.allowed_tools, disallowed_tools=role.disallowed_tools,
        sandbox_modules=sandbox_modules, sandbox_extras=lane.extras, runner=run,
    )
    return run.call_args.args[0]


def _writable(argv: list[str]) -> list[str]:
    return [argv[i + 1] for i, token in enumerate(argv) if token == '--writable']


@pytest.mark.asyncio
class TestCodexConfinementInACell:
    """Task 15129: codex's own read-only sandbox cannot nest in a landlock cell, so the cell enforces it."""

    async def test_a_read_only_role_under_landlock_bypasses_codex_inside_a_cell_without_tree_grants(
        self, tmp_path: Path, monkeypatch,
    ):
        fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
        sandbox_dispatch.set_backend('landlock')
        lane = _Lane(tmp_path)

        argv = await _spawned_argv(lane, ARCHITECT, [])

        assert _BYPASS in argv
        assert 'read-only' not in argv
        assert _writable(argv) == [str(lane.root / '.task'), str(lane.meta), '/tmp']

    async def test_a_writing_role_under_landlock_keeps_every_extra(self, tmp_path: Path, monkeypatch):
        fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
        sandbox_dispatch.set_backend('landlock')
        lane = _Lane(tmp_path)

        argv = await _spawned_argv(lane, IMPLEMENTER, [])

        assert _BYPASS in argv
        assert _writable(argv) == [str(lane.root / '.task'), *lane.extras]

    async def test_a_read_only_role_nothing_wraps_keeps_codexs_read_only_sandbox(
        self, tmp_path: Path, monkeypatch,
    ):
        fake_sandbox_probes(monkeypatch, landlock_ok=False, bwrap_ok=False)
        sandbox_dispatch.set_backend('landlock')
        lane = _Lane(tmp_path)

        argv = await _spawned_argv(lane, ARCHITECT, [])

        assert argv[0] == 'codex'
        assert _BYPASS not in argv
        assert argv[argv.index('-s') + 1] == 'read-only'

    async def test_a_read_only_role_gets_no_module_grant(self, tmp_path: Path, monkeypatch):
        fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
        sandbox_dispatch.set_backend('landlock')
        lane = _Lane(tmp_path)

        argv = await _spawned_argv(lane, ARCHITECT, ['shared'])

        assert str(lane.root / 'shared') not in _writable(argv)
        assert _writable(argv) == [str(lane.root / '.task'), str(lane.meta), '/tmp']

    async def test_one_dispatch_resolves_the_backend_once_for_the_argv_and_the_wrap(
        self, tmp_path: Path, monkeypatch,
    ):
        """A second resolution could disagree with the first and leave a read-only role bypassed with no wrap."""
        probe_calls: list[bool] = []

        def landlock_once() -> bool:
            probe_calls.append(not probe_calls)
            return probe_calls[-1]

        fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
        monkeypatch.setattr(landlock, 'is_landlock_available', landlock_once)
        sandbox_dispatch.set_backend('landlock')
        lane = _Lane(tmp_path)

        argv = await _spawned_argv(lane, ARCHITECT, [])

        assert probe_calls == [True]
        assert argv[0] != 'codex'
        assert argv[argv.index('--') + 1] == 'codex'
        assert _BYPASS in argv
        assert _writable(argv) == [str(lane.root / '.task'), str(lane.meta), '/tmp']


@pytest.fixture
def real_lane():
    """A real repo plus a `git worktree add` lane under /var/tmp, removed afterwards.

    Skips without landlock or a writable /var/tmp, and fails instead under
    DF_REQUIRE_SANDBOX_TESTS=1.
    """
    if skip_without_landlock():
        pytest.skip(LANDLOCK_SKIP_REASON)
    base = var_tmp_scratch_dir('codex-cell-15129-')
    try:
        repo = base / 'repo'
        lane = base / 'lane'
        git = ['git', '-c', 'user.name=t', '-c', 'user.email=t@t', '-c', 'init.defaultBranch=main']
        subprocess.run([*git, 'init', '-q', str(repo)], check=True)
        (repo / 'f.txt').write_text('x\n')
        subprocess.run([*git, '-C', str(repo), 'add', 'f.txt'], check=True)
        subprocess.run([*git, '-C', str(repo), 'commit', '-qm', 'init'], check=True)
        subprocess.run(
            [*git, '-C', str(repo), 'worktree', 'add', '-q', '-b', 'task/15129', str(lane)], check=True,
        )
        yield base, lane
    finally:
        shutil.rmtree(base, ignore_errors=True)


_PROBE = (
    'git status --porcelain >/dev/null 2>&1; echo "git=$?"; '
    'touch probe 2>/dev/null; echo "tree=$?"; '
    'touch .task/probe 2>/dev/null; echo "task=$?"'
)


@pytest.mark.medium
@pytest.mark.asyncio
async def test_a_read_only_codex_cell_runs_git_status_and_denies_worktree_writes(real_lane, monkeypatch):
    """In-repo form of "the model can run git status in the cell, cannot write the worktree, and codex's .task state stays writable"."""
    base, lane = real_lane
    write_set = compute_write_set(lane, task_id='15129', home=base / 'home')
    ensure_sandbox_dirs(write_set)
    sandbox_dispatch.set_backend('landlock')
    outcome: dict[str, str] = {}

    def run_probe(argv, cwd, env, **_kwargs) -> SubprocessResult:
        separator = argv.index('--')
        assert argv[separator + 1] == 'codex'
        probe = subprocess.run(
            [*argv[:separator + 1], 'sh', '-c', _PROBE], cwd=cwd, env=env,
            capture_output=True, text=True, check=False,
        )
        for line in probe.stdout.split():
            key, _, value = line.partition('=')
            outcome[key] = value
        return SubprocessResult(stdout='', stderr=probe.stderr, returncode=probe.returncode, duration_ms=1)

    await invoke_agent(
        prompt='p', system_prompt='s', cwd=lane, model='gpt-6-astra', backend='codex',
        allowed_tools=ARCHITECT.allowed_tools, disallowed_tools=ARCHITECT.disallowed_tools,
        sandbox_modules=[], sandbox_extras=[str(p) for p in write_set.writable_paths()],
        runner=AsyncMock(side_effect=run_probe),
    )

    assert outcome.get('git') == '0', outcome
    assert outcome.get('tree') not in (None, '0'), outcome
    assert not (lane / 'probe').exists()
    assert outcome.get('task') == '0', outcome
