"""The probe's scratch checkout: landing_probe/scratch.py over a ProbeRepo (``_landing_probe_repo``)."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

import pytest
from _landing_probe_repo import TEST_MOD, ProbeRepo
from _orch_helpers import git_env_with_ceiling, wait_responsive
from shared.secret_env import POOL_TOKEN_PREFIX

from orchestrator.landing_probe.landing_diff import ModifiedTestFile
from orchestrator.landing_probe.scratch import ProvisionFailed, scratch_checkout

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

_TIMEOUT_S = 60.0


@pytest.fixture
def repo(tmp_path) -> ProbeRepo:
    return ProbeRepo(tmp_path / 'repo', {'.gitignore': '.venv/\n'})


@pytest.fixture
def parent(tmp_path) -> Path:
    path = tmp_path / 'scratch-parent'
    path.mkdir()
    return path


def _scratch(
    repo: ProbeRepo,
    parent: Path,
    provision_command: str = '',
    timeout_s: float = _TIMEOUT_S,
    env: dict[str, str] | None = None,
):
    return scratch_checkout(
        repo.root,
        parent=parent,
        provision_command=provision_command,
        env=env if env is not None else dict(os.environ),
        timeout_s=timeout_s,
    )


def _worktrees(repo: ProbeRepo) -> list[str]:
    listing = repo.git('worktree', 'list', '--porcelain')
    return [line.removeprefix('worktree ') for line in listing.splitlines() if line.startswith('worktree ')]


class TestCheckOut:
    async def test_the_tree_equals_the_commit_and_ignored_files_survive(self, repo, parent):
        base = repo.head()
        merged = repo.land('1', {'src/pkg/extra.py': 'X = 1\n'})
        async with _scratch(repo, parent) as checkout:
            await checkout.check_out(merged)
            assert (checkout.root / 'src/pkg/extra.py').read_text() == 'X = 1\n'
            (checkout.root / 'untracked.txt').write_text('left behind')
            (checkout.root / 'src/pkg/mod.py').write_text('edited in scratch')
            (checkout.root / '.venv').mkdir()
            (checkout.root / '.venv/marker').write_text('keep')

            await checkout.check_out(base)

            assert not (checkout.root / 'src/pkg/extra.py').exists()
            assert not (checkout.root / 'untracked.txt').exists()
            assert (checkout.root / 'src/pkg/mod.py').read_text() == repo.git('show', f'{base}:src/pkg/mod.py') + '\n'
            assert (checkout.root / '.venv/marker').read_text() == 'keep'

    async def test_each_checkout_runs_the_provision_command_in_the_scratch_root(self, repo, parent):
        command = 'mkdir -p .venv && pwd >> .venv/provisioned'
        async with _scratch(repo, parent, command) as checkout:
            await checkout.check_out(repo.head())
            await checkout.check_out(repo.head())
            lines = (checkout.root / '.venv/provisioned').read_text().splitlines()
        assert [Path(line).resolve() for line in lines] == [checkout.root.resolve()] * 2

    async def test_the_provision_command_sees_no_venv_selection_and_no_pool_token(self, repo, parent, tmp_path):
        planted_venv = tmp_path / 'orchestrator-venv'
        pool_token = f'{POOL_TOKEN_PREFIX}PLANTED'
        env = {
            **os.environ,
            'VIRTUAL_ENV': str(planted_venv),
            'PATH': f'{planted_venv / "bin"}{os.pathsep}{os.environ["PATH"]}',
            pool_token: 'planted-secret',
        }
        observed = tmp_path / 'observed.txt'
        command = (
            f'printf "%s\\n" "${{VIRTUAL_ENV:-unset}}" "${{PATH%%:*}}" "${{{pool_token}:-unset}}" > {observed}'
        )
        async with _scratch(repo, parent, command, env=env) as checkout:
            await checkout.check_out(repo.head())
        virtual_env, first_path_entry, token = observed.read_text().splitlines()
        assert virtual_env == 'unset'
        assert first_path_entry != str(planted_venv / 'bin')
        assert token == 'unset'

    async def test_a_failing_provision_command_raises_with_its_status_and_output(self, repo, parent):
        async with _scratch(repo, parent, 'echo boom-from-provision; exit 3') as checkout:
            with pytest.raises(ProvisionFailed) as raised:
                await checkout.check_out(repo.head())
        assert raised.value.returncode == 3
        assert 'boom-from-provision' in raised.value.output_tail

    @pytest.mark.timing(reason='a provision command that outlives its timeout is killed')
    async def test_a_provision_command_that_overruns_is_killed(self, repo, parent):
        async with _scratch(repo, parent, 'sleep 60', timeout_s=1.0) as checkout:
            with pytest.raises(ProvisionFailed) as raised:
                await checkout.check_out(repo.head())
        assert raised.value.timed_out


class TestRestoreBaseVersions:
    async def test_base_content_lands_at_the_merged_path(self, repo, parent):
        base = repo.head()
        edited = TEST_MOD.replace('assert value() == 1', 'assert value() >= 1')
        merged = repo.land(
            '2', {'tests/test_renamed.py': edited}, renames={'tests/test_mod.py': 'tests/test_renamed.py'},
        )
        async with _scratch(repo, parent) as checkout:
            await checkout.check_out(merged)
            await checkout.restore_base_versions(
                base, [ModifiedTestFile('tests/test_mod.py', 'tests/test_renamed.py', ('test_value',))],
            )
            assert (checkout.root / 'tests/test_renamed.py').read_text() == TEST_MOD
            assert not (checkout.root / 'tests/test_mod.py').exists()


class TestIsolation:
    async def test_the_scratch_is_its_own_repository_not_a_worktree(self, repo, parent):
        before = _worktrees(repo)
        async with _scratch(repo, parent) as checkout:
            await checkout.check_out(repo.head())
            common = subprocess.run(
                ['git', 'rev-parse', '--path-format=absolute', '--git-common-dir'],
                cwd=checkout.root, env=git_env_with_ceiling(checkout.root), capture_output=True, text=True,
                check=True,
            ).stdout.strip()
            assert Path(common).resolve().is_relative_to(parent.resolve())
            assert _worktrees(repo) == before
        assert _worktrees(repo) == before == [str(repo.root)]


class TestRemoval:
    async def test_a_normal_exit_leaves_the_parent_empty(self, repo, parent):
        async with _scratch(repo, parent) as checkout:
            await checkout.check_out(repo.head())
            assert list(parent.iterdir())
        assert list(parent.iterdir()) == []

    async def test_an_exception_in_the_body_leaves_the_parent_empty(self, repo, parent):
        with pytest.raises(RuntimeError, match='body failed'):
            async with _scratch(repo, parent) as checkout:
                await checkout.check_out(repo.head())
                raise RuntimeError('body failed')
        assert list(parent.iterdir()) == []

    async def test_cancelling_the_enclosing_task_leaves_the_parent_empty(self, repo, parent):
        entered = asyncio.Event()

        async def body() -> None:
            async with _scratch(repo, parent) as checkout:
                await checkout.check_out(repo.head())
                entered.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(body())
        await wait_responsive(entered.wait(), timeout=_TIMEOUT_S, label='scratch checkout entered')
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert list(parent.iterdir()) == []
