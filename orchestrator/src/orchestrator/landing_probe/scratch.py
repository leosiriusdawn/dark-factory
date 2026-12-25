"""A scratch checkout of a project, for running one landing's pre-edit tests against its landed source.

``scratch_checkout`` makes a temporary directory under *parent* holding a
``git clone --shared --no-checkout`` of the project: a separate repository that
borrows the project's objects through alternates, never a ``git worktree add``,
so the project's worktree list is untouched. Inside it, ``check_out(sha)`` makes
the tree equal that commit (``git clean`` without ``-x``, so ignored files such
as a ``.venv`` survive between landings and a re-sync is cheap), then runs the
provision command. A provision command that fails or overruns raises
``ProvisionFailed``: fail-closed, unlike
``orchestrator/src/orchestrator/offline_lane_runs.py::provision_worktree``,
because a landing probed in an unprovisioned tree would record environment
errors as test outcomes. The provision command runs with *env* less the
interpreter selection and account pool (``shared/src/shared/python_env.py``,
``shared/src/shared/secret_env.py``), so a command such as ``uv pip install``
or a bare ``pip`` cannot reach the caller's own venv. On exit, however the body
ends, cancellation included, the directory is removed, ``work_dir`` with it.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import tempfile
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path

from shared.asyncio_tasks import await_all_through_cancels
from shared.git_async import run_git
from shared.proc_group import spawn_group_leader, terminate_process_group
from shared.python_env import without_python_env_selection
from shared.quality_series.git_lines import git_output
from shared.secret_env import without_account_pool
from shared.verify_admission import nice_prefix

from orchestrator.landing_probe.landing_diff import ModifiedTestFile
from orchestrator.tree_removal import remove_tree

__all__ = ['ProvisionFailed', 'ScratchCheckout', 'ScratchGitFailed', 'remove_tree_through_cancels', 'scratch_checkout']

_OUTPUT_TAIL_CHARS = 2000
_DRAIN_AFTER_KILL_S = 5.0


class ScratchGitFailed(Exception):
    """A git command building or resetting the scratch checkout failed or timed out."""


class ProvisionFailed(Exception):
    """The provision command exited non-zero or outlived its timeout."""

    def __init__(self, returncode: int | None, output_tail: str, *, timed_out: bool) -> None:
        self.returncode = returncode
        self.output_tail = output_tail
        self.timed_out = timed_out
        what = 'timed out' if timed_out else f'exited {returncode}'
        super().__init__(f'provision command {what}; output tail: {output_tail[-500:]}')


class ScratchCheckout:
    """The scratch repository at ``root``; build it with ``scratch_checkout``.

    ``work_dir`` holds the repository and is the place for a caller's private
    files: it is removed with the checkout.
    """

    def __init__(
        self, root: Path, *, work_dir: Path, provision_command: str, env: Mapping[str, str], timeout_s: float,
    ) -> None:
        self.root = root
        self.work_dir = work_dir
        self._provision_command = provision_command
        self._env = without_account_pool(without_python_env_selection(env))
        self._timeout_s = timeout_s

    async def check_out(self, sha: str) -> None:
        """Make the tree equal *sha*, keeping ignored files, then run the provision command."""
        await _git(self.root, ('checkout', '--force', '--quiet', '--detach', sha), self._timeout_s)
        await _git(self.root, ('clean', '-ffdq'), self._timeout_s)
        if self._provision_command:
            await _provision(self._provision_command, self.root, self._env, self._timeout_s)

    async def restore_base_versions(self, base_sha: str, files: Sequence[ModifiedTestFile]) -> None:
        """Write each file's *base_sha* content, read at its old path, to its landed (new) path."""
        await asyncio.to_thread(self._restore, base_sha, tuple(files))

    def _restore(self, base_sha: str, files: tuple[ModifiedTestFile, ...]) -> None:
        for entry in files:
            content = git_output(self.root, ['show', f'{base_sha}:{entry.old_path}'], self._timeout_s, objects=(base_sha,))
            target = self.root / entry.new_path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)


@contextlib.asynccontextmanager
async def scratch_checkout(
    project_root: Path,
    *,
    parent: Path,
    provision_command: str,
    env: Mapping[str, str],
    timeout_s: float,
) -> AsyncIterator[ScratchCheckout]:
    """A scratch clone of *project_root* under *parent*, removed on exit even when cancelled."""
    loop = asyncio.get_running_loop()
    made = loop.run_in_executor(None, functools.partial(_make_dir, parent))
    try:
        await await_all_through_cancels([made])
    except asyncio.CancelledError:
        if made.exception() is None:
            await remove_tree_through_cancels(made.result())
        raise
    scratch_dir = made.result()
    try:
        root = scratch_dir / 'repo'
        await _git(
            scratch_dir,
            ('clone', '--quiet', '--shared', '--no-checkout', str(project_root), str(root)),
            timeout_s,
        )
        yield ScratchCheckout(
            root, work_dir=scratch_dir, provision_command=provision_command, env=env, timeout_s=timeout_s,
        )
    finally:
        await remove_tree_through_cancels(scratch_dir)


def _make_dir(parent: Path) -> Path:
    parent.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix='landing-probe-', dir=parent))


async def remove_tree_through_cancels(path: Path) -> None:
    """Remove *path* (ignoring errors); a cancel of the caller waits for the removal to finish, then re-raises."""
    removal = asyncio.ensure_future(remove_tree(path, ignore_errors=True))
    await await_all_through_cancels([removal])


async def _git(cwd: Path, args: Sequence[str], timeout_s: float) -> None:
    # bounded=False: a clone or a full-tree checkout is not a short probe
    # (shared/src/shared/git_async.py, "who should opt out").
    result = await run_git(['git', *args], cwd=cwd, timeout=timeout_s, bounded=False)
    if not result.ok:
        what = 'timed out' if result.timed_out else f'exited {result.returncode}'
        raise ScratchGitFailed(f'git {" ".join(args)} {what}: {result.stderr.strip()[-500:]}')


async def _terminate_group(proc: asyncio.subprocess.Process) -> None:
    await terminate_process_group(proc, proc.pid)


async def _provision(command: str, cwd: Path, env: Mapping[str, str], timeout_s: float) -> None:
    proc = await spawn_group_leader(
        *nice_prefix('background'), 'sh', '-c', command,
        kill_group=_terminate_group,
        cwd=str(cwd),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    communicated = asyncio.ensure_future(proc.communicate())
    try:
        done, _ = await asyncio.wait({communicated}, timeout=timeout_s)
    except BaseException:
        await _terminate_group(proc)
        communicated.cancel()
        raise
    if not done:
        await _terminate_group(proc)
        output = await _drain(communicated)
        raise ProvisionFailed(None, output[-_OUTPUT_TAIL_CHARS:], timed_out=True)
    stdout, _ = communicated.result()
    if proc.returncode != 0:
        output = (stdout or b'').decode(errors='replace')
        raise ProvisionFailed(proc.returncode, output[-_OUTPUT_TAIL_CHARS:], timed_out=False)


async def _drain(communicated: asyncio.Future[tuple[bytes, bytes]]) -> str:
    """What a killed command wrote, if its pipe closes soon; a surviving grandchild may hold it open."""
    done, _ = await asyncio.wait({communicated}, timeout=_DRAIN_AFTER_KILL_S)
    if not done:
        communicated.cancel()
        return ''
    stdout, _ = communicated.result()
    return (stdout or b'').decode(errors='replace')
