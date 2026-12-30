"""Tests for orchestrator.git_run: the vanished-worktree taxonomy over run_git."""

import asyncio
import contextlib
import json
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from _gated_spawn import GatedSpawn
from _orch_helpers import MERGE_GATE_BARRIER_TIMEOUT
from _poll_responsive import poll_responsive
from df_pytest_child_env import workspace_child_env
from shared.git_async import MAX_CONCURRENT_SPAWNS, GitResult
from shared.proc_liveness import pid_alive

from orchestrator.git_run import (
    GitQueryError,
    WorktreeMissing,
    none_if_query_failed,
    run_in_worktree,
    run_in_worktree_triple,
)


class _SpyRunner:
    """An injected runner that records each call and answers one GitResult."""

    def __init__(self, result: GitResult | None = None) -> None:
        self.result = result or GitResult(returncode=3, stdout='out', stderr='err')
        self.calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    async def __call__(self, *args: object, **kwargs: object) -> GitResult:
        self.calls.append((args, kwargs))
        return self.result


@pytest.mark.asyncio
class TestRunInWorktreeVanishedWorktree:
    async def test_a_removed_worktree_raises_worktree_missing_before_spawning(
        self, tmp_path: Path,
    ) -> None:
        gone = tmp_path / 'gone'
        gone.mkdir()
        gone.rmdir()
        spy = _SpyRunner()

        with pytest.raises(WorktreeMissing) as exc:
            await run_in_worktree(['git', 'status'], gone, runner=spy)

        assert isinstance(exc.value, FileNotFoundError)
        assert exc.value.path == gone
        assert spy.calls == []

    async def test_cwd_vanishing_between_preflight_and_spawn_is_reclassified(
        self, tmp_path: Path,
    ) -> None:
        """The race the pre-flight alone cannot catch.

        cwd exists when the pre-flight checks it and is gone by the time the
        child is spawned.  The runner surfaces a plain ``FileNotFoundError``;
        it must be re-classified as :class:`WorktreeMissing` so callers still
        see a deleted worktree as the recoverable race it is.
        """
        doomed = tmp_path / 'doomed'
        doomed.mkdir()

        async def _vanish_then_fail(*args: object, **kwargs: object) -> GitResult:
            shutil.rmtree(doomed)
            raise FileNotFoundError(2, 'No such file or directory')

        with pytest.raises(WorktreeMissing) as exc:
            await run_in_worktree(['git', 'status'], doomed, runner=_vanish_then_fail)

        assert exc.value.path == doomed

    async def test_filenotfound_with_live_cwd_propagates_unchanged(
        self, tmp_path: Path,
    ) -> None:
        """A missing BINARY is a real bug, not a vanished worktree."""

        async def _boom(*args: object, **kwargs: object) -> GitResult:
            raise FileNotFoundError(2, 'No such file or directory')

        with pytest.raises(FileNotFoundError) as exc:
            await run_in_worktree(['git', 'status'], tmp_path, runner=_boom)

        assert not isinstance(exc.value, WorktreeMissing)


@pytest.mark.asyncio
class TestRunInWorktreeIsUnbounded:
    async def test_a_long_running_script_cannot_delay_a_concurrent_git_call(
        self,
    ) -> None:
        """The default runner opts OUT of the shared per-loop spawn bound.

        ``run_git``'s ``MAX_CONCURRENT_SPAWNS`` bound is sized for
        fused-memory's live-workflow fan-out (hundreds of short-lived git
        probes).  ``run_in_worktree_triple`` is the orchestrator's GENERAL
        subprocess runner: ``delivered_checks`` puts operator-supplied script
        checks through it and gathers them concurrently,
        ``merge_skew_tripwire`` runs its oracle through it, and it also runs
        every merge-lane and scheduler git call.  If those shared one 8-slot
        queue, a handful of slow or abandoned scripts would head-of-line block
        the merge lane.

        Causal, not wall-clock: the fake children stay alive until an Event
        this test controls, so the git call can only have spawned by NOT
        having queued behind them.
        """
        spawn = GatedSpawn()
        # Comfortably more scripts than the shared bound, so a bound that
        # applied here would certainly be saturated.
        script_count = MAX_CONCURRENT_SPAWNS * 2

        with patch.object(asyncio, 'create_subprocess_exec', spawn):
            scripts = [
                asyncio.create_task(run_in_worktree_triple(['sh', '-c', 'sleep forever']))
                for _ in range(script_count)
            ]
            git_call = asyncio.create_task(run_in_worktree_triple(['git', 'rev-parse', 'HEAD']))
            try:
                await spawn.wait_for_spawns(script_count + 1)

                assert spawn.spawned.count('sh') == script_count, (
                    'script checks queued on a spawn bound the default runner must not have'
                )
                assert 'git' in spawn.spawned, (
                    'the git call never spawned: the default runner is queueing behind '
                    'long-running script children (it must pass bounded=False)'
                )
            finally:
                spawn.released.set()
                await asyncio.gather(git_call, *scripts, return_exceptions=True)


@pytest.mark.asyncio
class TestRunnerPassThrough:
    async def test_run_in_worktree_passes_stdin_unbounded_and_returns_the_result(
        self, tmp_path: Path,
    ) -> None:
        spy = _SpyRunner()

        result = await run_in_worktree(['git', 'patch-id'], tmp_path, runner=spy, input_text='x')

        assert result is spy.result
        [(args, kwargs)] = spy.calls
        assert args == (['git', 'patch-id'], tmp_path)
        assert kwargs == {'input_text': 'x', 'bounded': False}

    async def test_the_triple_unpacks_the_runners_result(self, tmp_path: Path) -> None:
        spy = _SpyRunner(GitResult(returncode=5, stdout='so', stderr='se'))

        triple = await run_in_worktree_triple(['git', 'status'], tmp_path, input_text='x', runner=spy)

        assert triple == (5, 'so', 'se')
        [(_, kwargs)] = spy.calls
        assert kwargs['input_text'] == 'x'

    async def test_the_triple_with_no_cwd_spawns_without_a_preflight(self) -> None:
        spy = _SpyRunner()

        triple = await run_in_worktree_triple(['git', '-C', '/nowhere', 'status'], runner=spy)

        assert triple == (3, 'out', 'err')
        [(args, _)] = spy.calls
        assert args == (['git', '-C', '/nowhere', 'status'], None)


@pytest.mark.asyncio
@pytest.mark.medium
class TestRunWorktreeMissing:
    """A binary missing from ``PATH`` is a real bug, so the real spawn failure
    stays a plain ``FileNotFoundError``, never :class:`WorktreeMissing`."""

    async def test_missing_binary_raises_plain_filenotfound(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError) as exc:
            await run_in_worktree(['definitely-not-a-real-binary-xyz'], tmp_path)
        assert not isinstance(exc.value, WorktreeMissing)

    async def test_no_cwd_does_not_classify(self) -> None:
        with pytest.raises(FileNotFoundError) as exc:
            await run_in_worktree(['definitely-not-a-real-binary-xyz'], None)
        assert not isinstance(exc.value, WorktreeMissing)


@pytest.mark.asyncio
@pytest.mark.medium
class TestRunInputText:
    async def test_input_text_is_fed_to_child_stdin(self) -> None:
        assert await run_in_worktree_triple(['cat'], input_text='hello world') == (
            0, 'hello world', '',
        )

    async def test_input_text_omitted_still_runs_with_no_stdin(self) -> None:
        rc, out, _ = await run_in_worktree_triple(['git', '--version'])
        assert rc == 0
        assert out.startswith('git version')


async def _wait_for_child_pid(pid_file: Path) -> int:
    """The pid in *pid_file*, once it is there.

    The child renames the file into place complete, so its existence means it
    holds a whole pid (task 3851).
    """
    await poll_responsive(
        pid_file.exists, timeout=MERGE_GATE_BARRIER_TIMEOUT,
        label=f'the child to start and publish its pid in {pid_file}',
    )
    return int(pid_file.read_text())


async def _assert_child_reaped(child_pid: int) -> None:
    await poll_responsive(
        lambda: not pid_alive(child_pid), timeout=MERGE_GATE_BARRIER_TIMEOUT,
        label=f'child pid {child_pid} to be reaped after cancellation',
    )


# Only has to be shorter than the hung child's 60s sleep: _start_hung_child
# returns once the child is running, so this never covers interpreter startup.
_CANCEL_TIMEOUT = 0.05


async def _start_hung_child(
    pid_file: Path, *, startup_delay: float = 0.0,
) -> tuple[asyncio.Task[tuple[int, str, str]], int]:
    """Start a child that publishes its pid then sleeps; return once it has.

    The caller's cancellation is therefore guaranteed to hit a live child
    (task 4109).  ``startup_delay`` lets the contract test make startup slower
    than any caller timeout.
    """
    script = (
        'import os, time\n'
        f'time.sleep({startup_delay!r})\n'
        f"tmp = {str(pid_file)!r} + '.tmp'\n"
        "open(tmp, 'w').write(str(os.getpid()))\n"
        f"os.replace(tmp, {str(pid_file)!r})\n"
        'time.sleep(60)\n'
    )
    task = asyncio.ensure_future(run_in_worktree_triple(['python3', '-c', script]))
    try:
        child_pid = await _wait_for_child_pid(pid_file)
    except BaseException:
        # Awaited, not just scheduled, so the runner's kill+reap gets to run.
        task.cancel()
        with contextlib.suppress(BaseException):
            await task
        raise
    return task, child_pid


@pytest.mark.asyncio
@pytest.mark.medium
class TestHungChildHelperContract:
    """``_start_hung_child`` waits for the child's pid to land on disk, however
    long interpreter startup takes, not for a fixed clock (task 4109)."""

    async def test_returns_only_after_pid_published_and_alive(self, tmp_path: Path) -> None:
        pid_file = tmp_path / 'child.pid'
        # 4x _CANCEL_TIMEOUT, so a helper that returned before the pid was
        # published fails here rather than only on a slow box.
        task, child_pid = await _start_hung_child(pid_file, startup_delay=0.2)

        try:
            assert pid_file.read_text() == str(child_pid)
            assert pid_alive(child_pid)
            assert not task.done(), (
                'the runner must still be waiting on the child, or cancelling it '
                'would not exercise the kill+reap path'
            )
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await _assert_child_reaped(child_pid)


@pytest.mark.asyncio
@pytest.mark.medium
class TestRunCancellationReapsChild:
    """The runner kills and reaps its child when cancelled (task 2608).

    A caller that wraps it in ``asyncio.wait_for``, as
    ``delivered_checks.py::_run_script_check`` does, would otherwise leak a
    hung script and its pipes on every scheduler sweep.
    """

    async def test_timeout_kills_and_reaps_hung_child(self, tmp_path: Path) -> None:
        task, child_pid = await _start_hung_child(tmp_path / 'child.pid')

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(task, timeout=_CANCEL_TIMEOUT)

        await _assert_child_reaped(child_pid)

    async def test_cancelled_error_kills_and_reaps_child(self, tmp_path: Path) -> None:
        task, child_pid = await _start_hung_child(tmp_path / 'child.pid')

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await _assert_child_reaped(child_pid)


@pytest.mark.asyncio
class TestNoneIfQueryFailed:
    async def test_a_failed_query_reads_as_no_answer(self) -> None:
        async def _fails() -> str | None:
            raise GitQueryError('git rev-parse exited 128: bad ref')

        assert await none_if_query_failed(_fails()) is None

    async def test_an_answer_passes_through(self) -> None:
        async def _answers() -> str | None:
            return 'abc'

        assert await none_if_query_failed(_answers()) == 'abc'

    async def test_any_other_error_propagates(self) -> None:
        async def _breaks() -> str | None:
            raise ValueError('not a git failure')

        with pytest.raises(ValueError):
            await none_if_query_failed(_breaks())


@pytest.mark.medium
def test_git_run_is_a_leaf_of_the_orchestrator_package() -> None:
    """Importing git_run pulls in no other orchestrator module (heuristic 13)."""
    probe = (
        'import json, sys\n'
        'import orchestrator.git_run\n'
        "print(json.dumps(sorted(m for m in sys.modules if m == 'orchestrator' "
        "or m.startswith('orchestrator.'))))\n"
    )
    completed = subprocess.run(
        [sys.executable, '-c', probe], capture_output=True, text=True, check=True,
        env=workspace_child_env(),
    )

    assert json.loads(completed.stdout) == ['orchestrator', 'orchestrator.git_run']
