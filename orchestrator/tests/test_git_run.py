"""Tests for orchestrator.git_run: the vanished-worktree taxonomy over run_git."""

import asyncio
import json
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from shared.git_async import MAX_CONCURRENT_SPAWNS, GitResult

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
        released = asyncio.Event()
        spawned: list[str] = []

        class _Blocking:
            pid = -1
            returncode = 0

            def __init__(self, tag: str) -> None:
                self._tag = tag

            async def communicate(self, input: bytes | None = None):
                spawned.append(self._tag)
                await released.wait()
                return b'', b''

            def kill(self) -> None:
                return None

            async def wait(self) -> int:
                return 0

        async def _fake_spawn(*args: object, **kwargs: object) -> object:
            return _Blocking('git' if args and args[0] == 'git' else 'script')

        # Comfortably more scripts than the shared bound, so a bound that
        # applied here would certainly be saturated.
        script_count = MAX_CONCURRENT_SPAWNS * 2

        with patch.object(asyncio, 'create_subprocess_exec', _fake_spawn):
            scripts = [
                asyncio.create_task(run_in_worktree_triple(['sh', '-c', 'sleep forever']))
                for _ in range(script_count)
            ]
            git_call = asyncio.create_task(run_in_worktree_triple(['git', 'rev-parse', 'HEAD']))
            try:
                deadline = asyncio.get_running_loop().time() + 2.0
                while (
                    'git' not in spawned
                    and asyncio.get_running_loop().time() < deadline
                ):
                    await asyncio.sleep(0)

                assert spawned.count('script') == script_count, (
                    'script checks queued on a spawn bound the default runner must not have'
                )
                assert 'git' in spawned, (
                    'the git call never spawned: the default runner is queueing behind '
                    'long-running script children (it must pass bounded=False)'
                )
            finally:
                released.set()
                await asyncio.wait_for(
                    asyncio.gather(git_call, *scripts, return_exceptions=True),
                    timeout=5,
                )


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
    )

    assert json.loads(completed.stdout) == ['orchestrator', 'orchestrator.git_run']
