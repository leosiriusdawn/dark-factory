"""The orchestrator's git runner over :func:`shared.git_async.run_git` and the error taxonomy its callers match on: a vanished worktree, and a query that could not answer."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path

from shared.git_async import GitResult, GitRunner, run_git

#: The ``(returncode, stdout, stderr)`` shape of :func:`run_in_worktree_triple`, for consumers that take it injected.
TripleRunner = Callable[..., Awaitable[tuple[int, str, str]]]


class WorktreeMissing(FileNotFoundError):
    """Raised when a subprocess cannot start because its ``cwd`` does not exist.

    The orchestrator races against humans who may delete a task's worktree
    out-of-band.  When that happens, ``asyncio.create_subprocess_exec`` raises
    a generic ``FileNotFoundError`` whose ``.filename`` is the missing
    directory.  We re-raise as this typed exception so callers can distinguish
    a missing worktree (recoverable: task may already be done) from a missing
    binary (real bug).
    """

    def __init__(self, path: Path | str):
        self.path = Path(path)
        super().__init__(f'Worktree missing: {self.path}')


class GitQueryError(RuntimeError):
    """A read-only git lookup could not answer, as distinct from answering "none"; str(exc) says why."""


async def none_if_query_failed(lookup: Awaitable[str | None]) -> str | None:
    """Await a checked lookup and read :class:`GitQueryError` as no answer (the fail-safe twins)."""
    try:
        return await lookup
    except GitQueryError:
        return None


async def run_in_worktree(
    cmd: list[str],
    worktree: Path | None,
    *,
    runner: GitRunner = run_git,
    input_text: str | None = None,
) -> GitResult:
    """Run *cmd* in *worktree* through *runner*; a vanished worktree raises :class:`WorktreeMissing`.

    A missing *worktree* is told apart from other ``FileNotFoundError``\\ s
    (e.g. a missing binary on ``PATH``), so a caller can treat a deleted
    worktree as the recoverable race it is.  ``None`` runs in the caller's
    cwd with no pre-flight.

    ``input_text``, when given, is piped to the child's stdin, e.g. a diff
    into ``git patch-id``.

    No ``timeout`` is passed: callers that want one wrap this call in their
    own ``asyncio.wait_for``, whose cancellation the runner's kill+reap
    covers.

    Deliberately UNBOUNDED (``bounded=False``): this runs operator scripts
    and oracle commands as well as git, and a caller-side ``wait_for`` would
    otherwise count queue time as a verdict.  The shared module's "WHO SHOULD
    OPT OUT OF THE BOUND" section is the full argument;
    ``orchestrator/tests/test_git_run.py::TestRunInWorktreeIsUnbounded::test_a_long_running_script_cannot_delay_a_concurrent_git_call``
    pins it.
    """
    # Pre-flight: a missing cwd surfaces as a generic FileNotFoundError from
    # posix_spawn whose .filename is not reliably set.  Check explicitly so we
    # can raise a typed exception consumers can pattern-match on.
    if worktree is not None and not Path(worktree).is_dir():
        raise WorktreeMissing(worktree)
    try:
        return await runner(cmd, worktree, input_text=input_text, bounded=False)
    except FileNotFoundError as e:
        # Race: cwd existed at the pre-flight check but vanished before spawn.
        # Re-classify as WorktreeMissing if cwd is now gone; otherwise the
        # error is about the binary itself.  This is precisely why the shared
        # helper must NOT swallow FileNotFoundError.
        if worktree is not None and not Path(worktree).is_dir():
            raise WorktreeMissing(worktree) from e
        raise


async def run_in_worktree_triple(
    cmd: list[str],
    cwd: Path | None = None,
    *,
    input_text: str | None = None,
    runner: GitRunner = run_git,
) -> tuple[int, str, str]:
    """:func:`run_in_worktree` unpacked to the ``(returncode, stdout, stderr)`` its injected-runner consumers destructure."""
    result = await run_in_worktree(cmd, cwd, runner=runner, input_text=input_text)
    return result.returncode, result.stdout, result.stderr
