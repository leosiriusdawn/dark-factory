"""The tests' scripted :class:`shared.git_async.GitRunner`: chosen git calls answer as told, the rest reach real git.

Hand one to the code under test as its runner, e.g. ``GitOps(..., runner=git_runner)``,
arm it with :meth:`ScriptedGitRunner.fail` or :meth:`ScriptedGitRunner.answer`,
and read what ran from :attr:`ScriptedGitRunner.calls`.

``run_git`` strips stdout and stderr, so give scripted output already stripped.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from pathlib import Path

import pytest
from shared.git_async import GitResult, run_git

from orchestrator.git_run import run_in_worktree_triple


@dataclass(frozen=True)
class GitCall:
    """One command the runner was asked to run."""

    argv: tuple[str, ...]
    cwd: Path | None
    input_text: str | None = None


Responder = Callable[[GitCall], Awaitable[GitResult]]
#: What a scripted call does: return a result, raise, or decide from the call.
Reply = GitResult | BaseException | Responder


def _without_config_options(argv: tuple[str, ...]) -> tuple[str, ...]:
    """*argv* without git's leading ``-c key=value`` options."""
    if argv[:1] != ('git',):
        return argv
    rest = argv[1:]
    while rest[:1] == ('-c',):
        rest = rest[2:]
    return ('git', *rest)


def _matches(call: GitCall, pattern: tuple[str, ...]) -> bool:
    """Whether *pattern*, one shell glob per token, matches a prefix of *call*'s argv."""
    leading = _without_config_options(call.argv)[:len(pattern)]
    return len(leading) == len(pattern) and all(map(fnmatchcase, leading, pattern))


async def _resolve(reply: Reply, call: GitCall) -> GitResult:
    if isinstance(reply, GitResult):
        return reply
    if isinstance(reply, BaseException):
        raise reply
    return await reply(call)


@dataclass
class _Rule:
    """A reply for the calls matching *pattern* (and *cwd*), after the first
    *after* of them and for *times* more, or for every later one when None."""

    pattern: tuple[str, ...]
    reply: Reply
    cwd: Path | None
    after: int
    times: int | None
    _seen: int = field(default=0, init=False)

    def claims(self, call: GitCall) -> bool:
        """Whether this rule answers *call*; a matching call uses up its window."""
        if not _matches(call, self.pattern) or (self.cwd is not None and call.cwd != self.cwd):
            return False
        self._seen += 1
        return self._seen > self.after and (
            self.times is None or self._seen <= self.after + self.times
        )


class ScriptedGitRunner:
    """A ``GitRunner`` that answers scripted calls and records every call.

    A pattern is matched against the leading argv tokens, one shell glob per
    token, with git's own ``-c key=value`` options skipped.  The first rule
    that claims a call answers it, in the order the rules were added.  A call
    no rule claims gets *unscripted*, or reaches the real ``run_git`` when that
    is None.
    """

    def __init__(self, *, unscripted: Reply | None = None) -> None:
        self.calls: list[GitCall] = []
        self._unscripted = unscripted
        self._rules: list[_Rule] = []

    async def __call__(
        self,
        cmd: Sequence[str],
        cwd: Path | str | None = None,
        *,
        input_text: str | None = None,
        timeout: float | None = None,
        bounded: bool = True,
        pin_c_locale: bool = True,
    ) -> GitResult:
        call = GitCall(tuple(cmd), None if cwd is None else Path(cwd), input_text)
        self.calls.append(call)
        for rule in self._rules:
            if rule.claims(call):
                return await _resolve(rule.reply, call)
        if self._unscripted is not None:
            return await _resolve(self._unscripted, call)
        return await run_git(
            cmd, cwd, input_text=input_text, timeout=timeout, bounded=bounded,
            pin_c_locale=pin_c_locale,
        )

    async def triple(
        self, cmd: list[str], cwd: Path | None = None, *, input_text: str | None = None,
    ) -> tuple[int, str, str]:
        """This runner in the shape ``orchestrator.git_run.TripleRunner`` consumers take."""
        return await run_in_worktree_triple(cmd, cwd, input_text=input_text, runner=self)

    def answer(
        self,
        *pattern: str,
        reply: Reply,
        cwd: Path | None = None,
        after: int = 0,
        times: int | None = None,
    ) -> None:
        """Give *reply* to the calls matching *pattern*: only those run in *cwd*
        when given, not the first *after*, and at most *times* of them."""
        self._rules.append(_Rule(pattern, reply, cwd, after, times))

    def fail(
        self,
        *pattern: str,
        returncode: int = 128,
        stdout: str = '',
        stderr: str = 'fatal: injected failure',
        cwd: Path | None = None,
        after: int = 0,
        times: int | None = None,
    ) -> None:
        """:meth:`answer` with a failed exit."""
        self.answer(
            *pattern, reply=GitResult(returncode, stdout, stderr), cwd=cwd, after=after,
            times=times,
        )

    def disarm(self) -> None:
        """Drop every rule; :attr:`calls` stays."""
        self._rules.clear()

    def matching(self, *pattern: str) -> list[GitCall]:
        """The recorded calls that match *pattern*, oldest first."""
        return [call for call in self.calls if _matches(call, pattern)]


async def run_for_real(call: GitCall) -> GitResult:
    """Run *call* with real git, for a reply that wraps the real command."""
    return await run_git(call.argv, call.cwd, input_text=call.input_text, bounded=False)


async def succeed_without_git(call: GitCall) -> GitResult:
    """The ``unscripted=`` reply for a GitOps over a directory that is no
    repository: exit 0 and say nothing.  A ``worktree add`` creates its target, as git does."""
    if _matches(call, ('git', 'worktree', 'add')):
        Path(call.argv[-2]).mkdir(parents=True, exist_ok=True)
    return GitResult(0, '', '')


def failed_add_leaving_its_target(result: GitResult) -> Responder:
    """The reply of a ``git worktree add`` that fails with *result* after it
    has created its target directory, which is when real git fails."""
    async def reply(call: GitCall) -> GitResult:
        Path(call.argv[-2]).mkdir(parents=True, exist_ok=True)
        return result

    return reply


@pytest.fixture
def git_runner() -> ScriptedGitRunner:
    """A transparent runner for the test to arm; import it as ``git_runner as git_runner``."""
    return ScriptedGitRunner()


@pytest.fixture
def gitless_runner() -> ScriptedGitRunner:
    """A runner that never spawns: every command the test does not script
    succeeds silently.  For a GitOps over a directory that is no repository."""
    return ScriptedGitRunner(unscripted=succeed_without_git)
