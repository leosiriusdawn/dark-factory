"""One verify leg's parsed junit results, as verify outcome store executions.

The junit boundary of orchestrator/src/orchestrator/verify_outcome_store.py.
An xunit2 report names a test by its dotted classname relative to the leg's
pytest rootdir: the package dir for a package leg, the repo root for the
scripts legs. :func:`leg_executions` rebuilds the repo-relative pytest node id
from the files that exist in the worktree, so one test keys alike in every
leg that runs it, and reduces a failure's detail to its exception type and
first line.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from fnmatch import fnmatchcase
from pathlib import Path, PurePosixPath
from typing import Protocol

from orchestrator.verify_outcome_store import NodeExecution, Outcome

__all__ = ['MESSAGE_MAX_CHARS', 'JunitCaseResult', 'failure_summary', 'leg_executions']

MESSAGE_MAX_CHARS = 500

_OUTCOMES = {
    'pass': Outcome.PASS,
    'fail': Outcome.FAIL,
    'error': Outcome.ERROR,
    'skipped': Outcome.SKIP,
}

_PYTEST_DEFAULT_PYTHON_FILES = ('test_*.py', '*_test.py')

_SETUP_OR_TEARDOWN = re.compile(r'failed on (?:setup|teardown) with "(?P<inner>.*?)"?')
_DOTTED_CAPWORD = r'(?:[A-Za-z_]\w*\.)*[A-Z]\w*'
_EXCEPTION_HEAD = re.compile(rf'(?P<exc>{_DOTTED_CAPWORD})(?::\s|:?$)')
_TRACEBACK_EXCEPTION = re.compile(rf'^E\s+(?P<exc>{_DOTTED_CAPWORD}):', re.MULTILINE)


class JunitCaseResult(Protocol):
    @property
    def status(self) -> str: ...

    @property
    def detail(self) -> str: ...

    @property
    def seconds(self) -> float: ...


def leg_executions(
    results: Mapping[str, JunitCaseResult], *, worktree: Path, module_prefix: str | None,
) -> list[NodeExecution]:
    """*results*, keyed by junit id, as executions keyed by repo-relative node id."""
    resolver = _NodeIdResolver(worktree, module_prefix)
    return [_execution(resolver.node_id(junit_id), result) for junit_id, result in results.items()]


def _execution(node_id: str, result: JunitCaseResult) -> NodeExecution:
    outcome = _OUTCOMES.get(result.status)
    if outcome is None:
        raise ValueError(f'{node_id}: unknown junit status {result.status!r}')
    if outcome in (Outcome.PASS, Outcome.SKIP):
        return NodeExecution(node_id, outcome, result.seconds)
    exc_type, message = failure_summary(result.detail)
    return NodeExecution(node_id, outcome, result.seconds, exc_type, message)


def failure_summary(detail: str) -> tuple[str | None, str | None]:
    first_line = detail.partition('\n')[0]
    wrapped = _SETUP_OR_TEARDOWN.fullmatch(first_line)
    line = wrapped['inner'] if wrapped else first_line
    return _exception_type(line, detail), line[:MESSAGE_MAX_CHARS] or None


def _exception_type(line: str, detail: str) -> str | None:
    head = _EXCEPTION_HEAD.match(line)
    if head:
        return head['exc']
    if line.startswith('assert '):
        return 'AssertionError'
    traceback = _TRACEBACK_EXCEPTION.search(detail)
    return traceback['exc'] if traceback else None


class _NodeIdResolver:
    """Turns one leg's junit ids into node ids, statting each candidate file once."""

    def __init__(self, worktree: Path, module_prefix: str | None) -> None:
        self._worktree = worktree
        module_dir = PurePosixPath(module_prefix) if module_prefix else None
        self._module_dir = module_dir if module_dir and (worktree / module_dir).is_dir() else None
        self._roots = [root for root in (self._module_dir, PurePosixPath()) if root is not None]
        self._modules: dict[str, tuple[str, tuple[str, ...]]] = {}
        self._files: dict[PurePosixPath, bool] = {}

    def node_id(self, junit_id: str) -> str:
        classname, separator, name = junit_id.partition('::')
        file, classes = self._module_of(classname)
        return '::'.join([file, *classes, *([name] if separator else [])])

    def _module_of(self, dotted: str) -> tuple[str, tuple[str, ...]]:
        if dotted not in self._modules:
            self._modules[dotted] = self._resolve(dotted.split('.'))
        return self._modules[dotted]

    def _resolve(self, segments: list[str]) -> tuple[str, tuple[str, ...]]:
        for root in self._roots:
            for split in range(len(segments), 0, -1):
                candidate = _module_file(root, segments[:split])
                if self._is_file(candidate):
                    return candidate.as_posix(), tuple(segments[split:])
        return self._unresolved(segments)

    def _unresolved(self, segments: list[str]) -> tuple[str, tuple[str, ...]]:
        test_modules = [
            index for index, segment in enumerate(segments)
            if any(fnmatchcase(f'{segment}.py', pattern) for pattern in _PYTEST_DEFAULT_PYTHON_FILES)
        ]
        split = test_modules[-1] + 1 if test_modules else len(segments)
        root = self._module_dir or PurePosixPath()
        return _module_file(root, segments[:split]).as_posix(), tuple(segments[split:])

    def _is_file(self, relpath: PurePosixPath) -> bool:
        if relpath not in self._files:
            self._files[relpath] = (self._worktree / relpath).is_file()
        return self._files[relpath]


def _module_file(root: PurePosixPath, module: list[str]) -> PurePosixPath:
    return root.joinpath(*module[:-1], f'{module[-1]}.py')
