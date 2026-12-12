"""Narrow a task-role fallback pytest run of a tests-only diff to its touched tests and the repo-wide readers.

Rationale and rollout: docs/tests-only-task-selection.md.
"""

from __future__ import annotations

import dataclasses
import fnmatch
import posixpath
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from orchestrator.config import ModuleConfig
from orchestrator.pytest_markers import ini_options
from orchestrator.repo_wide_readers import repo_wide_readers
from orchestrator.uv_run_sync_flags import PeeledUvRun, peel_uv_run_sync_flags
from orchestrator.verify_cmd import ToolKind, VerifyCmd, parse_config_command, render
from orchestrator.verify_plan import (
    FileKind,
    PytestSlotRewrite,
    classify_file,
    escapes_reader_root,
    names_a_config_file,
    pytest_config_path_for_command,
)
from orchestrator.verify_selection import SelectionReason, SelectorMode

_DEFAULT_ROOTS = ('tests',)
_DEFAULT_PYTHON_FILES = ('test_*.py', '*_test.py')
_GLOB_CHARACTERS = frozenset('*?[]')


@dataclass(frozen=True)
class _ScopableCommand:
    """A configured test command that is one structured pytest run from the worktree root."""

    peeled: PeeledUvRun
    core: VerifyCmd

    def narrowed_to(self, targets: Sequence[str]) -> str:
        """The command collecting only *targets*, every other flag kept, through a python_files override."""
        flags = (*self.core.base_flags, '-o', 'python_files=' + ' '.join(targets))
        return self.peeled.restore(render(dataclasses.replace(self.core, base_flags=flags)))


@dataclass(frozen=True)
class _SuiteShape:
    """Where the configured suite collects from, and which file names it collects."""

    roots: tuple[str, ...]
    python_files: tuple[str, ...]

    def holds(self, path: str) -> bool:
        return any(path.startswith(f'{root}/') for root in self.roots)

    def collects_name_of(self, path: str) -> bool:
        """pytest's ``fnmatch_ex`` over *path*: a basename match for a pattern with no '/', else a path-suffix match."""
        return any(
            fnmatch.fnmatchcase(posixpath.basename(path), pattern)
            if '/' not in pattern
            else fnmatch.fnmatchcase(f'/{path}', f'*/{pattern}')
            for pattern in self.python_files
        )


@dataclass(frozen=True)
class _Selection:
    """The touched tests and the repo-wide readers a narrowed run collects."""

    touched: tuple[str, ...]
    readers: tuple[str, ...]

    @property
    def targets(self) -> tuple[str, ...]:
        return (*self.touched, *self.readers)

    @property
    def kept_by(self) -> tuple[tuple[str, SelectionReason], ...]:
        return (
            *((path, SelectionReason.TOUCHED_KEPT) for path in self.touched),
            *((path, SelectionReason.REPO_WIDE_KEPT) for path in self.readers),
        )


def apply_tests_only_selection(
    fallback: ModuleConfig,
    task_files: Sequence[str],
    existing_files: Sequence[str],
    *,
    test_command: str,
    role: Literal['merge', 'task'],
    mode: SelectorMode,
    worktree: Path,
    reader: Callable[[str], str | None],
) -> tuple[ModuleConfig, PytestSlotRewrite | None]:
    """*fallback* with its pytest slot narrowed, or recorded as narrowable, for a tests-only task diff.

    Returns *fallback* and None wherever the rule does not apply: the merge
    role, mode off, a fallback not running *test_command* verbatim, or a
    declared file outside the test roots.
    """
    if role != 'task' or mode is SelectorMode.OFF or fallback.test_command != test_command:
        return fallback, None
    command = _scopable_command(test_command)
    shape = _suite_shape(command.core, reader) if command is not None else None
    if command is None or shape is None or not _is_tests_only(task_files, shape):
        return fallback, None
    selection = _selection(existing_files, shape, worktree)
    if selection is None or not selection.targets:
        return fallback, None
    if mode is SelectorMode.LOG:
        return fallback, PytestSlotRewrite(_log_reason(selection))
    return (
        dataclasses.replace(fallback, test_command=command.narrowed_to(selection.targets)),
        PytestSlotRewrite(_narrowed_reason(selection), selection.targets, selection.kept_by),
    )


def _scopable_command(test_command: str) -> _ScopableCommand | None:
    peeled = peel_uv_run_sync_flags(test_command)
    core = parse_config_command(peeled.core)
    admitted = (
        core.tool is ToolKind.PYTEST
        and core.raw is None
        and core.cwd_rel is None
        and not core.targets
        and not any(names_a_config_file(flag) for flag in core.base_flags)
    )
    return _ScopableCommand(peeled, core) if admitted else None


def _suite_shape(core: VerifyCmd, reader: Callable[[str], str | None]) -> _SuiteShape | None:
    config_path = pytest_config_path_for_command(core, reader)
    if config_path is None:
        return _SuiteShape(_DEFAULT_ROOTS, _DEFAULT_PYTHON_FILES)
    if posixpath.basename(config_path) != 'pyproject.toml':
        return None
    options = ini_options(reader(config_path))
    if options is None:
        return None
    roots = _roots(options.get('testpaths'))
    python_files = _python_files(options.get('python_files'))
    if roots is None or python_files is None:
        return None
    return _SuiteShape(roots, python_files)


def _string_list(node: object) -> list[str] | None:
    """An ini ``args`` value as its strings: a whitespace-split str or a list of str, else None."""
    if isinstance(node, str):
        return node.split()
    if isinstance(node, list) and all(isinstance(item, str) for item in node):
        return list(node)
    return None


def _roots(testpaths: object) -> tuple[str, ...] | None:
    if testpaths is None:
        return _DEFAULT_ROOTS
    values = _string_list(testpaths)
    if not values:
        return None
    roots = tuple(posixpath.normpath(value) for value in values)
    if any(root == '.' or escapes_reader_root(root) or _GLOB_CHARACTERS & set(root) for root in roots):
        return None
    return roots


def _python_files(node: object) -> tuple[str, ...] | None:
    if node is None:
        return _DEFAULT_PYTHON_FILES
    values = _string_list(node)
    return tuple(values) if values else None


def _is_tests_only(task_files: Sequence[str], shape: _SuiteShape) -> bool:
    return bool(task_files) and all(shape.holds(posixpath.normpath(path)) for path in task_files)


def _selection(existing_files: Sequence[str], shape: _SuiteShape, worktree: Path) -> _Selection | None:
    found = repo_wide_readers(worktree, shape.roots)
    if found is None:
        return None
    touched = sorted({
        path for path in map(posixpath.normpath, existing_files)
        if classify_file(path, None) is FileKind.COLLECTABLE_TEST and shape.holds(path) and shape.collects_name_of(path)
    })
    readers = sorted(path for path in found if shape.collects_name_of(path) and path not in touched)
    return _Selection(tuple(touched), tuple(readers))


def _slot_reason(body: str) -> str:
    return f'pytest: {body} (task 8400)'


def _counts(selection: _Selection) -> str:
    return f'{len(selection.touched)} touched test file(s) + {len(selection.readers)} repo-wide reader(s)'


def _narrowed_reason(selection: _Selection) -> str:
    return _slot_reason(
        f'tests-only diff runs {_counts(selection)} instead of the configured suite;'
        ' the merge role runs the full suite',
    )


def _log_reason(selection: _Selection) -> str:
    return _slot_reason(
        f'configured suite runs verbatim; tests-only selection (log mode) would run {_counts(selection)}:'
        f' {" ".join(selection.targets)}',
    )
