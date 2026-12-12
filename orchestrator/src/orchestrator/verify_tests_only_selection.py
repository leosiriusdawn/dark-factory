"""Narrow a task-role fallback pytest run of a tests-only diff to its touched tests and the repo-wide readers.

Rationale and rollout: docs/tests-only-task-selection.md.
"""

from __future__ import annotations

import ast
import dataclasses
import fnmatch
import posixpath
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from enum import StrEnum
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
    deselecting_expression_for_command,
    escapes_reader_root,
    governing_addopts,
    names_a_config_file,
    pytest_config_path_for_command,
)
from orchestrator.verify_selection import SelectionReason, SelectorMode

Reader = Callable[[str], str | None]

_DEFAULT_ROOTS = ('tests',)
_WHOLE_TREE = ('.',)
_DEFAULT_PYTHON_FILES = ('test_*.py', '*_test.py')
_GLOB_CHARACTERS = frozenset('*?[]')
_BLANKET_NAMES = frozenset({'pyproject.toml', 'uv.lock', 'setup.cfg', 'pytest.ini', 'tox.ini', '.python-version'})
_COLLECT_IGNORE_NAMES = ('collect_ignore', 'collect_ignore_glob')


class DeclineCause(StrEnum):
    """Why a tests-only diff still runs the configured suite whole."""

    BLANKET_TRIGGER = 'blanket_trigger'
    CONFTEST = 'conftest'
    TEST_HELPER = 'test_helper'
    NON_PYTHON_TEST_FILE = 'non_python_test_file'
    UNSCOPABLE_COMMAND = 'unscopable_command'
    UNMODELLED_PYTEST_CONFIG = 'unmodelled_pytest_config'
    UNLISTABLE_PATH = 'unlistable_path'
    READERS_UNAVAILABLE = 'readers_unavailable'
    NOTHING_COLLECTED = 'nothing_collected'
    ALL_DESELECTED = 'all_deselected'


class _Declined(Exception):
    def __init__(self, cause: DeclineCause, detail: str) -> None:
        super().__init__(f'{cause}: {detail}')
        self.cause = cause
        self.detail = detail


@dataclass(frozen=True)
class _ScopableCommand:
    """A configured test command that is one structured pytest run from the worktree root."""

    peeled: PeeledUvRun
    core: VerifyCmd

    def narrowed_to(self, targets: Sequence[str]) -> str:
        """The command collecting only *targets*, every other flag kept, through a python_files override."""
        flags = (*self.core.base_flags, '-o', 'python_files=' + ' '.join(targets))
        return self.peeled.restore(render(dataclasses.replace(self.core, base_flags=flags)))


def _under_roots(path: str, roots: tuple[str, ...]) -> bool:
    return any(path.startswith(f'{root}/') for root in roots)


@dataclass(frozen=True)
class _SuiteShape:
    """Which paths are test files, where the configured suite collects from, and which file names it collects."""

    test_roots: tuple[str, ...]
    collection_roots: tuple[str, ...]
    python_files: tuple[str, ...]

    def holds(self, path: str) -> bool:
        return _under_roots(path, self.test_roots)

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
    reader: Reader,
) -> tuple[ModuleConfig, PytestSlotRewrite | None]:
    """*fallback* with its pytest slot narrowed, recorded as narrowable, or recorded as declined, for a tests-only task diff.

    Returns *fallback* and None wherever the rule does not apply: the merge
    role, mode off, a fallback not running *test_command* verbatim, or a
    declared file outside the test roots.
    """
    if role != 'task' or mode is SelectorMode.OFF or fallback.test_command != test_command:
        return fallback, None
    try:
        decided = _decide(task_files, existing_files, test_command, worktree, reader)
    except _Declined as declined:
        return fallback, PytestSlotRewrite(_declined_reason(declined))
    if decided is None:
        return fallback, None
    command, selection = decided
    if mode is SelectorMode.LOG:
        return fallback, PytestSlotRewrite(_log_reason(selection))
    return (
        dataclasses.replace(fallback, test_command=command.narrowed_to(selection.targets)),
        PytestSlotRewrite(_narrowed_reason(selection), selection.targets, selection.kept_by),
    )


def _decide(
    task_files: Sequence[str], existing_files: Sequence[str], test_command: str, worktree: Path, reader: Reader,
) -> tuple[_ScopableCommand, _Selection] | None:
    """The narrowed selection, None when the diff is not tests-only, or raises :class:`_Declined`.

    Declines in precedence order: a declared file's kind, the command, the
    pytest config, the reader listing, then a selection that cannot run.
    """
    declared = [posixpath.normpath(path) for path in task_files]
    if not _is_tests_only(declared, _test_roots(test_command, reader)):
        return None
    _decline_on_declared_kinds(declared)
    command = _scopable_command(test_command)
    shape = _suite_shape(command.core, reader)
    selection = _filtered(_candidates(existing_files, shape, worktree), command, reader)
    _decline_on_unrunnable(selection, command, reader)
    return command, selection


def _test_roots(test_command: str, reader: Reader) -> tuple[str, ...]:
    """The roots the tests-only predicate reads: the suite's test roots, or the default when its command or config declines."""
    try:
        return _suite_shape(_scopable_command(test_command).core, reader).test_roots
    except _Declined:
        return _DEFAULT_ROOTS


def _scopable_command(test_command: str) -> _ScopableCommand:
    peeled = peel_uv_run_sync_flags(test_command)
    core = parse_config_command(peeled.core)
    admitted = (
        core.tool is ToolKind.PYTEST
        and core.raw is None
        and core.cwd_rel is None
        and not core.targets
        and not any(names_a_config_file(flag) for flag in core.base_flags)
    )
    if not admitted:
        raise _Declined(DeclineCause.UNSCOPABLE_COMMAND, f'{test_command!r} is not one root pytest run')
    return _ScopableCommand(peeled, core)


def _suite_shape(core: VerifyCmd, reader: Reader) -> _SuiteShape:
    """The configured suite's shape, or raises :class:`_Declined` for a pytest config this module cannot model."""
    config_path = pytest_config_path_for_command(core, reader)
    if config_path is None:
        return _shape_of(None, None)
    if posixpath.basename(config_path) != 'pyproject.toml':
        raise _unmodelled(f'{config_path} governs the suite')
    options = ini_options(reader(config_path))
    if options is None:
        raise _unmodelled(f'{config_path} has no [tool.pytest.ini_options] table')
    return _shape_of(options.get('testpaths'), options.get('python_files'))


def _shape_of(testpaths: object, python_files: object) -> _SuiteShape:
    """The shape these ini values give. With no ``testpaths`` pytest collects the whole tree, yet test files still mean tests/."""
    roots = None if testpaths is None else _declared_roots(testpaths)
    patterns = _python_files(python_files)
    if roots is None:
        return _SuiteShape(_DEFAULT_ROOTS, _WHOLE_TREE, patterns)
    return _SuiteShape(roots, roots, patterns)


def _unmodelled(detail: str) -> _Declined:
    return _Declined(DeclineCause.UNMODELLED_PYTEST_CONFIG, detail)


def _string_list(node: object) -> list[str] | None:
    """An ini ``args`` value as its strings: a whitespace-split str or a list of str, else None."""
    if isinstance(node, str):
        return node.split()
    if isinstance(node, list) and all(isinstance(item, str) for item in node):
        return list(node)
    return None


def _declared_roots(testpaths: object) -> tuple[str, ...]:
    """Declared ``testpaths`` as roots, or raises :class:`_Declined` for one that is empty, '.', a glob or outside the worktree."""
    roots = tuple(posixpath.normpath(value) for value in _string_list(testpaths) or ())
    if not roots or any(root == '.' or escapes_reader_root(root) or _GLOB_CHARACTERS & set(root) for root in roots):
        raise _unmodelled(f'testpaths {testpaths!r}')
    return roots


def _python_files(node: object) -> tuple[str, ...]:
    """The ``python_files`` patterns, pytest's default when unset, or raises :class:`_Declined` for an unreadable value."""
    if node is None:
        return _DEFAULT_PYTHON_FILES
    values = _string_list(node)
    if not values:
        raise _unmodelled(f'python_files {node!r}')
    return tuple(values)


def _is_tests_only(declared: Sequence[str], roots: tuple[str, ...]) -> bool:
    return bool(declared) and all(_under_roots(path, roots) for path in declared)


def _is_test_helper(path: str) -> bool:
    return path.endswith('.py') and classify_file(path, None) not in (FileKind.COLLECTABLE_TEST, FileKind.CONFTEST)


_DECLARED_KIND_RULES: tuple[tuple[DeclineCause, Callable[[str], bool]], ...] = (
    (DeclineCause.BLANKET_TRIGGER, lambda path: posixpath.basename(path) in _BLANKET_NAMES),
    (DeclineCause.CONFTEST, lambda path: classify_file(path, None) is FileKind.CONFTEST),
    (DeclineCause.TEST_HELPER, _is_test_helper),
    (DeclineCause.NON_PYTHON_TEST_FILE, lambda path: not path.endswith('.py')),
)


def _decline_on_declared_kinds(declared: Sequence[str]) -> None:
    """Decline on the first rule, in precedence order, that a declared path meets: its effect on other tests is unknown."""
    for cause, meets in _DECLARED_KIND_RULES:
        hits = sorted(path for path in declared if meets(path))
        if hits:
            raise _Declined(cause, ', '.join(hits))


def _candidates(existing_files: Sequence[str], shape: _SuiteShape, worktree: Path) -> _Selection:
    found = repo_wide_readers(worktree, shape.collection_roots)
    if found is None:
        raise _Declined(DeclineCause.READERS_UNAVAILABLE, 'git could not list them')
    touched = sorted({
        path for path in map(posixpath.normpath, existing_files)
        if classify_file(path, None) is FileKind.COLLECTABLE_TEST and shape.holds(path) and shape.collects_name_of(path)
    })
    readers = sorted(path for path in found if shape.collects_name_of(path) and path not in touched)
    return _Selection(tuple(touched), tuple(readers))


@dataclass(frozen=True)
class _Exclusions:
    """The collection excludes pytest applies that this module can read, as root-relative paths and globs."""

    paths: frozenset[str]
    globs: tuple[str, ...]

    def excludes(self, target: str) -> bool:
        """Whether pytest skips *target*, or a directory holding it, before collecting it."""
        return any(
            path in self.paths or any(fnmatch.fnmatchcase(path, pattern) for pattern in self.globs)
            for path in _collection_path_chain(target)
        )


def _exclusions(command: _ScopableCommand, targets: Sequence[str], reader: Reader) -> _Exclusions:
    """``--ignore``/``--ignore-glob`` from the command and its addopts, plus the literal conftest
    ``collect_ignore``/``collect_ignore_glob`` of every directory on the way to a target."""
    tokens = (*command.core.base_flags, *governing_addopts(command.core, reader))
    paths = {posixpath.normpath(value) for value in _option_values(tokens, '--ignore')}
    globs = [posixpath.normpath(value) for value in _option_values(tokens, '--ignore-glob')]
    directories = sorted({
        directory for target in targets for directory in _directory_chain(posixpath.dirname(target))
    })
    for directory in directories:
        ignored, ignored_globs = _conftest_excludes(directory, reader)
        paths |= ignored
        globs.extend(ignored_globs)
    return _Exclusions(frozenset(paths), tuple(globs))


def _option_values(tokens: Sequence[str], option: str) -> Iterator[str]:
    for index, token in enumerate(tokens):
        if token == option and index + 1 < len(tokens):
            yield tokens[index + 1]
        elif token.startswith(f'{option}='):
            yield token.removeprefix(f'{option}=')


def _collection_path_chain(target: str) -> Iterator[str]:
    """Every path pytest's walk visits on the way to *target*: each directory below the root, then *target*."""
    parts = target.split('/')
    for end in range(1, len(parts) + 1):
        yield '/'.join(parts[:end])


def _directory_chain(directory: str) -> Iterator[str]:
    """The root, then each directory down to *directory*: where a conftest governing it can sit."""
    yield '.'
    if directory and directory != '.':
        yield from _collection_path_chain(directory)


def _conftest_excludes(directory: str, reader: Reader) -> tuple[frozenset[str], tuple[str, ...]]:
    """The literal ``collect_ignore`` paths and ``collect_ignore_glob`` patterns of *directory*'s conftest, root-relative."""
    text = reader(posixpath.join(directory, 'conftest.py'))
    literal = _literal_collect_ignores(text) if text is not None else {}
    resolved = {
        name: [posixpath.normpath(posixpath.join(directory, entry)) for entry in literal.get(name, ())]
        for name in _COLLECT_IGNORE_NAMES
    }
    inside = {name: [path for path in paths if _is_below(path, directory)] for name, paths in resolved.items()}
    return frozenset(inside['collect_ignore']), tuple(inside['collect_ignore_glob'])


def _is_below(path: str, directory: str) -> bool:
    """Whether *path* lies under *directory*, the only place its conftest's excludes reach."""
    return not escapes_reader_root(path) if directory == '.' else path.startswith(f'{directory}/')


def _literal_collect_ignores(conftest_text: str) -> dict[str, tuple[str, ...]]:
    """Module-level ``collect_ignore``/``collect_ignore_glob`` assignments whose value is a literal list of str."""
    try:
        tree = ast.parse(conftest_text)
    except (SyntaxError, ValueError):
        return {}
    found: dict[str, tuple[str, ...]] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target, value = node.targets[0], node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            target, value = node.target, node.value
        else:
            continue
        if isinstance(target, ast.Name) and target.id in _COLLECT_IGNORE_NAMES:
            entries = _literal_strings(value)
            if entries is not None:
                found[target.id] = entries
    return found


def _literal_strings(value: ast.expr) -> tuple[str, ...] | None:
    try:
        literal = ast.literal_eval(value)
    except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
        return None
    if isinstance(literal, list | tuple) and all(isinstance(item, str) for item in literal):
        return tuple(literal)
    return None


def _filtered(selection: _Selection, command: _ScopableCommand, reader: Reader) -> _Selection:
    exclusions = _exclusions(command, selection.targets, reader)
    return _Selection(
        tuple(path for path in selection.touched if not exclusions.excludes(path)),
        tuple(path for path in selection.readers if not exclusions.excludes(path)),
    )


def _decline_on_unrunnable(selection: _Selection, command: _ScopableCommand, reader: Reader) -> None:
    """Decline a selection that would collect nothing, cannot be listed, or runs nothing under ``-m``."""
    if not selection.targets:
        raise _Declined(DeclineCause.NOTHING_COLLECTED, 'no touched test or repo-wide reader is collectable')
    unlistable = sorted(path for path in selection.targets if _is_unlistable(path))
    if unlistable:
        raise _Declined(DeclineCause.UNLISTABLE_PATH, ', '.join(unlistable))
    expression = deselecting_expression_for_command(command.peeled.core, selection.targets, reader)
    if expression is not None:
        raise _Declined(DeclineCause.ALL_DESELECTED, f'-m {expression!r} deselects every target')


def _is_unlistable(path: str) -> bool:
    """Whether a python_files pattern cannot name *path* literally: it would split on whitespace or glob."""
    return any(character.isspace() for character in path) or bool(_GLOB_CHARACTERS & set(path))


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


def _declined_reason(declined: _Declined) -> str:
    return _slot_reason(
        f'configured suite runs verbatim; tests-only selection declined ({declined.cause}: {declined.detail})',
    )
