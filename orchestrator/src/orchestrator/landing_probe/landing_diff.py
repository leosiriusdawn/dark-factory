"""Which test functions one landing modified, and how many test-support files it changed.

Blocking: every call runs git through
``shared/src/shared/quality_series/git_lines.py::git_output``, so it raises that
module's typed ``GitTimeout`` / ``GitUnavailable`` / ``GitObjectMissing``. An
async caller runs it in ``asyncio.to_thread``.

A test file is one ``function_shapes.is_test_file`` accepts. A SUPPORT file is
any other changed ``.py`` file that is a ``conftest.py`` or lies under a
``tests`` or ``test`` directory: a landing that changes one may change what the
pre-edit tests see without editing them, so the count is recorded beside the
functions. Added and deleted test files carry no pre-edit version of an
existing function, so only modified and renamed ones are compared.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import PurePosixPath

from shared.quality_series.git_lines import git_output

from orchestrator.landing_probe.function_shapes import (
    UnparsableTestSource,
    is_test_file,
    modified_test_functions,
)

__all__ = ['LandingTestDiff', 'ModifiedTestFile', 'landing_test_diff']

_TEST_DIRS = frozenset({'tests', 'test'})


@dataclass(frozen=True)
class ModifiedTestFile:
    """A test file the landing modified, by its pre-landing and landed paths, with the functions it changed."""

    old_path: str
    new_path: str
    functions: tuple[str, ...]


@dataclass(frozen=True)
class LandingTestDiff:
    """What one landing did to the test tree."""

    modified_files: tuple[ModifiedTestFile, ...]
    support_files_changed: int
    unparsable_files: tuple[str, ...]

    @property
    def modified_function_count(self) -> int:
        return sum(len(entry.functions) for entry in self.modified_files)


@dataclass(frozen=True)
class _Change:
    status: str
    old_path: str
    new_path: str


def landing_test_diff(
    repo: str | os.PathLike[str], base_sha: str, sha: str, *, timeout_s: float,
) -> LandingTestDiff:
    """The test functions ``base_sha..sha`` modified, its support-file count and its unparsable test files."""
    raw = git_output(
        repo, ['diff', '--name-status', '-M', '-z', base_sha, sha], timeout_s, objects=(base_sha, sha),
    )
    modified: list[ModifiedTestFile] = []
    unparsable: list[str] = []
    support = 0
    for change in _parse_name_status(raw):
        if _is_support_file(change.old_path) or _is_support_file(change.new_path):
            support += 1
            continue
        if change.status not in ('M', 'R') or not is_test_file(change.new_path):
            continue
        old_source = _show(repo, base_sha, change.old_path, timeout_s)
        new_source = _show(repo, sha, change.new_path, timeout_s)
        try:
            functions = modified_test_functions(old_source, new_source)
        except UnparsableTestSource:
            unparsable.append(change.new_path)
            continue
        if functions:
            modified.append(ModifiedTestFile(change.old_path, change.new_path, functions))
    return LandingTestDiff(
        modified_files=tuple(modified), support_files_changed=support, unparsable_files=tuple(unparsable),
    )


def _parse_name_status(raw: bytes) -> list[_Change]:
    """``git diff --name-status -z`` records: a status, then one path, or two for a rename or copy."""
    fields = raw.decode(errors='surrogateescape').split('\0')
    changes: list[_Change] = []
    index = 0
    while index < len(fields) and fields[index]:
        status = fields[index][0]
        if status in ('R', 'C'):
            old_path, new_path = fields[index + 1], fields[index + 2]
            index += 3
        else:
            old_path = new_path = fields[index + 1]
            index += 2
        changes.append(_Change(status, old_path, new_path))
    return changes


def _is_support_file(path: str) -> bool:
    pure = PurePosixPath(path)
    if pure.suffix != '.py' or is_test_file(path):
        return False
    return pure.name == 'conftest.py' or bool(_TEST_DIRS.intersection(pure.parts[:-1]))


def _show(repo: str | os.PathLike[str], rev: str, path: str, timeout_s: float) -> str:
    return git_output(repo, ['show', f'{rev}:{path}'], timeout_s, objects=(rev,)).decode(errors='replace')
