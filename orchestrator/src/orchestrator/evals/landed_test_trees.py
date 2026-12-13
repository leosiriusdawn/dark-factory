"""Production's landed test files, their pytest node ids, and blinded trees to run them in.

The file rules are pre-registered in plans/live-shadow-eval-prd.md
§"Production's landed tests (task 11772)". A blinded tree is an arm's tree
with production's test files overlaid, exported into an opaque directory and
re-initialised as a fresh one-commit repo: no commit message, author, ref or
path in it names the arm, and tests that read git still find a repo.
"""

from __future__ import annotations

import ast
import asyncio
import re
import tarfile
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from types import MappingProxyType

from shared.git_async import run_git

from orchestrator.tree_removal import remove_tree

BLINDED_AUTHOR_NAME = 'Landed Test Check'
BLINDED_AUTHOR_EMAIL = 'landed-test-check@example.invalid'
BLINDED_MESSAGE = 'Tree under test\n'
_BLINDED_BRANCH = 'main'
_BLINDED_TREE_DIR = 'tree'
_ARCHIVE_NAME = 'tree.tar'
_NEUTRAL_COMMIT_CONFIG = (
    '-c', f'user.name={BLINDED_AUTHOR_NAME}',
    '-c', f'user.email={BLINDED_AUTHOR_EMAIL}',
    '-c', 'commit.gpgsign=false',
    '-c', 'core.hooksPath=/dev/null',
)

#: A test-support file sits under one of these directories or carries one of the names below.
_TEST_DIRECTORIES = frozenset({'tests', 'test'})
_CONFTEST = 'conftest.py'
#: A pytest file, matched against a file's whole name.
_PYTEST_FILE = re.compile(r'test_.*\.py|.*_test\.py')
#: A test this check cannot run: a source file of another language under a test directory or named like a test.
_OTHER_LANGUAGE_SUFFIXES = frozenset({'.rs', '.ts', '.tsx', '.js', '.jsx', '.mjs', '.cjs', '.go'})
_OTHER_LANGUAGE_TEST_STEM = re.compile(r'test_.*|.*_test|.*\.(?:test|spec)')
_LANDED_STATUSES = frozenset({'A', 'M'})


class LandedTreeError(RuntimeError):
    """A git command this module ran failed; the message names the command, its rc and stderr."""


@dataclass(frozen=True)
class LandedTestFiles:
    """What production's landed change brings to the check.

    ``overlay`` maps each landed test-support file to its bytes at the
    reference; ``tests`` are the pytest files among them; ``unsupported`` are
    landed tests in another language, which this check does not run.
    """

    overlay: Mapping[str, bytes]
    tests: tuple[str, ...]
    unsupported: tuple[str, ...]


@dataclass(frozen=True)
class NodeIds:
    """The pytest node ids a file defines; ``parse_error`` says why there are none when it would not parse."""

    ids: tuple[str, ...]
    parse_error: str | None = None


async def landed_test_files(project_root: Path, reference_sha: str) -> LandedTestFiles:
    """The test files the first-parent diff of *reference_sha* added or modified."""
    listing = await _git_text(
        project_root, 'diff', '--name-status', '--no-renames', '-z', f'{reference_sha}^1', reference_sha,
    )
    landed = _added_or_modified(listing)
    overlay = {
        path: await _git_bytes(project_root, 'cat-file', 'blob', f'{reference_sha}:{path}')
        for path in landed
        if _is_test_support(path)
    }
    return LandedTestFiles(
        overlay=MappingProxyType(overlay),
        tests=tuple(path for path in landed if _PYTEST_FILE.fullmatch(PurePosixPath(path).name)),
        unsupported=tuple(path for path in landed if _is_other_language_test(path)),
    )


def _added_or_modified(name_status_z: str) -> tuple[str, ...]:
    fields = name_status_z.split('\0')
    if fields and fields[-1] == '':
        fields.pop()
    return tuple(path for status, path in zip(fields[::2], fields[1::2], strict=True) if status in _LANDED_STATUSES)


def _is_test_support(path: str) -> bool:
    posix = PurePosixPath(path)
    in_test_directory = any(part in _TEST_DIRECTORIES for part in posix.parent.parts)
    return in_test_directory or posix.name == _CONFTEST or bool(_PYTEST_FILE.fullmatch(posix.name))


def _is_other_language_test(path: str) -> bool:
    posix = PurePosixPath(path)
    if posix.suffix not in _OTHER_LANGUAGE_SUFFIXES:
        return False
    in_test_directory = any(part in _TEST_DIRECTORIES for part in posix.parent.parts)
    return in_test_directory or bool(_OTHER_LANGUAGE_TEST_STEM.fullmatch(posix.stem))


def node_ids_in(path: str, source: str) -> NodeIds:
    """The pytest node ids of *source*: module-level ``test_*`` functions and ``test_*`` methods of ``Test*`` classes.

    A class with an ``__init__`` is skipped, as pytest skips it. A function's
    parametrizations share its one id.
    """
    try:
        module = ast.parse(source, filename=path)
    except (SyntaxError, ValueError) as exc:
        return NodeIds((), f'{type(exc).__name__}: {exc}')
    ids: list[str] = []
    for node in module.body:
        if function := _test_function_name(node):
            ids.append(f'{path}::{function}')
        elif isinstance(node, ast.ClassDef) and _is_test_class(node):
            ids.extend(f'{path}::{node.name}::{method}' for item in node.body if (method := _test_function_name(item)))
    return NodeIds(tuple(ids))


def _test_function_name(node: ast.stmt) -> str | None:
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name.startswith('test_'):
        return node.name
    return None


def _is_test_class(node: ast.ClassDef) -> bool:
    defines_init = any(
        isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef) and item.name == '__init__' for item in node.body
    )
    return node.name.startswith('Test') and not defines_init


async def materialise_blinded_tree(
    project_root: Path, sha: str, overlay: Mapping[str, bytes], scratch_root: Path,
) -> Path:
    """Export *sha*'s tree under an opaque directory of *scratch_root*, overlay it, and commit it neutrally.

    Returns the tree; :func:`release_blinded_tree` removes it. A failure
    removes the opaque directory before raising.
    """
    opaque = scratch_root / uuid.uuid4().hex
    tree = opaque / _BLINDED_TREE_DIR
    tree.mkdir(parents=True)
    try:
        await _export(project_root, sha, tree, opaque / _ARCHIVE_NAME)
        write_overlay(tree, overlay)
        await _git_text(tree, 'init', '-q', '-b', _BLINDED_BRANCH)
        await _git_text(tree, 'add', '-A', '--force')
        await _git_text(tree, *_NEUTRAL_COMMIT_CONFIG, 'commit', '-q', '--no-verify', '-m', BLINDED_MESSAGE)
    except BaseException:
        await remove_tree(opaque, ignore_errors=True)
        raise
    return tree


async def _export(project_root: Path, sha: str, tree: Path, archive: Path) -> None:
    await _git_text(project_root, 'archive', '--format=tar', f'--output={archive}', sha)
    try:
        with tarfile.open(archive) as tar:
            tar.extractall(tree, filter='data')
    finally:
        archive.unlink(missing_ok=True)


def write_overlay(tree: Path, overlay: Mapping[str, bytes]) -> None:
    """Write each overlay file into *tree*, replacing whatever the tree held at that path."""
    for relpath, data in overlay.items():
        posix = PurePosixPath(relpath)
        if posix.is_absolute() or '..' in posix.parts or not posix.parts:
            raise ValueError(f'an overlay path must stay inside the tree (got {relpath!r})')
        target = tree.joinpath(*posix.parts)
        if target.is_symlink():
            target.unlink()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)


async def release_blinded_tree(tree: Path) -> None:
    """Remove a tree :func:`materialise_blinded_tree` made, with its opaque directory."""
    if tree.name != _BLINDED_TREE_DIR:
        raise ValueError(f'not a blinded tree (got {tree})')
    await remove_tree(tree.parent)


async def _git_text(cwd: Path, *args: str) -> str:
    result = await run_git(['git', *args], cwd=cwd)
    if not result.ok:
        raise LandedTreeError(_failure(cwd, args, result.returncode, result.stderr))
    return result.stdout


async def _git_bytes(cwd: Path, *args: str) -> bytes:
    process = await asyncio.create_subprocess_exec(
        'git', *args, cwd=cwd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await process.communicate()
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    if process.returncode != 0:
        raise LandedTreeError(_failure(cwd, args, process.returncode, stderr.decode(errors='replace')))
    return stdout


def _failure(cwd: Path, args: tuple[str, ...], returncode: int | None, stderr: str) -> str:
    return f'git {" ".join(args)} failed in {cwd} (rc={returncode}): {stderr.strip()}'
