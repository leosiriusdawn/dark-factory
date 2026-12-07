"""The read-only git queries the schedule's state needs; synchronous, so call off the loop thread.

Every query answers None, with a WARNING, when git fails, so a caller degrades instead of raising.
"""
from __future__ import annotations

import logging
import os
import subprocess
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, TypeVar

logger = logging.getLogger(__name__)

GIT_TIMEOUT_SECS = 60.0

_Parsed = TypeVar('_Parsed')


class ScheduleGit(Protocol):
    def resolve_commit(self, rev: str) -> str | None: ...

    def main_head(self) -> str | None: ...

    def first_parent(self, commit: str, limit: int) -> tuple[str, ...] | None: ...

    def tree_entries(self, commit: str) -> Mapping[str, str] | None: ...

    def changed_paths(self, a: str, b: str) -> frozenset[str] | None: ...

    def merge_base(self, a: str, b: str) -> str | None: ...

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None: ...


@dataclass(frozen=True)
class GitCli:
    """``git -C <repo>`` with discovery stopped at *repo*, so it never reads an enclosing repository."""

    repo: Path
    main_ref: str = 'main'
    timeout_secs: float = GIT_TIMEOUT_SECS

    def resolve_commit(self, rev: str) -> str | None:
        out = self._run('rev-parse', '--verify', '--quiet', f'{rev}^{{commit}}')
        return None if out is None else _decode(out).strip() or None

    def main_head(self) -> str | None:
        return self.resolve_commit(self.main_ref)

    def first_parent(self, commit: str, limit: int) -> tuple[str, ...] | None:
        out = self._run('rev-list', '--first-parent', f'--max-count={limit}', commit)
        return None if out is None else tuple(_decode(out).split())

    def tree_entries(self, commit: str) -> Mapping[str, str] | None:
        out = self._run('ls-tree', '-r', '-z', commit)
        return None if out is None else self._parsed('ls-tree', _parse_ls_tree, out)

    def changed_paths(self, a: str, b: str) -> frozenset[str] | None:
        out = self._run('diff', '--name-only', '-z', '--no-renames', a, b)
        return None if out is None else frozenset(_decode(path) for path in out.split(b'\0') if path)

    def merge_base(self, a: str, b: str) -> str | None:
        out = self._run('merge-base', a, b)
        return None if out is None else _decode(out).strip() or None

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None:
        wanted = list(ids)
        if not wanted:
            return {}
        out = self._run('cat-file', '--batch', stdin=''.join(f'{oid}\n' for oid in wanted).encode('ascii'))
        return None if out is None else self._parsed('cat-file', lambda raw: _parse_batch(wanted, raw), out)

    def _parsed(self, what: str, parse: Callable[[bytes], _Parsed], out: bytes) -> _Parsed | None:
        try:
            return parse(out)
        except (ValueError, IndexError) as exc:
            logger.warning('merge test schedule: could not parse git %s output in %s: %s', what, self.repo, exc)
            return None

    def _run(self, *args: str, stdin: bytes | None = None) -> bytes | None:
        command = ['git', '-C', str(self.repo), *args]
        try:
            proc = subprocess.run(
                command, input=stdin, capture_output=True, check=False, timeout=self.timeout_secs, env=self._env(),
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            logger.warning('merge test schedule: %s failed: %s', ' '.join(command), exc)
            return None
        if proc.returncode != 0:
            stderr = _decode(proc.stderr).strip()[:500]
            logger.warning('merge test schedule: %s exited %d: %s', ' '.join(command), proc.returncode, stderr)
            return None
        return proc.stdout

    def _env(self) -> dict[str, str]:
        return {
            **os.environ,
            'LC_ALL': 'C',
            'LANG': 'C',
            'GIT_CEILING_DIRECTORIES': str(self.repo.resolve().parent),
        }


def _decode(raw: bytes) -> str:
    return raw.decode('utf-8', 'surrogateescape')


def _parse_ls_tree(raw: bytes) -> dict[str, str]:
    entries: dict[str, str] = {}
    for record in raw.split(b'\0'):
        if not record:
            continue
        header, path = record.split(b'\t', 1)
        _mode, kind, oid = header.split(b' ')
        if kind == b'blob':
            entries[_decode(path)] = _decode(oid)
    return entries


def _parse_batch(wanted: Sequence[str], raw: bytes) -> dict[str, bytes]:
    contents: dict[str, bytes] = {}
    position = 0
    for oid in wanted:
        end = raw.index(b'\n', position)
        header = raw[position:end].split(b' ')
        if len(header) != 3:
            raise ValueError(f'object {oid} not returned: {_decode(raw[position:end])}')
        start = end + 1
        size = int(header[2])
        contents[oid] = raw[start:start + size]
        position = start + size + 1
    return contents
