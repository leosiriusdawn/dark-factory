"""The read-only git queries the schedule's state needs; synchronous, so call off the loop thread.

Every query answers None, with a WARNING, when git fails, so a caller degrades instead of raising.
"""
from __future__ import annotations

import logging
import subprocess
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, TypeVar

from shared.contained_git_env import contained_git_env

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

    def is_ancestor(self, a: str, b: str) -> bool | None: ...

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None: ...


@dataclass(frozen=True)
class GitCli:
    """``git -C <repo>`` under ``contained_git_env``, so it never reads an enclosing or inherited repository."""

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

    def is_ancestor(self, a: str, b: str) -> bool | None:
        """Whether *a* is *b* or an ancestor of it; git answers no with exit 1, so only another exit is None."""
        proc = self._completed('merge-base', '--is-ancestor', a, b)
        if proc is None:
            return None
        if proc.returncode in (0, 1):
            return proc.returncode == 0
        self._warn_exit(proc)
        return None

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
        proc = self._completed(*args, stdin=stdin)
        if proc is None:
            return None
        if proc.returncode != 0:
            self._warn_exit(proc)
            return None
        return proc.stdout

    def _completed(self, *args: str, stdin: bytes | None = None) -> subprocess.CompletedProcess[bytes] | None:
        """The finished git process, whatever its exit; None when it could not run or timed out."""
        command = ['git', '-C', str(self.repo), *args]
        try:
            return subprocess.run(
                command, input=stdin, capture_output=True, check=False, timeout=self.timeout_secs,
                env=contained_git_env(self.repo),
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            logger.warning('merge test schedule: %s failed: %s', ' '.join(command), exc)
            return None

    @staticmethod
    def _warn_exit(proc: subprocess.CompletedProcess[bytes]) -> None:
        stderr = _decode(proc.stderr).strip()[:500]
        logger.warning('merge test schedule: %s exited %d: %s', ' '.join(proc.args), proc.returncode, stderr)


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
