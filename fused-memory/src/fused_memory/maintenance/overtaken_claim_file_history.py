"""What changed a declared file on ``main`` after a note was written.

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7, "Candidates"
and "Judge" for the ``file_marker`` kind. The branch is the literal ``main``,
the rule ``middleware/done_provenance.py::_verify_commit_on_main`` applies.
A history git cannot read raises :class:`FileHistoryUnavailable`: an unknown
history is never reported as "no commit".
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Protocol

from shared.git_async import GitResult, run_git

from fused_memory.maintenance.link_adjudicator import cap_text
from fused_memory.maintenance.overtaken_claim_candidates import CommitSighting

MAIN_BRANCH = 'main'

GitRunner = Callable[..., Awaitable[GitResult]]


class FileHistoryUnavailable(Exception):
    def __init__(self, root: Path, detail: str) -> None:
        self.root = root
        self.detail = detail
        super().__init__(f'the {MAIN_BRANCH} history of {root} could not be read: {detail}')


class FileHistory(Protocol):
    async def newest_commit(
        self, root: Path, path: str, after: datetime,
    ) -> CommitSighting | None: ...

    async def patch_since(
        self, root: Path, path: str, after: datetime, field_chars: int,
    ) -> str: ...


def _log_argv(root: Path, path: str, after: datetime, *options: str) -> list[str]:
    return [
        'git', '-C', str(root), 'log', *options, f'--after={after.isoformat()}',
        MAIN_BRANCH, '--', path,
    ]


class GitFileHistory:
    def __init__(self, git_runner: GitRunner = run_git, timeout: float = 60.0) -> None:
        self._git_runner = git_runner
        self._timeout = timeout

    async def newest_commit(
        self, root: Path, path: str, after: datetime,
    ) -> CommitSighting | None:
        out = await self._log(root, _log_argv(root, path, after, '-1', '--format=%H%x09%cI'))
        line = out.strip()
        if not line:
            return None
        sha, committed_at = line.split('\t', 1)
        return CommitSighting(sha=sha, committed_at=datetime.fromisoformat(committed_at))

    async def patch_since(
        self, root: Path, path: str, after: datetime, field_chars: int,
    ) -> str:
        out = await self._log(
            root,
            _log_argv(root, path, after, '-p', '--no-color', '--no-ext-diff', '--format=commit %h %cI'),
        )
        return cap_text(out, field_chars)

    async def _log(self, root: Path, argv: Sequence[str]) -> str:
        try:
            result = await self._git_runner(argv, timeout=self._timeout)
        except OSError as exc:
            raise FileHistoryUnavailable(root, f'{type(exc).__name__}: {exc}') from exc
        if result.timed_out:
            raise FileHistoryUnavailable(root, f'git log timed out after {self._timeout}s')
        if not result.ok:
            raise FileHistoryUnavailable(
                root, f'git log exited {result.returncode}: {result.stderr.strip()}',
            )
        return result.stdout
