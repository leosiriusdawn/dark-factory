"""Bring the result of a remote review into this workstation, as if the review had run here.

What a review leaves is a verdict, a transcript and the leaked-markup records
its tool server spooled. The workflow that waits for the review has them
delivered and goes on as after a run of its own. Recovery publishes them in
its place, and then also files the records, charges the attempt and settles it.

Contract: ``plans/remote-agent-workers-prd.md`` §3 and §4.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final

from shared.config_dir import CONFIG_DIR_PREFIX

from orchestrator.agent_attempt_state import AttemptRecord, Owner, Settled
from orchestrator.agent_charges import AttemptCharges
from orchestrator.agent_collection import CollectedAttempt, CollectedFile, ResultRefused
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import Interrupted, OutputKind, RequestRef
from orchestrator.agent_publication import FileChange, PublicationConflict, carry_out
from orchestrator.agent_transcripts import restore_transcripts
from orchestrator.artifacts import MARKUP_OUTBOX, TaskArtifacts
from orchestrator.git_run import run_git
from orchestrator.mcp.verdict_tools import deliver_markup_outbox

__all__ = ['Delivered', 'ReviewPublisher', 'ReviewWorkspace', 'workspace_of_task']

logger = logging.getLogger(__name__)

_GIT_TIMEOUT_SECS: Final = 60.0
_ARTIFACT_MODE: Final = 0o644


@dataclass(frozen=True)
class ReviewWorkspace:
    """Where a task's review belongs on this workstation."""

    artifacts: TaskArtifacts
    checkout: Path | None
    """None when it is gone, so that nothing waits for a verdict."""
    config_dir: Path | None
    """The config dir of the task's sessions; None when it is gone with the checkout."""
    archive_root: Path


def workspace_of_task(worktree_base: Path, task_id: str, *, archive_root: Path) -> ReviewWorkspace:
    """The workspace of *task_id* as it is now."""
    checkout = worktree_base / task_id
    there = checkout.is_dir()
    return ReviewWorkspace(
        artifacts=TaskArtifacts.for_task(checkout, task_id), checkout=checkout if there else None,
        config_dir=checkout / '.task' / f'{CONFIG_DIR_PREFIX}{task_id}' if there else None,
        archive_root=archive_root)


@dataclass(frozen=True)
class Delivered:
    record: AttemptRecord
    withheld: str | None
    """Why there is no verdict, or None when it was published."""
    transcript_missing: str | None


class _Withheld(Exception):
    """A result holds no verdict the workflow may act on; the message says why."""


class ReviewPublisher:
    """Publishes reviews, for the workflow that waits for one and for recovery (``ResultPublisher``)."""

    def __init__(
        self, ledger: AgentLedger, charges: AttemptCharges, workspace_of: Callable[[str], ReviewWorkspace],
    ) -> None:
        """*workspace_of* names a task's workspace to recovery; a workflow says itself where it delivers."""
        self._ledger = ledger
        self._charges = charges
        self._workspace_of = workspace_of

    async def deliver(
        self, record: AttemptRecord, result: CollectedAttempt, into: ReviewWorkspace, *, by: Owner,
    ) -> Delivered:
        """Put *result* in place, the verdict last, because the workflow acts on it once it is there.

        Can be repeated after an interruption. ``ResultRefused`` for a file
        that no review leaves, before anything is written;
        ``PublicationConflict`` when a target changed under it.
        """
        changes = _outbox_changes(result, into)
        withheld = None
        try:
            changes.append(await _verdict_change(record, result, into))
        except _Withheld as reason:
            withheld = str(reason)
        restored = await asyncio.to_thread(
            restore_transcripts, result,
            # Without the task's own config dir only the archive is to gain the session.
            config_dir=into.config_dir or result.directory / 'sessions',
            cwd=into.artifacts.worktree, archive_root=into.archive_root)
        record = await carry_out(self._ledger, record, changes, by=by)
        return Delivered(record, withheld=withheld, transcript_missing=restored.missing)

    async def settle(self, ref: RequestRef, *, by: Owner) -> None:
        """End the attempt: everything it left is published, and it is charged or will not be."""
        await self._ledger.apply(ref, Settled(), by=by)

    async def publish(self, record: AttemptRecord, result: CollectedAttempt) -> None:
        """Deliver *result* in the place of a workflow that is gone, charge the attempt and settle it."""
        into = self._workspace_of(record.identity.task_id)
        try:
            delivered = await self.deliver(record, result, into, by=Owner.RECOVERY)
        except PublicationConflict as conflict:
            logger.warning('%s', conflict)
            return
        if into.checkout is not None:
            await asyncio.to_thread(deliver_markup_outbox, into.artifacts)
        await self._charges.ensure(delivered.record, result)
        await self.settle(record.ref, by=Owner.RECOVERY)

    async def write_off(self, record: AttemptRecord) -> None:
        """Charge an abandoned attempt as one whose cost is unknown, unless it was charged already."""
        await self._charges.ensure(record, None)


def _outbox_changes(result: CollectedAttempt, into: ReviewWorkspace) -> list[FileChange]:
    """The spooled leaked-markup records, each where ``deliver_markup_outbox`` looks for it."""
    files = result.files(OutputKind.MARKUP_OUTBOX)
    for file in files:
        if len(PurePosixPath(file.entry.path).parts) != 3:
            raise ResultRefused(f'{file.entry.path} is not {OutputKind.MARKUP_OUTBOX}/<server>/<record>')
    if into.checkout is None:
        return []
    return [_artifact_change(file, '/'.join((MARKUP_OUTBOX, *_below_its_kind(file))), into) for file in files]


async def _verdict_change(record: AttemptRecord, result: CollectedAttempt, into: ReviewWorkspace) -> FileChange:
    """The verdict in its place; ``_Withheld`` when there is none the workflow may act on.

    The worker and the result store judged it too, but the checkout here can
    have moved since.
    """
    role, outcome = record.identity.role, result.manifest.outcome
    if isinstance(outcome, Interrupted):
        raise _Withheld(f'the reviewer was stopped before it returned: {outcome.reason}')
    if (omission := result.omission(OutputKind.VERDICT)) is not None:
        raise _Withheld(omission.reason)
    files = [file for file in result.files(OutputKind.VERDICT) if _below_its_kind(file) == (f'{role}.json',)]
    if not files:
        raise _Withheld(f'the worker returned no verdict of {role}')
    [verdict] = files
    await asyncio.to_thread(_require_envelope_of, role, verdict.path)
    if into.checkout is None:
        raise _Withheld('the checkout is gone')
    await _require_head(into.checkout, record.pins.tip_sha)
    return _artifact_change(verdict, f'verdicts/{role}.json', into)


def _require_envelope_of(role: str, path: Path) -> None:
    try:
        envelope = json.loads(path.read_bytes())
    except (ValueError, RecursionError) as unreadable:
        raise _Withheld(f'the envelope is not JSON: {type(unreadable).__name__}') from unreadable
    named = envelope.get('role') if isinstance(envelope, dict) else None
    if named != role:
        raise _Withheld(f'the envelope is for role {named!r}, not {role}')


async def _require_head(checkout: Path, tip_sha: str) -> None:
    answer = await run_git(['git', 'rev-parse', 'HEAD'], checkout, timeout=_GIT_TIMEOUT_SECS)
    head = answer.stdout.strip() or answer.stderr.strip()
    if answer.returncode != 0 or head != tip_sha:
        raise _Withheld(f'the checkout is at {head}, not at the reviewed {tip_sha}')


def _below_its_kind(file: CollectedFile) -> tuple[str, ...]:
    """The path of *file* on the wire, without the directory of its kind."""
    return PurePosixPath(file.entry.path).parts[1:]


def _artifact_change(file: CollectedFile, name: str, into: ReviewWorkspace) -> FileChange:
    """*file* as the task artifact *name*."""
    return FileChange(target=name, source=file.path, path=into.artifacts.artifact_path(name), mode=_ARTIFACT_MODE)
