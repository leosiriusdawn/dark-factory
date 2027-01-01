"""Carry out the publication of a stored result, which can be interrupted anywhere and taken up again.

Every change is journaled as a step, with what is there before and after it,
before the first one is made. Whoever takes an interrupted publication up
again compares what it finds with those two images, so it repeats nothing and
overwrites nothing it did not expect. What belongs in a publication is for the
publishers to decide (``agent_review.py``).

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from shared.durability import durable_fsync

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    Held,
    HoldReason,
    Owner,
    PublicationPlanned,
    PublicationStep,
    Refusal,
    StepPublished,
    StepStanding,
)
from orchestrator.agent_ledger import AgentLedger

__all__ = ['FileChange', 'PublicationConflict', 'carry_out']

_STAGING_SUFFIX: Final = '.publishing'


class PublicationConflict(Exception):
    """A target holds neither image its step expects, so the attempt is held and nothing more was changed."""


@dataclass(frozen=True)
class FileChange:
    """One file a publication puts in place: *source*'s bytes at *path*."""

    target: str
    """What the journal calls it."""
    source: Path
    path: Path
    mode: int

    def step(self) -> PublicationStep:
        """This change as it would be made now."""
        return PublicationStep(target=self.target, before=self.image(), after=_image(self.source))

    def image(self) -> str | None:
        """The digest of what is at ``path`` now, or None."""
        return _image(self.path)

    def make(self) -> None:
        """Put the file in place, whole and durable or not at all."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        staging = self.path.with_name(self.path.name + _STAGING_SUFFIX)
        try:
            with self.source.open('rb') as source, staging.open('wb') as copy:
                shutil.copyfileobj(source, copy)
                copy.flush()
                os.fchmod(copy.fileno(), self.mode)
                durable_fsync(copy.fileno())
            os.replace(staging, self.path)
        except BaseException:
            staging.unlink(missing_ok=True)
            raise
        _sync_directory(self.path.parent)


async def carry_out(
    ledger: AgentLedger, record: AttemptRecord, changes: Sequence[FileChange], *, by: Owner,
) -> AttemptRecord:
    """Make *changes* in their order as *record*'s publication, and return its record with nothing left unpublished.

    A publication that was planned before is continued. Only *by*, the
    attempt's owner, may carry it out; anybody else gets ``LeaseRefused``
    before anything is written. ``PublicationConflict`` when a target changed
    in between.
    """
    record = await ledger.attempt(record.ref)
    if record.owner is not by:
        raise record.refusal(Refusal.NOT_OWNER, f'{by} may not publish it')
    record = await _planned(ledger, record, changes, by)
    wanted = {change.target: change for change in changes}
    for step in record.unpublished_steps:
        change = wanted[step.target]
        found = await asyncio.to_thread(change.image)
        match step.standing(found):
            case StepStanding.CONFLICT:
                raise await _held(ledger, record, step, found, by)
            case StepStanding.PENDING:
                await asyncio.to_thread(change.make)
            case StepStanding.APPLIED:
                pass
        record = (await ledger.apply(record.ref, StepPublished(target=step.target), by=by)).record
    return record


async def _planned(
    ledger: AgentLedger, record: AttemptRecord, changes: Sequence[FileChange], by: Owner,
) -> AttemptRecord:
    """*record* with a plan of which every step that is left is one of *changes*."""
    unwanted = {step.target for step in record.unpublished_steps} - {change.target for change in changes}
    if record.state is AttemptState.PUBLISHING and not unwanted:
        return record
    plan = PublicationPlanned(steps=tuple(await asyncio.to_thread(lambda: [change.step() for change in changes])))
    if record.state is not AttemptState.PUBLISHING:
        return (await ledger.apply(record.ref, plan, by=by)).record
    # A plan can only be replaced by way of a hold; both are journaled together, so nobody ever sees it held.
    dropped = Held(
        reason=HoldReason.PUBLICATION_CONFLICT, detail=f'{sorted(unwanted)} can no longer be published here',
        next_action='none: what can still be published is planned anew')
    return (await ledger.apply_all(record.ref, [(dropped, by), (plan, by)])).record


async def _held(
    ledger: AgentLedger, record: AttemptRecord, step: PublicationStep, found: str | None, by: Owner,
) -> PublicationConflict:
    detail = f'{step.target} is {found}, expected {step.before} before the publication or {step.after} after it'
    held = Held(
        reason=HoldReason.PUBLICATION_CONFLICT, detail=detail,
        next_action='look at what changed the target, then order a retry to replace it with the result')
    await ledger.apply(record.ref, held, by=by)
    return PublicationConflict(f'attempt {record.ref.request_id} of task {record.identity.task_id}: {detail}')


def _image(path: Path) -> str | None:
    try:
        with path.open('rb') as file:
            return hashlib.file_digest(file, 'sha256').hexdigest()
    except FileNotFoundError:
        return None


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        durable_fsync(fd)
    finally:
        os.close(fd)
