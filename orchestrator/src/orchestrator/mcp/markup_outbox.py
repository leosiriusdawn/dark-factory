"""Carry a sandboxed boundary guard's escalation records to the main checkout's queue.

The OS sandbox keeps ``<main>/data/escalations`` read-only, because it is the
escalation control plane (``plans/toolcall-markup-containment-prd.md`` D14). So
a sandboxed plan-tools spools each record its escalation sink would have filed
into an outbox under the task root, which it can write, and the unsandboxed
orchestrator delivers that outbox into the queue after the invocation, through
the same ``markup_sink.queue_delivery`` the direct path files with.
"""

from __future__ import annotations

import contextlib
import enum
import json
import logging
import os
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

from shared.mcp_markup_middleware import ResiduePreservation, SpooledResidue

from orchestrator.mcp import markup_journal, markup_sink

logger = logging.getLogger(__name__)

_ENTRY_SUFFIX = '.json'
_REJECTED_SUFFIX = '.rejected'

_T = TypeVar('_T')


@dataclass(frozen=True)
class MarkupOutbox:
    """Where one server's escalation records wait for the orchestrator.

    *spec* is the channel the records are filed under on delivery, and its
    ``server_label`` names their directory under *root*.
    """

    root: Path
    spec: markup_sink.MarkupSinkSpec

    @property
    def records_dir(self) -> Path:
        return self.root / self.spec.server_label


class MalformedOutboxEntry(ValueError):
    """An outbox entry that does not parse as an :class:`OutboxEntry`."""


def _field(raw: dict[str, Any], key: str, kind: type[_T]) -> _T:
    value = raw.get(key)
    if not isinstance(value, kind):
        raise MalformedOutboxEntry(
            f'{key} is {type(value).__name__}, not {kind.__name__}'
        )
    return value


@dataclass(frozen=True)
class OutboxEntry:
    """One spooled record, with the worktree and subject it was attributed to."""

    worktree: Path
    subject_task_id: str
    record: dict[str, Any]

    @classmethod
    def from_json(cls, text: str | bytes) -> OutboxEntry:
        """Parse an entry the agent could have written. Raises :class:`MalformedOutboxEntry`."""
        try:
            raw = json.loads(text)
        except ValueError as exc:
            raise MalformedOutboxEntry(f'not JSON: {exc}') from exc
        if not isinstance(raw, dict):
            raise MalformedOutboxEntry(f'the entry is {type(raw).__name__}, not dict')
        return cls(
            worktree=Path(_field(raw, 'worktree', str)),
            subject_task_id=_field(raw, 'subject_task_id', str),
            record=_field(raw, 'record', dict),
        )

    def to_json(self) -> str:
        """The entry as one JSON line with no envelope literal left verbatim.

        The caller is handed this file's path, so it is encoded as the markup
        journal is, for the same reason.
        """
        return markup_journal.encode_journal_line({
            'worktree': str(self.worktree),
            'subject_task_id': self.subject_task_id,
            'record': self.record,
        })


def _spool(records_dir: Path, entry: OutboxEntry) -> SpooledResidue | markup_sink.RecordLost:
    """Write *entry* atomically under *records_dir*.

    Staged under a hidden ``.tmp`` name and fsync'd, then renamed into place,
    so a delivery never reads a partial entry. The name leads with the write
    time, so the sorted names are the write order.
    """
    name = f'{time.time_ns():020d}-{os.getpid()}-{uuid.uuid4().hex}{_ENTRY_SUFFIX}'
    final = (records_dir / name).absolute()
    staged = final.with_name(f'.{name}.tmp')
    try:
        records_dir.mkdir(parents=True, exist_ok=True)
        with staged.open('w', encoding='utf-8') as handle:
            handle.write(entry.to_json())
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(staged, final)
    except OSError as exc:
        with contextlib.suppress(OSError):
            staged.unlink(missing_ok=True)
        return markup_sink.RecordLost(markup_sink.LossCause.OUTBOX_UNWRITABLE, exc)
    return SpooledResidue(str(final))


def outbox_escalation_sink(
    outbox: MarkupOutbox,
    *,
    worktree: Path,
    subject_task_id: Callable[[], str],
    loss_sink: Callable[[dict[str, Any]], Awaitable[object]],
) -> Callable[[dict[str, Any]], Awaitable[ResiduePreservation]]:
    """The escalation sink of a guard that cannot write the queue: it spools instead.

    The record sink's shell is ``markup_sink``'s, so attribution, the eval-lane
    gate and loss accounting are the direct sink's. Each record answers the
    ``SpooledResidue`` naming its entry, so the caller is told where its
    payload is, or ``None`` when the outbox could not be written.
    """
    return markup_sink.make_record_sink(
        worktree=worktree,
        subject_task_id=subject_task_id,
        loss_sink=loss_sink,
        deliver=lambda entry_worktree, subject, record: _spool(
            outbox.records_dir, OutboxEntry(entry_worktree, subject, record),
        ),
    )


@dataclass(frozen=True)
class OutboxDelivery:
    """How one delivery settled the outbox's entries."""

    filed: int
    kept: int
    rejected: int


class _Settled(enum.Enum):
    FILED = 'filed'
    REJECTED = 'rejected'


def deliver_outbox(
    outbox: MarkupOutbox,
    *,
    worktree: Path,
    resolve_root: Callable[[Path], Path | None] = markup_sink.resolve_project_root,
    open_channel: Callable[[Path], tuple[Any, Any] | None] = markup_sink.open_escalation_channel,
) -> OutboxDelivery:
    """File every entry in *outbox* into the main checkout's queue. NEVER raises.

    The project root is resolved from *worktree*, the delivering lane, which
    exists; an entry's own worktree may not. That happens only when an entry
    is waiting, so an empty outbox costs one directory listing.

    A filed entry is removed and a malformed one renamed ``.rejected``. Any
    other entry stays for the next delivery, so a queue outage delays a record
    and never loses it.
    """
    entries: list[Path] = []
    settled: Counter[_Settled] = Counter()
    try:
        entries = sorted(outbox.records_dir.glob(f'*{_ENTRY_SUFFIX}'))
        if entries:
            for outcome in _deliver_entries(entries, outbox.spec, worktree, resolve_root, open_channel):
                settled[outcome] += 1
    except Exception:
        logger.exception(
            'markup outbox: delivering %s failed; its remaining entries stay for '
            'the next delivery', outbox.records_dir,
        )
    filed, rejected = settled[_Settled.FILED], settled[_Settled.REJECTED]
    report = OutboxDelivery(filed=filed, kept=len(entries) - filed - rejected, rejected=rejected)
    if report.filed:
        logger.info(
            'markup outbox: filed %d record(s) from %s into the escalation queue',
            report.filed, outbox.records_dir,
        )
    if report.kept:
        logger.error(
            'markup outbox: %d entry(ies) under %s were not filed and stay for the '
            'next delivery', report.kept, outbox.records_dir,
        )
    return report


def _deliver_entries(
    entries: list[Path],
    spec: markup_sink.MarkupSinkSpec,
    worktree: Path,
    resolve_root: Callable[[Path], Path | None],
    open_channel: Callable[[Path], tuple[Any, Any] | None],
) -> Iterator[_Settled]:
    """File *entries* in order, yielding each one that was settled.

    Stops at the first entry the queue itself is unavailable for, because
    every later entry would fail the same way.
    """
    project_root = resolve_root(worktree)
    if project_root is None:
        logger.error(
            'markup outbox: could not resolve the project root from %s, so no '
            'entry is filed', worktree,
        )
        return
    deliver = markup_sink.queue_delivery(
        spec=spec, resolve_root=lambda _worktree: project_root, open_channel=open_channel,
    )
    for path in entries:
        try:
            entry = OutboxEntry.from_json(path.read_bytes())
        except MalformedOutboxEntry as exc:
            path.rename(path.with_name(path.name + _REJECTED_SUFFIX))
            logger.error(
                'markup outbox: set the malformed entry %s aside as %s: %s',
                path, _REJECTED_SUFFIX, exc,
            )
            yield _Settled.REJECTED
            continue
        result = deliver(entry.worktree, entry.subject_task_id, entry.record)
        if not isinstance(result, markup_sink.RecordLost):
            path.unlink()
            yield _Settled.FILED
        elif result.cause is markup_sink.LossCause.SUBMIT_FAILED:
            logger.error(
                'markup outbox: the escalation queue refused %s; it stays for the '
                'next delivery', path, exc_info=result.error,
            )
        else:
            return
