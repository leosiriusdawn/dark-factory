"""Carry a sandboxed boundary guard's escalation records to the main checkout's queue.

The OS sandbox keeps ``<main>/data/escalations`` read-only, because it is the
escalation control plane (``plans/toolcall-markup-containment-prd.md`` D14). So
a sandboxed plan-tools spools each record its escalation sink would have filed
into an outbox under the task root, which it can write, and the unsandboxed
orchestrator delivers that outbox into the queue after the invocation, through
the same ``markup_sink.queue_delivery`` the direct path files with.

The worktree-local copy task 4584 retired died with the lane unread
(``markup_sink.make_escalation_sink``). The outbox does not: it lives under
the task root, outside the lane, and the orchestrator delivers it after every
invocation, so the caller's "preserved" names a record on its way to the
queue. One residual remains: an entry still undeliverable after a task's final
invocation is never read again; that delivery logs it at ERROR, naming the
directory.

The outbox is inside the agent's write set, so every entry is untrusted. One
the writer could not have produced is set aside as ``.rejected`` and never
ends the walk; what a forged well-formed entry can still file is bounded in
D14. The outbox's two directories are agent-writable too, so delivery opens
each without following a symlink and acts on entries only relative to it.
"""

from __future__ import annotations

import enum
import json
import logging
import os
import stat
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

from shared import safe_io
from shared.mcp_markup_middleware import ResiduePreservation, SpooledResidue

from orchestrator.mcp import markup_journal, markup_sink

if TYPE_CHECKING:
    from escalation.filing import EscalationFiler

logger = logging.getLogger(__name__)

_ENTRY_SUFFIX = '.json'
_REJECTED_SUFFIX = '.rejected'
_REAL_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW

#: Far above any one tool call's payload after the entry's escaping. A larger
#: entry is not the writer's, and is never read into the orchestrator.
MAX_ENTRY_BYTES = 16 * 1024 * 1024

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
        except (ValueError, RecursionError) as exc:
            raise MalformedOutboxEntry(f'not JSON: {exc!r}') from exc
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


def _read_entry(dir_fd: int, name: str) -> OutboxEntry:
    """Read and parse the entry *name* in *dir_fd*. Raises :class:`MalformedOutboxEntry`.

    Opened without following a symlink and without blocking on a FIFO, and
    read only when it is a regular file of at most :data:`MAX_ENTRY_BYTES`.
    """
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
        with os.fdopen(fd, 'rb') as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise MalformedOutboxEntry('not a regular file')
            if info.st_size > MAX_ENTRY_BYTES:
                raise MalformedOutboxEntry(f'{info.st_size} bytes, over {MAX_ENTRY_BYTES}')
            text = handle.read(MAX_ENTRY_BYTES + 1)
    except OSError as exc:
        raise MalformedOutboxEntry(f'unreadable: {exc}') from exc
    if len(text) > MAX_ENTRY_BYTES:
        raise MalformedOutboxEntry(f'grew past {MAX_ENTRY_BYTES} bytes while read')
    return OutboxEntry.from_json(text)


def has_outbox(root: Path) -> bool:
    """Whether anything is at the outbox root *root* for a delivery to read.

    Nothing creates the root ahead of time: the first spool creates it
    (:func:`_spool`), so a task whose servers never spooled has none. One
    ``lstat``. A symlink or a stray file there still counts, so the delivery
    reaches it and refuses it with a log line (:func:`_open_records_dir`).
    """
    return os.path.lexists(root)


def _spool(records_dir: Path, entry: OutboxEntry) -> SpooledResidue | markup_sink.RecordLost:
    """Write *entry* atomically under *records_dir*, creating the outbox if it is the first.

    Written durably through ``shared/src/shared/safe_io.py::atomic_write_text``,
    so a delivery never reads a partial entry. The name leads with the write
    time, so the sorted names are the write order. :func:`has_outbox` relies
    on this being what creates the outbox root.
    """
    name = f'{time.time_ns():020d}-{os.getpid()}-{uuid.uuid4().hex}{_ENTRY_SUFFIX}'
    final = (records_dir / name).absolute()
    try:
        safe_io.atomic_write_text(final, entry.to_json(), fsync=True, mkdir=True)
    except OSError as exc:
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

    The record sink's shell is ``markup_sink``'s, so attribution and loss
    accounting are the direct sink's. Each record answers the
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
    open_channel: Callable[[Path], EscalationFiler | None] = markup_sink.open_escalation_channel,
) -> OutboxDelivery:
    """File every entry in *outbox* into the main checkout's queue. NEVER raises.

    The project root is resolved from *worktree*, the delivering lane, which
    exists; an entry's own worktree may not. That happens only when an entry
    is waiting, so an empty outbox costs one directory listing.

    A filed entry is removed. One the writer could not have produced is
    renamed ``.rejected``: unreadable, not a regular file, over
    :data:`MAX_ENTRY_BYTES`, not an :class:`OutboxEntry`, or holding a record
    the queue refuses with anything but an ``OSError``. Any other entry stays
    for the next delivery, so a queue outage delays a record and never loses
    it.
    """
    names: list[str] = []
    settled: Counter[_Settled] = Counter()
    dir_fd: int | None = None
    try:
        dir_fd = _open_records_dir(outbox)
        if dir_fd is not None:
            names = sorted(name for name in os.listdir(dir_fd) if name.endswith(_ENTRY_SUFFIX))
            for outcome in _deliver_entries(
                dir_fd, names, outbox.records_dir, outbox.spec, worktree, resolve_root, open_channel,
            ):
                settled[outcome] += 1
    except Exception:
        logger.exception(
            'markup outbox: delivering %s failed; its remaining entries stay for '
            'the next delivery', outbox.records_dir,
        )
    finally:
        if dir_fd is not None:
            os.close(dir_fd)
    filed, rejected = settled[_Settled.FILED], settled[_Settled.REJECTED]
    report = OutboxDelivery(filed=filed, kept=len(names) - filed - rejected, rejected=rejected)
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


def _open_records_dir(outbox: MarkupOutbox) -> int | None:
    """Open the outbox's real records directory. ``None`` when there is none.

    Neither the outbox root nor its records directory is followed through a
    symlink, because Landlock bounds what the agent writes, not where a link
    it plants points. The task root above them is not the agent's to replace.
    """
    root_fd = _open_real_directory(outbox.root)
    if root_fd is None:
        return None
    try:
        return _open_real_directory(outbox.records_dir, dir_fd=root_fd)
    finally:
        os.close(root_fd)


def _open_real_directory(path: Path, *, dir_fd: int | None = None) -> int | None:
    """Open *path*, or its last component in *dir_fd*, as a directory that is no symlink.

    ``None`` when it is absent, the common case, or not a real directory,
    which is logged.
    """
    try:
        return os.open(path if dir_fd is None else path.name, _REAL_DIRECTORY, dir_fd=dir_fd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        logger.error(
            'markup outbox: %s is not a real directory (%s), so nothing is delivered',
            path, exc.strerror,
        )
        return None


def _deliver_entries(
    dir_fd: int,
    names: list[str],
    records_dir: Path,
    spec: markup_sink.MarkupSinkSpec,
    worktree: Path,
    resolve_root: Callable[[Path], Path | None],
    open_channel: Callable[[Path], EscalationFiler | None],
) -> Iterator[_Settled]:
    """File the entries *names* in *dir_fd* in order, yielding each one that was settled.

    Every entry is reached only relative to *dir_fd*; *records_dir* names it
    in the log. Resolves nothing when there is no entry. Stops at the first
    entry the queue itself is unavailable for, because every later entry
    would fail the same way. No single entry's content ends the walk.
    """
    if not names:
        return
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
    for name in names:
        try:
            entry = _read_entry(dir_fd, name)
        except MalformedOutboxEntry as exc:
            if _set_aside(dir_fd, name, f'it is malformed: {exc}', records_dir):
                yield _Settled.REJECTED
            continue
        result = deliver(entry.worktree, entry.subject_task_id, entry.record)
        if not isinstance(result, markup_sink.RecordLost):
            os.unlink(name, dir_fd=dir_fd)
            yield _Settled.FILED
        elif result.cause is not markup_sink.LossCause.SUBMIT_FAILED:
            return
        elif isinstance(result.error, OSError):
            logger.error(
                'markup outbox: the escalation queue refused %s; it stays for the '
                'next delivery', records_dir / name, exc_info=result.error,
            )
        elif _set_aside(dir_fd, name, f'the queue refused its record: {result.error!r}', records_dir):
            yield _Settled.REJECTED


def _set_aside(dir_fd: int, name: str, reason: str, records_dir: Path) -> bool:
    """Rename the rejected entry *name* in *dir_fd* aside as ``.rejected``. ``False`` when even that failed."""
    path = records_dir / name
    try:
        os.rename(name, name + _REJECTED_SUFFIX, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
    except OSError:
        logger.error(
            'markup outbox: could not set %s aside, so it is skipped and stays; %s',
            path, reason, exc_info=True,
        )
        return False
    logger.error('markup outbox: set %s aside as %s, because %s', path, _REJECTED_SUFFIX, reason)
    return True
