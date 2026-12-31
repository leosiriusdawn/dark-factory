"""DF's reader and writer of reify's REIFY_VERIFY_EVENT_LOG verify event channel.

The channel is newline-delimited C2 v1 JSON records. This module writes DF's own
``channel_open`` header and applies C3 rules 1 (presence) and 3 (the failed
run_all members), reads what one named member did, and reads the ``build_cache`` events of the canonical build
primitive (plans/canonical-build-path-shared-cache-prd.md C6) through
``build_cache_facts.py``. The contract's home is reify
``docs/prds/v0_6/run-all-runner-infra-harness.md`` §4 C2/C3, as amended by reify
retro-critic ruling R1; reify's reference reader is
``tests/infra/verify_events.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import os
import stat
import tempfile
import time
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from shared.asyncio_tasks import await_all_through_cancels

from orchestrator.build_cache_facts import BuildCacheFacts, from_event
from orchestrator.verify_categories import IncompleteRunCause

logger = logging.getLogger(__name__)

VERIFY_EVENT_LOG_ENV = 'REIFY_VERIFY_EVENT_LOG'
SCHEMA_VERSION = 1
CHANNEL_OPEN_EVENT = 'channel_open'
BUILD_CACHE_EVENT = 'build_cache'

# A run_all member whose last attempt exited with one of these did not finish:
# timeout's TERM (124) or KILL (137), per reify
# tests/infra/run-all-member-budget-lib.sh::member_budget_run.
MEMBER_KILLED_RCS = frozenset({124, 137})


def encode_channel_open(*, role: str, verify_id: str) -> bytes:
    record = {
        'v': SCHEMA_VERSION,
        'ts_ns': time.time_ns(),
        'pid': os.getpid(),
        'event': CHANNEL_OPEN_EVENT,
        'role': role,
        'verify_id': verify_id,
    }
    return json.dumps(record, separators=(',', ':')).encode() + b'\n'


class MemberOutcome(StrEnum):
    """What one named member of a run_all did; ``ABSENT``: the run finished and ran no such member."""

    PASSED = 'passed'
    FAILED = 'failed'
    ABSENT = 'absent'
    NO_VERDICT = 'no_verdict'


@dataclass(frozen=True)
class RunFinish:
    failed: tuple[str, ...]
    complete: bool
    interrupted: bool


@dataclass(frozen=True)
class MemberFinish:
    member: str
    attempt: int
    rc: int


@dataclass(frozen=True)
class VerifyEventChannel:
    """The facts one verify leg's channel carried; the default is an absent channel."""

    present: bool = False
    run_starts: int = 0
    run_finishes: tuple[RunFinish, ...] = ()
    member_finishes: tuple[MemberFinish, ...] = ()
    fatal_slot_timeouts: int = 0
    soft_slot_timeouts: int = 0
    skipped_lines: int = 0
    build_cache: tuple[BuildCacheFacts, ...] = ()

    def _ran_run_all(self) -> bool:
        return self.present and bool(self.run_starts or self.run_finishes)

    def failed_run_all_members(self) -> list[str] | None:
        """C3 rule 3: None = no run_all reported here, so DF names no members.

        [] names no member: from an interrupted run, or from a complete one
        that recorded no failure; :meth:`incomplete_run_cause` tells them apart.
        """
        if not self._ran_run_all():
            return None
        if len(self.run_finishes) != self.run_starts:
            return []
        if not all(finish.complete for finish in self.run_finishes):
            return []
        return list(dict.fromkeys(name for finish in self.run_finishes for name in finish.failed))

    def incomplete_run_cause(self) -> IncompleteRunCause | None:
        """Why this channel's run_all reached no verdict.

        None when it did, none ran, or its records cannot prove otherwise.
        """
        if not self._ran_run_all():
            return None
        if self._run_was_cut_short():
            return IncompleteRunCause.RUN_INTERRUPTED
        failed = self.failed_run_all_members() or []
        if failed and all(self._last_rc(name) in MEMBER_KILLED_RCS for name in failed):
            return IncompleteRunCause.MEMBER_KILLED
        return None

    def member_outcome(self, member: str) -> MemberOutcome:
        """What ``member`` did here, from its own finish record.

        ``run_finish`` cannot tell: a run of one member lists every other one as
        skipped, and the producer omits names past its record limit.
        """
        if not self._ran_run_all() or self._run_was_cut_short():
            return MemberOutcome.NO_VERDICT
        rc = self._last_rc(member)
        if rc is None:
            return MemberOutcome.NO_VERDICT if self.skipped_lines else MemberOutcome.ABSENT
        if rc in MEMBER_KILLED_RCS:
            return MemberOutcome.NO_VERDICT
        return MemberOutcome.FAILED if rc else MemberOutcome.PASSED

    def _run_was_cut_short(self) -> bool:
        return self.run_starts > len(self.run_finishes) or any(
            finish.interrupted for finish in self.run_finishes
        )

    def _last_rc(self, member: str) -> int | None:
        attempts = [finish for finish in self.member_finishes if finish.member == member]
        return max(attempts, key=lambda finish: finish.attempt).rc if attempts else None


def _parse_record(raw: bytes) -> dict[str, object] | None:
    try:
        record = json.loads(raw.decode('utf-8', 'surrogateescape'))
    except ValueError:
        return None
    if not isinstance(record, dict):
        return None
    version = record.get('v')
    if type(version) is not int or version != SCHEMA_VERSION:
        return None
    return record


def _run_finish_from(record: dict[str, object]) -> RunFinish:
    interrupted = record.get('interrupted') is True
    failed = record.get('failed')
    if not isinstance(failed, list) or not all(isinstance(name, str) for name in failed):
        return RunFinish(failed=(), complete=False, interrupted=interrupted)
    names_omitted = record.get('names_omitted', 0)
    complete = (
        record.get('interrupted') is False
        and type(names_omitted) is int
        and names_omitted == 0
    )
    return RunFinish(failed=tuple(failed), complete=complete, interrupted=interrupted)


def _member_finish_from(record: dict[str, object]) -> MemberFinish | None:
    member, attempt, rc = record.get('member'), record.get('attempt'), record.get('rc')
    if not isinstance(member, str) or type(attempt) is not int or type(rc) is not int:
        return None
    return MemberFinish(member=member, attempt=attempt, rc=rc)


def _channel_from(
    records: list[dict[str, object]], *, skipped_lines: int, verify_id: str,
) -> VerifyEventChannel:
    def of_event(event: str) -> list[dict[str, object]]:
        return [record for record in records if record.get('event') == event]

    dispositions = [record.get('disposition') for record in of_event('slot_timeout')]
    return VerifyEventChannel(
        present=any(r.get('verify_id') == verify_id for r in of_event(CHANNEL_OPEN_EVENT)),
        run_starts=len(of_event('run_start')),
        run_finishes=tuple(_run_finish_from(r) for r in of_event('run_finish')),
        member_finishes=tuple(
            finish for r in of_event('member_finish')
            if (finish := _member_finish_from(r)) is not None
        ),
        fatal_slot_timeouts=dispositions.count('fatal'),
        soft_slot_timeouts=dispositions.count('soft'),
        skipped_lines=skipped_lines,
        build_cache=tuple(
            facts for r in of_event(BUILD_CACHE_EVENT) if (facts := from_event(r)) is not None
        ),
    )


def parse_verify_event_channel(data: bytes, *, verify_id: str) -> VerifyEventChannel:
    """Parse channel bytes; present only with a ``channel_open`` header for ``verify_id``."""
    records: list[dict[str, object]] = []
    skipped_lines = 0
    for raw in data.split(b'\n'):
        if not raw:
            continue
        record = _parse_record(raw)
        if record is None:
            skipped_lines += 1
        else:
            records.append(record)
    return _channel_from(records, skipped_lines=skipped_lines, verify_id=verify_id)


def read_verify_event_channel(path: Path, *, verify_id: str) -> VerifyEventChannel:
    """Read and parse the channel at ``path``; an unreadable file is absent, never raised."""
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        return VerifyEventChannel()
    except OSError as exc:
        logger.warning('verify event channel %s unreadable; treating it as absent: %s', path, exc)
        return VerifyEventChannel()
    return parse_verify_event_channel(data, verify_id=verify_id)


@dataclass(frozen=True)
class VerifyEventLog:
    """One allocated channel file; ``path`` None means allocation failed (no channel)."""

    path: Path | None
    verify_id: str

    def export_into(self, env: Mapping[str, str]) -> dict[str, str]:
        """``env`` naming this channel; with no path, an empty value masks any ambient one."""
        return {**env, VERIFY_EVENT_LOG_ENV: '' if self.path is None else str(self.path)}

    def read(self) -> VerifyEventChannel:
        if self.path is None:
            return VerifyEventChannel()
        channel = read_verify_event_channel(self.path, verify_id=self.verify_id)
        if not channel.present:
            logger.warning(
                'verify event channel %s is not present after the leg; '
                'classifying this leg from its text alone', self.path,
            )
        return channel

    async def read_off_loop(self) -> VerifyEventChannel:
        return await asyncio.to_thread(self.read)


_CHANNEL_FILE_PREFIX = 'df-verify-events-'


def _default_channel_directory() -> Path:
    return Path(tempfile.gettempdir()) / f'df-verify-channels-{os.getuid()}'


def _require_private(directory: Path, found: os.stat_result) -> None:
    uid = os.getuid()
    if (
        not stat.S_ISDIR(found.st_mode)
        or found.st_uid != uid
        or stat.S_IMODE(found.st_mode) & 0o077
    ):
        raise PermissionError(
            f'verify event channel directory {directory} is not private to uid {uid}: '
            f'owner uid {found.st_uid}, mode {stat.filemode(found.st_mode)}'
        )


def _private_channel_directory() -> Path:
    directory = _default_channel_directory()
    try:
        found = directory.lstat()
    except FileNotFoundError:
        directory.mkdir(mode=0o700, exist_ok=True)
        found = directory.lstat()
    _require_private(directory, found)
    return directory


def _open_channel_file(directory: Path | None) -> tuple[int, str]:
    target = _private_channel_directory() if directory is None else directory
    return tempfile.mkstemp(prefix=_CHANNEL_FILE_PREFIX, suffix='.jsonl', dir=target)


def _create_with_header(*, role: str, verify_id: str, directory: Path | None) -> Path:
    fd, name = _open_channel_file(directory)
    try:
        os.write(fd, encode_channel_open(role=role, verify_id=verify_id))
    except OSError:
        Path(name).unlink(missing_ok=True)
        raise
    finally:
        os.close(fd)
    return Path(name)


def _create_or_warn(*, role: str, verify_id: str, directory: Path | None) -> Path | None:
    try:
        return _create_with_header(role=role, verify_id=verify_id, directory=directory)
    except OSError as exc:
        logger.warning('could not allocate a verify event channel; running without one: %s', exc)
        return None


def _remove(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        logger.warning('could not remove verify event channel %s: %s', path, exc)


@contextlib.contextmanager
def allocate_verify_event_log(
    *, role: str, directory: Path | None = None,
) -> Iterator[VerifyEventLog]:
    """A fresh channel file headed by DF's ``channel_open``, removed on exit.

    With no ``directory`` the channel is created in this user's private channel
    directory under the system temp dir, never in the temp dir itself; a directory
    at that name that is not private to this user fails the allocation.
    Allocation failure is logged and yields a log with no path, so the verify runs
    with no channel (C3 rule 2) rather than failing.
    """
    verify_id = uuid.uuid4().hex
    path = _create_or_warn(role=role, verify_id=verify_id, directory=directory)
    try:
        yield VerifyEventLog(path, verify_id)
    finally:
        if path is not None:
            _remove(path)


async def _remove_through_cancels(loop: asyncio.AbstractEventLoop, path: Path) -> None:
    removal = loop.run_in_executor(None, _remove, path)
    try:
        await await_all_through_cancels([removal])
    finally:
        removal.result()


@contextlib.asynccontextmanager
async def allocate_verify_event_log_off_loop(
    *, role: str, directory: Path | None = None,
) -> AsyncIterator[VerifyEventLog]:
    """:func:`allocate_verify_event_log` with its create, read and remove off the event loop (INV-8).

    A cancel, however often repeated, cuts short neither the create nor the removal.
    """
    loop = asyncio.get_running_loop()
    verify_id = uuid.uuid4().hex
    creation = loop.run_in_executor(
        None, functools.partial(_create_or_warn, role=role, verify_id=verify_id, directory=directory),
    )
    try:
        await await_all_through_cancels([creation])
        yield VerifyEventLog(creation.result(), verify_id)
    finally:
        if creation.done() and (path := creation.result()) is not None:
            await _remove_through_cancels(loop, path)
