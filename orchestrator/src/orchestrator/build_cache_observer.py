"""The observation log and degraded-cache alarm of every verify's ``build_cache`` facts.

plans/canonical-build-path-shared-cache-prd.md C10 and decisions 18 and 19.
Each verify result that carries facts gets one row in
``data/verify-logs/build-cache-observations.jsonl`` and one step on its
executing host's streak ladder (``streak_alarm.py``), classified by
``build_cache_facts.py::BuildCacheFacts.health``. Both verify call sites,
``task_verify_dispatch.py::TaskVerifyDispatcher`` and
``verify_runner.py::VerifyRunnerPool.dispatch``, reach the harness's one
observer through a process-wide sink (PRD open question 9), because the merge
pool is built at several merge-lane sites. Unbound, as on a remote verify host,
the sink does nothing.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import socket
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from escalation.categories import EscalationCategory
from shared.asyncio_tasks import await_all_through_cancels
from shared.project_layout import verify_logs_dir

from orchestrator.build_cache_facts import BuildCacheFacts, CacheHealth
from orchestrator.streak_alarm import L2_STREAK, REFILE_EVERY, Streak, StreakAlarm, StreakAlarmKind

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.event_store import EventStore

logger = logging.getLogger(__name__)

OBSERVATIONS_FILENAME = 'build-cache-observations.jsonl'
# Must equal scripts/deploy/check_build_cache_in_service.py::ROW_TIME and siblings (esc-10787-1).
ROW_TIME = 'time'
ROW_HOST = 'host'
ROW_BUILD_CACHE = 'build_cache'
ROW_ROLE = 'role'
ROW_TASK_ID = 'task_id'
ROW_MERGE_COMMIT = 'merge_commit'

DEGRADED_SENTINEL_PREFIX = '__build_cache_degraded__'
MONITOR_ROLE = 'orchestrator-build-cache-monitor'


@dataclass(frozen=True)
class VerifyOrigin:
    """Where a verify result came from; ``host`` None means the observing host."""

    host: str | None
    role: Literal['task', 'merge']
    task_id: str | None
    merge_commit: str | None

    @property
    def subject(self) -> str:
        if self.role == 'merge':
            task = f' (task {self.task_id})' if self.task_id is not None else ''
            return f'merge {self.merge_commit}{task}'
        return f'task {self.task_id}'


def _note(facts: BuildCacheFacts, origin: VerifyOrigin) -> str:
    return (
        f'{origin.subject}: mode={facts.mode} backend={facts.backend} '
        f'policy={facts.policy} reason={facts.reason or "none"}'
    )


def _summary(host: str, streak: Streak) -> str:
    return f'Build cache on {host!r} degraded for {streak.count} consecutive verifies'


def _suggested_action(host: str, streak: Streak) -> str:
    return (
        'Follow OPERATIONS.md "The alarm": run scripts/deploy/install_build_cache_store.sh --check '
        f'on the workstation and --check --host-config on {host!r}, then '
        'scripts/deploy/check_build_cache_in_service.py --observations '
        f'<project>/data/verify-logs/{OBSERVATIONS_FILENAME} --host {host} --since <time> --min-runs 1.'
    )


def _detail(host: str, streak: Streak) -> str:
    notes = '\n'.join(f'  - {note}' for note in streak.notes)
    return (
        f'Host: {host}\n'
        f'Consecutive degraded verifies: {streak.count}\n'
        f'Most recent results, oldest first:\n{notes}\n'
        '\n'
        f'Verifies on {host!r} built without the shared compiler cache they are configured '
        'for: a local fallback, a read-only cache server, or a real-path build on a host whose '
        'build_canon.expect_canon is set (plans/canonical-build-path-shared-cache-prd.md C10). '
        'Verdicts are unaffected; builds are slower.\n'
        '\n'
        f'This alarm clears on its own at the next healthy verify on {host!r}. Closed while the '
        f'cache is still degraded, it is filed again within {REFILE_EVERY} further degraded '
        f'results; from {L2_STREAK} consecutive degraded results it is filed at level 2.\n'
        '\n'
        f'{_suggested_action(host, streak)}'
    )


def _resolution(host: str, streak: Streak) -> str:
    return f'A verify on {host!r} used the build cache as configured again; the degraded-cache alarm has cleared.'


DEGRADED_ALARM = StreakAlarmKind(
    sentinel_prefix=DEGRADED_SENTINEL_PREFIX,
    role=MONITOR_ROLE,
    category=EscalationCategory.INFRA_ISSUE,
    created_reason='build-cache-degraded',
    summary=_summary,
    detail=_detail,
    suggested_action=_suggested_action,
    resolution=_resolution,
)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class BuildCacheObserver:
    """Writes each verify's build-cache row and feeds its host's degraded-cache alarm."""

    def __init__(
        self, project_root: Path, *, clock: Callable[[], datetime] = _utc_now, local_host: str | None = None,
    ) -> None:
        self._path = verify_logs_dir(project_root) / OBSERVATIONS_FILENAME
        self._clock = clock
        self._local_host = local_host if local_host is not None else socket.gethostname()
        self._alarm = StreakAlarm(DEGRADED_ALARM)
        self._lock = asyncio.Lock()

    def bind_queue(
        self, *, escalation_queue: EscalationQueue, event_store: EventStore | None,
        filing_claimant_run_id: str | None,
    ) -> None:
        self._alarm.bind_queue(
            escalation_queue, event_store=event_store, filing_claimant_run_id=filing_claimant_run_id,
        )

    async def observe(self, facts: BuildCacheFacts | None, origin: VerifyOrigin) -> None:
        """Record *facts* from *origin*, in arrival order and off the event loop. Never raises."""
        if facts is None:
            return
        host = origin.host if origin.host is not None else self._local_host
        row = self._row(facts, origin, host)
        async with self._lock:
            worker = asyncio.ensure_future(asyncio.to_thread(self._record, row, facts, origin, host))
            await await_all_through_cancels([worker])

    def _row(self, facts: BuildCacheFacts, origin: VerifyOrigin, host: str) -> dict[str, object]:
        row: dict[str, object] = {
            ROW_TIME: self._clock().isoformat(),
            ROW_HOST: host,
            ROW_ROLE: origin.role,
            ROW_TASK_ID: origin.task_id,
        }
        if origin.merge_commit is not None:
            row[ROW_MERGE_COMMIT] = origin.merge_commit
        row[ROW_BUILD_CACHE] = facts.to_wire()
        return row

    def _record(self, row: dict[str, object], facts: BuildCacheFacts, origin: VerifyOrigin, host: str) -> None:
        """Append the row, then step the alarm; each part logs and swallows its own failure."""
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(self._path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
            try:
                os.write(fd, (json.dumps(row, separators=(',', ':')) + '\n').encode())
            finally:
                os.close(fd)
        except Exception:
            logger.warning('build-cache observation for %s not written to %s', host, self._path, exc_info=True)
        try:
            health = facts.health()
            if health is CacheHealth.DEGRADED:
                self._alarm.observe_degraded(host, _note(facts, origin))
            elif health is CacheHealth.HEALTHY:
                self._alarm.observe_healthy(host)
        except Exception:
            logger.warning('build-cache alarm for %s not updated', host, exc_info=True)


@dataclass
class _ProcessSlot:
    observer: BuildCacheObserver | None = None


_PROCESS = _ProcessSlot()


def bind_process_observer(observer: BuildCacheObserver) -> None:
    """Make *observer* the one every verify call site in this process reports to."""
    _PROCESS.observer = observer


def unbind_process_observer(observer: BuildCacheObserver | None = None) -> None:
    """Clear the binding; given *observer*, only while it is the one bound."""
    if observer is None or _PROCESS.observer is observer:
        _PROCESS.observer = None


@contextlib.contextmanager
def bound_process_observer(observer: BuildCacheObserver) -> Iterator[BuildCacheObserver]:
    """Bind *observer* for the block, then restore whatever was bound before."""
    previous = _PROCESS.observer
    _PROCESS.observer = observer
    try:
        yield observer
    finally:
        _PROCESS.observer = previous


async def observe_verify(facts: BuildCacheFacts | None, origin: VerifyOrigin) -> None:
    """Report one verify result's facts to the process observer; nothing when none is bound."""
    observer = _PROCESS.observer
    if observer is None or facts is None:
        return
    await observer.observe(facts, origin)
