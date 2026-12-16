"""Pure helper functions for scheduler-state MCP tools.

Kept separate from server/tools.py so the logic is testable without
standing up the full MCP server.  Mirrors the pattern used by the
scheduler-override tools registered in 1259.

No orchestrator imports — these helpers read on-disk files written by
the orchestrator process (a separate process).  The format contract is
shared.scheduler_state.SchedulerStateSnapshot for the JSON snapshot, and
runs.db is read through the shared read model (shared/src/shared/runs_read/).

The snapshot-only readers serve fused-memory's internal callers; the
get_scheduler_state tool serves ``served_scheduler_state``, the view
cross-checked against the runs.db pause row.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from shared.project_layout import runs_db, scheduler_state_json
from shared.run_events import EventType
from shared.runs_read.events import EventRow, events_of_any_type, events_of_types
from shared.runs_read.query import Absent, RunsQuery, Unreadable, read_runs_db_async
from shared.scheduler_state import (
    CheckedSchedulerState,
    MalformedSnapshotError,
    SchedulerStateSnapshot,
    read_scheduler_state_checked,
)

_log = logging.getLogger(__name__)

# How long a resolved lock_depth stays memoised. ``lock_depth`` is red-tier
# (absent from the orchestrator's RELOADABLE_FIELDS) so it changes only at
# orchestrator restart; a short TTL therefore collapses the repeated reads a
# curator batch would otherwise do while still picking up a restart within a
# minute. Deliberately NOT process-lifetime: fused-memory outlives many
# orchestrator restarts, so a permanent memo could pin a stale depth forever.
_LOCK_DEPTH_TTL_SECONDS = 60.0

# (str(project_root), default) -> (monotonic_deadline, depth). Keyed on the
# default too, so a caller passing a different coarse fallback never reads
# another caller's fallback back out of the cache.
_lock_depth_cache: dict[tuple[str, int], tuple[float, int]] = {}

# project_roots already reported as running on the coarse fallback, so the
# diagnostic below is one line per project rather than one per candidate.
_lock_depth_fallback_logged: set[str] = set()


def clear_lock_depth_cache() -> None:
    """Drop the memoised lock_depth values and the one-time-log bookkeeping.

    Exists for tests, which write several snapshots within one process and
    must not see each other's memoised values; production callers rely on
    ``_LOCK_DEPTH_TTL_SECONDS`` instead. Public (not underscore-private) so
    tests do not have to reach into module internals to stay deterministic.
    """
    _lock_depth_cache.clear()
    _lock_depth_fallback_logged.clear()


class SchedulerStateUnreadable(Exception):
    """The snapshot file exists but cannot be read or parsed as a snapshot.

    Carries the snapshot :attr:`path`. Deliberately NOT an ``OSError`` or
    ``ValueError`` subclass, so an ``except OSError`` or ``except ValueError``
    cannot swallow it by accident.
    """

    def __init__(self, path: Path, cause: BaseException) -> None:
        self.path = path
        super().__init__(f'{path}: {type(cause).__name__}: {cause}')


def read_scheduler_state_strict(project_root: Path) -> SchedulerStateSnapshot | None:
    """Read the scheduler state snapshot, or ``None`` when the read reports it absent.

    A snapshot that is present but unreadable, not JSON, or not shaped like a
    snapshot raises :class:`SchedulerStateUnreadable` rather than reading as absent.
    """
    path = scheduler_state_json(project_root)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise SchedulerStateUnreadable(path, exc) from exc
    try:
        return SchedulerStateSnapshot.from_bytes(raw)
    except MalformedSnapshotError as exc:
        raise SchedulerStateUnreadable(path, exc) from exc


def read_scheduler_state(project_root: Path) -> SchedulerStateSnapshot:
    """Read and parse the scheduler state snapshot the orchestrator wrote.

    Returns ``SchedulerStateSnapshot.empty()`` when the file is absent,
    unreadable, not JSON, or not shaped like a snapshot.  A missing file is
    normal before the first orchestrator tick and is handled silently; any
    other failure is logged as a warning first.  Callers that must tell an
    absent snapshot from an unreadable one use :func:`read_scheduler_state_strict`.
    """
    try:
        snapshot = read_scheduler_state_strict(project_root)
    except SchedulerStateUnreadable as exc:
        _log.warning('read_scheduler_state: %s — returning empty snapshot', exc)
        return SchedulerStateSnapshot.empty()
    return snapshot if snapshot is not None else SchedulerStateSnapshot.empty()


def served_scheduler_state(project_root: Path) -> CheckedSchedulerState:
    """The view get_scheduler_state serves: the snapshot cross-checked against the runs.db pause row as of the wall clock."""
    return read_scheduler_state_checked(project_root, now=datetime.now(UTC))


def effective_lock_depth(project_root: str | Path | None, default: int) -> int:
    """Return the scheduler's effective ``lock_depth`` for one project.

    fused-memory is ONE server serving MANY projects, and each project's
    orchestrator resolves its own ``lock_depth`` (measured 2026-08-07 across
    the fleet: 3, 4, 4, 4, 4, 10, 12 — five distinct values). A single global
    scalar in fused-memory's own config cannot match all of them, so callers
    that need scheduler-consistent lock keys must resolve the depth per
    project. This reads the value the orchestrator itself published, so there
    is no second implementation of the orchestrator's config layering (package
    ``defaults.yaml`` -> project yaml -> pydantic default) here — that layering
    lives in ``orchestrator.config``, which fused-memory deliberately does not
    import.

    STALENESS IS A NON-ISSUE FOR THIS FIELD SPECIFICALLY. ``lock_depth`` is
    red-tier (not in the orchestrator's ``RELOADABLE_FIELDS``), so it changes
    only at orchestrator restart — unlike ``parks``/``current_holders`` in the
    same snapshot, which are live state and genuinely stale between writes. A
    snapshot hours old still carries the correct depth.

    The resolved value is memoised per ``(project_root, default)`` for
    ``_LOCK_DEPTH_TTL_SECONDS``. The read is blocking and the curator calls
    this once per candidate, so without the memo a batch of N candidates for
    one project would re-read and re-parse the same ~29 KB snapshot N times
    for a value that cannot change between them.

    ``default`` is returned when the snapshot is absent (a freshly onboarded
    project whose orchestrator has never run), unreadable, or carries no
    usable ``lock_depth``; taking that path logs one line per project_root so
    an unexpectedly-missing snapshot is diagnosable from logs rather than only
    from bad curator decisions.

    Callers should pass a COARSE default rather than a guess at "the usual"
    fleet value, because the error costs are asymmetric — but note the
    asymmetry is between *degrees of unreliability*, not free-vs-costly. A
    falsely-FINE key under-matches: the overlapping task is missed outright,
    every time, and the cost is a DUPLICATE TASK — the failure the curator
    exists to prevent. A falsely-COARSE key over-matches: usually that costs
    only an LLM look at an irrelevant pool entry, but the module stream is
    sorted by ``_module_sort_key`` — ``(status, priority, task_id)``, i.e. NOT
    by relevance to the candidate — and then truncated to
    ``curator.pool_module_cap``. So a very coarse key against a deep project
    can over-match widely enough to push the genuinely overlapping task out of
    the retained window and produce the same duplicate. Coarse is still the
    right direction (it degrades only past the cap, where fine fails always),
    but it is not cost-free, which is another reason to resolve the real depth
    per project rather than lean on the fallback.
    """
    # A falsy project_root (``None`` or ``''``) means "unknown project" — take
    # the coarse default before touching the filesystem. ``None`` is in the
    # annotation because this guard deliberately accepts it, not as an
    # oversight: the guard's contract is falsiness, and a caller that has no
    # project in hand should get the coarse default by the same documented
    # path as ``''`` rather than through the broad ``except`` below.
    # ``Path('')`` normalises to ``Path('.')``,
    # so without this the read is CWD-relative and silently hands back the
    # depth of whatever project the fused-memory server process happens to be
    # rooted in: a cross-project leak, strictly worse than the coarse
    # fallback. Deliberately narrow — falsy only. Relative paths are NOT
    # rejected here; that would be a behaviour change beyond this guard, and
    # the wire boundary (``_normalize_project_root`` -> ``validate_project_root``)
    # is where absoluteness is enforced for the production path.
    if not project_root:
        return default

    key = (str(project_root), default)
    now = time.monotonic()
    cached = _lock_depth_cache.get(key)
    if cached is not None and now < cached[0]:
        return cached[1]

    depth = _read_snapshot_lock_depth(project_root)
    if depth is None:
        if key[0] not in _lock_depth_fallback_logged:
            _lock_depth_fallback_logged.add(key[0])
            _log.info(
                'effective_lock_depth: no usable lock_depth in %s — using the '
                'coarse fallback %s. Expected for a project whose orchestrator '
                'has never run; otherwise the snapshot is missing or malformed '
                'and module-lock keys will be coarser than the scheduler\'s.',
                key[0], default,
            )
        depth = default
    _lock_depth_cache[key] = (now + _LOCK_DEPTH_TTL_SECONDS, depth)
    return depth


def _read_snapshot_lock_depth(project_root: str | Path) -> int | None:
    """Return the snapshot's usable ``lock_depth``, or ``None`` if there is none.

    ``None`` means "no usable value, take the caller's default" and covers an
    absent or unparseable snapshot, a missing key, and a non-positive depth.
    Never raises — depth resolution escaping into ``_build_corpus`` would
    degrade the curator to an empty pool and file a duplicate task, the exact
    failure the coarse fallback exists to prevent.
    """
    try:
        depth = read_scheduler_state(Path(project_root)).lock_depth
    except Exception as exc:  # defensive: never let depth resolution raise
        _log.warning('effective_lock_depth: %s — no usable depth', exc)
        return None
    if depth is not None and depth > 0:
        return depth
    return None


@dataclass(frozen=True)
class _SchedulerEventsRequest:
    """get_scheduler_events' inputs, parsed at the MCP boundary.

    *types* empty means every stored type, retired ones included; *since* is
    aware (a naive value was read as UTC); *limit* is at least 1.
    """

    types: tuple[EventType, ...]
    since: datetime | None
    limit: int


class _SchedulerEventsRequestRefused(ValueError):
    """The MCP inputs name no valid request; the message names every bad value."""


_EVENT_TYPE_VALUES = frozenset(member.value for member in EventType)


def _parse_scheduler_events_request(
    since: str | None, limit: int, event_types: list[str] | None,
) -> _SchedulerEventsRequest:
    """Parse the raw MCP inputs, or raise :class:`_SchedulerEventsRequestRefused`.

    Every unknown event type, an unparseable *since* and a *limit* below 1 are
    all collected into one message.
    """
    problems: list[str] = []
    unknown = sorted({t for t in event_types or [] if t not in _EVENT_TYPE_VALUES})
    if unknown:
        problems.append(f'event_types names no EventType member: {unknown}')
    parsed_since: datetime | None = None
    if since is not None:
        try:
            parsed_since = datetime.fromisoformat(since)
        except ValueError:
            problems.append(f'since {since!r} is not an ISO-8601 timestamp')
        else:
            if parsed_since.utcoffset() is None:
                parsed_since = parsed_since.replace(tzinfo=UTC)
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        problems.append(f'limit must be an integer of at least 1, got {limit!r}')
    if problems:
        raise _SchedulerEventsRequestRefused('; '.join(problems))
    chosen = tuple(dict.fromkeys(EventType(t) for t in event_types or []))
    return _SchedulerEventsRequest(types=chosen, since=parsed_since, limit=limit)


def _events_query(request: _SchedulerEventsRequest) -> RunsQuery[list[EventRow]]:
    if request.types:
        return events_of_types(
            request.types, since=request.since, newest_first=True, limit=request.limit,
        )
    return events_of_any_type(since=request.since, newest_first=True, limit=request.limit)


def _runs_db_unreadable_envelope(unreadable: Unreadable) -> dict[str, Any]:
    """The typed error envelope for a runs.db that could not be read (INV-2)."""
    return {
        'error': f'runs.db {unreadable.path} is unreadable: {unreadable.reason}',
        'error_type': 'RunsDbUnreadable',
        'path': str(unreadable.path),
        'reason': unreadable.reason,
        'cause': unreadable.error_type,
    }


def _event_wire(row: EventRow) -> dict[str, Any]:
    event_type = row.event_type
    return {
        'id': row.id,
        'timestamp': row.timestamp.isoformat(),
        'run_id': row.run_id,
        'task_id': row.task_id,
        'event_type': event_type.value if isinstance(event_type, EventType) else event_type,
        'data': dict(row.data),
    }


async def read_scheduler_events(
    project_root: Path,
    since: str | None,
    limit: int,
    event_types: list[str] | None,
) -> dict[str, Any]:
    """Read scheduler events from runs.db, newest first by id.

    The inputs are parsed by :func:`_parse_scheduler_events_request`; a refusal
    answers ``{'error': <message>, 'error_type': 'ValidationError'}``.
    Omitted or empty *event_types* reads every stored type, retired ones
    included. The rows are read through the runs.db read model
    (shared/src/shared/runs_read/events.py::events_of_types and
    ::events_of_any_type) on a worker thread.

    Answers:

    - ``{'events': [...], 'count': <int>}``; each event has keys id,
      timestamp, run_id, task_id, event_type and data (a plain dict);
    - ``{'events': [], 'count': 0}`` only when runs.db is absent;
    - :func:`_runs_db_unreadable_envelope` when runs.db cannot be read.

    A row the read model cannot decode raises, naming the row.
    """
    try:
        request = _parse_scheduler_events_request(since, limit, event_types)
    except _SchedulerEventsRequestRefused as exc:
        return {'error': str(exc), 'error_type': 'ValidationError'}
    result = await read_runs_db_async(None, _events_query(request), path=runs_db(project_root))
    if isinstance(result, Absent):
        return {'events': [], 'count': 0}
    if isinstance(result, Unreadable):
        return _runs_db_unreadable_envelope(result)
    events = [_event_wire(row) for row in result.value]
    return {'events': events, 'count': len(events)}
