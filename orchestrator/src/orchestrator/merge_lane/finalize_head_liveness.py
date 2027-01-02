"""Detect a dead finalize head the merge lane still reports as live, and alarm.

A finalize-head candidate is a phantom when three signals hold together:
neither its finalize nor anything finalize could wait on is still running, its
verify is older than the no-progress budget, and every worktree it advertises
is gone from disk and from git's worktree registry.  The incident record is the blast-radius bullet
of ``plans/two-layer-merge-queue-prd.md`` §5.3.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from collections.abc import Set as AbstractSet
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from shared.project_layout import CheckoutRootError, main_checkout_of

from orchestrator.event_store import EventType
from orchestrator.merge_lane.pipeline_items import InflightEntry
from orchestrator.merge_lane.types import EscalationRecord

if TYPE_CHECKING:
    from orchestrator.merge_lane.ports import EscalationPort

logger = logging.getLogger('orchestrator.merge_lane')

_SENTINEL_PREFIX = '__merge_phantom_finalize_head__'

_HYPOTHESIS = (
    'Hypothesis: _finalize_inflight exited, by returning or by cancellation, '
    'without retiring this entry (the task-3082 class, through a new trigger).'
)

_SUGGESTED_ACTION = (
    'merge_cancel is not the remedy: worker.py::SpeculativeMergeWorker.cancel_request '
    '(task 5248) refuses a FINALIZING request, answers NOT_LIVE once the result is '
    'resolved, and otherwise only cancels the future, leaving the drop to the '
    'abandonment checkpoint of the lane phase holding the request; no phase holds '
    'this entry. Capture the journal lines for the request_id first, to identify the '
    'new trigger, then restart the orchestrator (run '
    'scripts/orchestrator-watchdog.py --report first).'
)


def worktree_gone(path: Path, *, git_dir: Path) -> bool:
    """True iff *path* is absent from disk AND unregistered with git.

    Reads ``<git_dir>/worktrees/*/gitdir``, which is what ``git worktree list``
    reads, so no subprocess runs.  A *git_dir* that is a gitfile, as a linked
    worktree's ``.git`` is, is followed to its main checkout's registry.  A
    registry that cannot be located or read raises rather than reading as
    'absent': a gitfile leading nowhere, or one with no main checkout behind
    it (a submodule), included.  Only a concurrently pruned entry is skipped.
    """
    if path.exists():
        return False
    return not _registered_with_git(path, git_dir)


def _registered_with_git(path: Path, git_dir: Path) -> bool:
    try:
        entries = list(_worktree_registry(git_dir).iterdir())
    except FileNotFoundError:
        return False
    expected = (path / '.git').resolve()
    for entry in entries:
        try:
            text = (entry / 'gitdir').read_text()
        except (FileNotFoundError, NotADirectoryError):
            continue
        if (entry / text.strip()).resolve() == expected:
            return True
    return False


def _worktree_registry(git_dir: Path) -> Path:
    if not git_dir.is_file():
        return git_dir / 'worktrees'
    checkout = main_checkout_of(git_dir.parent)
    main_git_dir = checkout / '.git'
    if not main_git_dir.is_dir():
        raise CheckoutRootError(
            f'{git_dir} leads to {checkout}, whose .git is not a directory '
            f'(a submodule or a separate git dir), so no worktree registry '
            f'can be located behind it',
            checkout=checkout,
        )
    return main_git_dir / 'worktrees'


@dataclass(frozen=True)
class PhantomHeadEvidence:
    """The structured fact set (INV-2) carried to the log, the escalation and the event."""

    request_id: str
    task_id: str
    branch: str
    host: str | None
    phase: str
    worktrees: tuple[str, ...]
    verify_started_at: float
    verify_age_secs: float
    budget_secs: float
    result_resolved: bool
    measured_at: float


def assess_finalize_head(
    entry: InflightEntry,
    *,
    now: float,
    budget_secs: float,
    git_dir: Path,
    phase: str,
    finalize_running: bool,
) -> PhantomHeadEvidence | None:
    """Evidence that *entry* is a phantom finalize head, else None.

    Signals are evaluated cheapest first: (b) neither the entry's finalize
    (*finalize_running*) nor anything it waits on is running, (c) the verify
    is past *budget_secs*, (a) every advertised worktree is gone.  A running
    finalize vetoes outright: its post-advance gates can outlast any fixed
    window while the entry's own worktree is already removed.  So a finalize
    wedged forever is never flagged here; while its result is unresolved the
    stuck-request ladder (``merge_lane/request_ledger.py``) flags it instead.
    """
    if finalize_running:
        return None
    if (task := entry.pending_task) is not None and not task.done():
        return None
    started_at = entry.started_at
    if started_at is None or now - started_at < budget_secs:
        return None
    advertised = _advertised_worktrees(entry)
    if not all(worktree_gone(path, git_dir=git_dir) for path in advertised):
        return None
    request = entry.item.request
    return PhantomHeadEvidence(
        request_id=request.request_id,
        task_id=request.task_id,
        branch=request.branch.bare_id,
        host=entry.lease.name if entry.lease is not None else None,
        phase=phase,
        worktrees=tuple(str(path) for path in advertised),
        verify_started_at=started_at,
        verify_age_secs=now - started_at,
        budget_secs=budget_secs,
        result_resolved=request.result.done(),
        measured_at=now,
    )


def _advertised_worktrees(entry: InflightEntry) -> tuple[Path, ...]:
    """The entry's merge worktree, then its verify lane — where the finalize
    CAS and a gate re-verify run on the local warm path
    (``merge_lane/pipeline_items.py::VerifyWorktreeHandle``)."""
    lane = entry.verify_wt.merge_wt if entry.verify_wt is not None else None
    candidates = (entry.merge_wt, lane if lane != entry.merge_wt else None)
    return tuple(path for path in candidates if path is not None)


@dataclass(frozen=True)
class PhantomSweep:
    """One sweep's outcome: phantoms confirmed by it, and request ids whose
    alarmed episode it ended."""

    confirmed: tuple[PhantomHeadEvidence, ...]
    cleared: tuple[str, ...]


@dataclass(frozen=True)
class _Episode:
    first_seen_at: float
    alarmed: bool = False


class PhantomHeadMonitor:
    """Confirms a phantom once it has been observed continuously for
    ``confirm_secs``, and alarms once per episode.

    A finalize in progress never reaches the monitor
    (:func:`assess_finalize_head`'s *finalize_running*), so the window bounds
    no finalize tail.  It is a margin against a sweep racing a hand-off whose
    marker is not yet set or already cleared.  A single sweep that does not
    see a request ends its episode and restarts the clock.  The window is
    small next to the 14-hour field incident it exists to catch.

    A request in *unknown* could not be assessed this sweep, which is no
    evidence either way: its episode, if any, is carried forward unchanged,
    and none is started, confirmed or ended for it.
    """

    def __init__(self) -> None:
        self._episodes: dict[str, _Episode] = {}

    def observe(
        self,
        phantoms: Mapping[str, PhantomHeadEvidence],
        now: float,
        *,
        confirm_secs: float,
        unknown: AbstractSet[str] = frozenset(),
    ) -> PhantomSweep:
        cleared = self._end_absent_episodes(phantoms.keys() | unknown)
        confirmed: list[PhantomHeadEvidence] = []
        for request_id, evidence in phantoms.items():
            if request_id not in unknown and self._confirms(request_id, now, confirm_secs):
                confirmed.append(evidence)
        return PhantomSweep(confirmed=tuple(confirmed), cleared=cleared)

    def _end_absent_episodes(self, present: AbstractSet[str]) -> tuple[str, ...]:
        absent = [rid for rid in self._episodes if rid not in present]
        ended = tuple(rid for rid in absent if self._episodes[rid].alarmed)
        for rid in absent:
            del self._episodes[rid]
        return ended

    def _confirms(self, request_id: str, now: float, confirm_secs: float) -> bool:
        episode = self._episodes.setdefault(request_id, _Episode(first_seen_at=now))
        if episode.alarmed or now - episode.first_seen_at < confirm_secs:
            return False
        self._episodes[request_id] = replace(episode, alarmed=True)
        return True


class EventSink(Protocol):
    """The slice of ``event_store.py::EventStore`` the alarm emits through."""

    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = ...,
        phase: str | None = ...,
        data: dict[str, Any] | None = ...,
    ) -> int | None: ...


def alarm_phantom_finalize_head(
    evidence: PhantomHeadEvidence,
    *,
    escalation: EscalationPort,
    event_store: EventSink | None,
) -> None:
    """Warn, file a per-request L1 escalation, and emit ``escalation_created``
    when the port filed it.  A failed filing is logged, never raised, so it
    cannot cost another phantom in the same sweep its alarm.  Observation
    only: nothing is retired or resolved."""
    logger.warning(
        'merge queue: phantom finalize head request_id=%s task_id=%s phase=%s '
        'verify_age=%.0fs budget=%.0fs worktrees=%s: nothing finalize waits on is '
        'running and every advertised worktree is gone',
        evidence.request_id, evidence.task_id, evidence.phase,
        evidence.verify_age_secs, evidence.budget_secs, list(evidence.worktrees),
    )
    try:
        _file_and_announce(evidence, escalation=escalation, event_store=event_store)
    except Exception:
        logger.exception(
            'merge queue: filing the phantom finalize head alarm failed request_id=%s; '
            'its episode still counts as alarmed, so it is not filed again',
            evidence.request_id,
        )


def _file_and_announce(
    evidence: PhantomHeadEvidence,
    *,
    escalation: EscalationPort,
    event_store: EventSink | None,
) -> None:
    escalation_id = escalation.file(_escalation_record(evidence))
    if escalation_id is not None and event_store is not None:
        event_store.emit(
            EventType.escalation_created,
            task_id=evidence.task_id,
            phase='merge',
            data={**asdict(evidence), 'worktrees': list(evidence.worktrees)},
        )


def _escalation_record(evidence: PhantomHeadEvidence) -> EscalationRecord:
    facts = '\n'.join(f'{key}: {value}' for key, value in asdict(evidence).items())
    return EscalationRecord(
        task_id=_SENTINEL_PREFIX + evidence.request_id,
        agent_role='orchestrator-merge-liveness-monitor',
        severity='blocking',
        level=1,
        category='merge_request_stuck',
        summary=(
            f'Phantom merge finalize head: request {evidence.request_id} '
            f'(task {evidence.task_id}) is reported live but nothing behind it runs'
        ),
        detail=f'{facts}\n{_HYPOTHESIS}',
        suggested_action=_SUGGESTED_ACTION,
    )
