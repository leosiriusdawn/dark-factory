"""Filesystem-based escalation queue with atomic writes."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import itertools
import json
import logging
import os
import re
import tempfile
import threading
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Generic, Literal, TypedDict, TypeVar, get_args

from shared import escalation_layout
from shared.durability import durable_fsync
from shared.timestamps import parse_timestamp_or_warn

from escalation.amendments import (
    MAX_AMENDMENT_LINE_CHARS,
    MAX_LATE_RESOLUTION_CHARS,
    MAX_LATE_RESOLUTIONS,
    RepeatScope,
    append_amendment_capped,
    append_late_resolution_capped,
    build_late_resolution,
    elide,
    has_framing,
    is_late_resolution_worth_capturing,
    stamped_resolution_class,
)
from escalation.callback_delivery import Subscription, deliver

# escalation.canonical is a LEAF (zero intra-package imports), which is what
# makes this import legal at all: dedupe.py imports THIS module at module level,
# so queue.py can never import dedupe.py, where the transform used to live.
from escalation.canonical import canonical_root_cause
from escalation.categories import require_registered_category

# The declared-pin field's normalisation (strip / drop blanks / order-preserving
# de-dup) is ONE contract with two sides — this writer and the read-side
# predicate `declared_pins.blocking_pin_declarations`.  Sharing the helper is
# what keeps them from drifting; declared_pins is a pure leaf (it imports
# models only under TYPE_CHECKING), so there is no cycle.  Imported under its
# real, public name for the same reason as `max_severity` below.
from escalation.declared_pins import normalise_declarers
from escalation.landing_index import IndexEntry, IndexTombstone, LandingIndex, TaskIndexRead

# max_severity lives in models.py beside the KNOWN_SEVERITIES vocabulary it must
# stay total over (task 3976), so server.py can share it without reaching for a
# module-private symbol.  Imported under its real, public name: it is a shared
# cross-module helper, and spelling it `_max_severity` here would signal the
# opposite at every use site.
from escalation.models import (
    PERSIST_CHECK_ABSENT,
    PERSIST_CHECK_UNREADABLE,
    RESOLUTION_CLASSES,
    STATUS_ACCEPTED_UNPERSISTED,
    CallerChannel,
    DuplicateOfRefused,
    Escalation,
    EscalationStatus,
    FilingSite,
    LateResolution,
    ResolutionEvent,
    ResolveAction,
    UnknownEscalationValue,
    duplicate_of_conflict,
    duplicate_of_survivor_conflict,
    max_severity,
    parse_action,
    recut_action_conflict,
    replan_action_conflict,
)
from escalation.resolution_events import resolution_event
from escalation.scan import read_escalation_for_scan

if TYPE_CHECKING:
    import asyncio

logger = logging.getLogger(__name__)

#: A field :meth:`EscalationQueue.refresh_pending` may rewrite; never the claimant (task 8926).
RefreshField = Literal['summary', 'detail', 'timestamp', 'dedupe_count']
#: Every :data:`RefreshField`: what a refresh rewrites by default.
REFRESH_FIELDS: frozenset[RefreshField] = frozenset(get_args(RefreshField))


def _fd_still_names(fd: int, path: Path) -> bool:
    held = os.fstat(fd)
    try:
        current = os.stat(path)
    except FileNotFoundError:
        return False
    return (held.st_dev, held.st_ino) == (current.st_dev, current.st_ino)


@contextlib.contextmanager
def escalation_id_lock(queue_dir: Path, escalation_id: str) -> Iterator[None]:
    """Per-escalation-id exclusive advisory lock using a stable sidecar file.

    WHY A SIDECAR (PRD D3 rationale):
    The queue's writers are atomic tmp+rename (_atomic_write_path).  After a
    tmp+rename replace, the data file ``{escalation_id}.json`` is a NEW inode.
    A second writer that flock()s the (new) data-file path binds to a different
    inode and races anyway — the lock is defeated.  The fix is a STABLE lock
    target: ``{escalation_id}.json.lock``, created once via os.open(O_CREAT)
    and NEVER renamed or replaced, so all writers flock the same inode and
    actually serialize.

    EXPORT CONTRACT:
    This helper is module-level and exported so task ε (server-start sweep /
    reaper) can import it as::

        from escalation.queue import escalation_id_lock

    and take the same lock around its root↔archive relocations without
    instantiating an EscalationQueue.

    GLOB INVISIBILITY:
    The sidecar ends in ``.lock`` and does NOT match the ``esc-*.json`` glob
    used by get_pending / get_by_task / make_id / scan.py::iter_all_escalation_paths.
    It is never RENAMED or replaced — that is the stable-inode contract above
    (task 1609) and the whole reason the sidecar exists.  It IS unlinked, in
    exactly one place: ``sweep.reap_orphan_locks``, the server-start pass that
    stops the root accumulating a sidecar per id whose record has left it.  It
    removes the sidecar of any id whose record is not in the queue root,
    including archived ones a later writer may lock again — safe by the
    DELETION-SAFE re-validation below.  ``make_id``'s counter sidecars are
    never candidates (``SEQ_COUNTER_SUFFIX``).

    DELETION-SAFE:
    After acquiring the flock, the acquirer re-checks that the path still names
    the inode it locked, and re-opens if not.  So a holder may unlink the
    sidecar inside its critical section: a waiter queued on the old inode can
    never run beside a newcomer that created a fresh one.  The stable-inode
    contract above is unchanged — a sidecar is never renamed or replaced while
    in use.

    Usage::

        with escalation_id_lock(queue_dir, escalation_id):
            data = read(); data = mutate(data); atomic_write(data)
    """
    lock_path = Path(queue_dir) / f'{escalation_id}.json.lock'
    # Defensively create queue_dir so standalone callers (e.g. task ε sweep/reaper)
    # can take the lock without having first instantiated an EscalationQueue.
    Path(queue_dir).mkdir(parents=True, exist_ok=True)
    while True:
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            if _fd_still_names(fd, lock_path):
                break
        except BaseException:
            os.close(fd)
            raise
        os.close(fd)
    try:
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


#: The sidecar-stem suffix of the filer's subject and root-cause locks.  It is
#: not ``SEQ_COUNTER_SUFFIX`` and no ``esc-*.json`` record shares the stem, so
#: ``escalation/sweep.py::reap_orphan_locks`` reaps a released sidecar at startup.
_FILING_LOCK_SUFFIX = '.subject'
#: The longest task_id (in UTF-8 bytes) a subject sidecar spells out: with the
#: ``esc-`` prefix and the ``.subject.json.lock`` tail it stays under NAME_MAX (255).
_READABLE_SUBJECT_MAX_BYTES = 200


def _subject_lock_stem(task_id: str) -> str:
    """The subject sidecar's stem: the task_id itself when it is a safe filename, else its hash.

    A task_id may hold ``/`` (a pytest node id) or outgrow a filename; those
    hash, as :func:`root_cause_lock` does, so every subject gets a lock.
    """
    if '/' not in task_id and '\0' not in task_id and (
        len(task_id.encode()) <= _READABLE_SUBJECT_MAX_BYTES
    ):
        return f'esc-{task_id}{_FILING_LOCK_SUFFIX}'
    digest = hashlib.sha256(task_id.encode()).hexdigest()[:16]
    return f'esc-subject-sha256-{digest}{_FILING_LOCK_SUFFIX}'


@contextlib.contextmanager
def subject_lock(queue_dir: Path, task_id: str) -> Iterator[None]:
    """Exclusive lock over filings about *task_id*: the filer's dedup check through its write.

    Built on :func:`escalation_id_lock`, so it inherits its cross-process,
    stable-inode, deletion-safe sidecar (named by :func:`_subject_lock_stem`).
    Lock order: this (or :func:`root_cause_lock`) -> ``make_id``'s counter
    lock -> the per-record lock; only ``escalation/filing.py::EscalationFiler``
    takes it.
    """
    with escalation_id_lock(queue_dir, _subject_lock_stem(task_id)):
        yield


@contextlib.contextmanager
def root_cause_lock(queue_dir: Path, canonical: str) -> Iterator[None]:
    """Exclusive lock over filings sharing the canonical root cause *canonical*.

    The sidecar stem hashes *canonical*, keeping its punctuation and spaces
    out of a filename.  Same lock order as :func:`subject_lock`.
    """
    digest = hashlib.sha256(canonical.encode()).hexdigest()[:16]
    with escalation_id_lock(queue_dir, f'esc-rootcause-{digest}{_FILING_LOCK_SUFFIX}'):
        yield

# Hard cap on EscalationQueue._archive_negative_cache (see _locate_path /
# _cache_archive_negative).  A polling client hammering many distinct
# nonexistent ids (typos, stale references, an adversarial sweep) must not
# grow the negative cache unboundedly; past this size it is reset outright
# rather than evicted piecemeal (simple, and negative-cache staleness is
# already bounded by the next self-archival — see _archive_resolved).
_ARCHIVE_NEGATIVE_CACHE_MAX_SIZE = 10_000

# Suffix marking a durable per-task_id sequence counter, ``esc-{task_id}.seq``.
# TWO coupled consumers, which is why it is a shared constant rather than a
# literal at either site: ``make_id`` NAMES the counter with it, and
# ``sweep.reap_orphan_locks`` uses it as its never-reap guard (a counter has no
# ``.json`` record, so it would otherwise look permanently orphaned).
SEQ_COUNTER_SUFFIX = '.seq'

# Hard cap on the NUMBER of Escalation.root_cause_variants entries — the DISTINCT
# pre-canonical root_cause spellings one L2 has been addressed by (task 3998).
# Same sole-writer/sole-trimmer, oldest-shed, count-every-drop policy as
# `escalation/src/escalation/amendments.py::MAX_AMENDMENTS`, and sized against
# the same post-canonicalisation fold rate; each entry is one elided LINE (a
# dedup key), so the whole list is bounded by 20 * ~370 chars ~= 7 KB.
# DELIBERATELY WELL ABOVE the server's over-fold alarm threshold
# (`_ROOT_CAUSE_OVERFOLD_VARIANT_THRESHOLD = 5`): the cap must never be what
# decides whether the signal fires, or a tighter cap would silently mute the
# very alarm it is meant to feed.  Past the cap the count keeps climbing in
# `root_cause_variants_truncated`, so the TRUE distinct total
# (`len(list) + truncated`) never plateaus.
_MAX_ROOT_CAUSE_VARIANTS = 20

# Hard cap on the NUMBER of Escalation.dedupe_children entries (see
# attach_dedupe_child, the SOLE writer and sole trimmer).
# WHY A BOUND IS NEEDED AT ALL: `DedupeConfig.for_gate_backlog()` sets
# `infra_dedupe_window_secs=float('inf')` BY DESIGN — a 300h-old gate MUST still
# fold — so nothing ever ages a gate-backlog parent out.  It gains one child id
# per Stage-1 cycle for as long as a human has not decided, and that whole record
# is then read and parsed by `get_pending()` on EVERY subsequent dedupe scan, so
# an unbounded list taxes the scan that produced it.
# Sizing is ARITHMETIC, not assertion: each entry is one escalation id
# `esc-{key}-{n}` (the longest live key family is `ticket-janitor`, so <= ~30
# chars, + ~3 bytes of JSON quoting/comma), hence
#
#   whole list <= 200 * ~33 bytes                              ~=  6.6 KB
#
# — the same envelope as `root_cause_variants` (~7 KB) and far under
# `amendments` (~88 KB).
# _MAX_DEDUPE_CHILDREN_HEAD is the HEAD-RETENTION reserve, and it is what makes
# this list's policy DIFFERENT from the two above.  `amendments` can shed purely
# oldest-first because the ORIGINAL framing is not in that list at all (it lives
# in the record's own immutable root_cause/detail/options/summary).
# `dedupe_children` has no such external anchor: the ids that ESTABLISHED the
# fold are the list's only record of where the parent came from.  On the very
# case this cap exists for — a gate-backlog parent folding for weeks — pure
# oldest-shed would erase the fold's origin and leave a window of only-recent
# ids, the least useful provenance possible for a record whose whole problem is
# that it is old.  Head + tail keeps both the origin and the current activity.
# Past the cap the OLDEST NON-HEAD ids are shed, each drop counted in the
# record's `dedupe_children_truncated`, so the TRUE provenance total
# (`len(children) + truncated`) never plateaus and the loss is a durable
# structured fact rather than log-only.
# `dedupe_count` is NOT capped and must never be — it is the recurrence SIGNAL
# (task 3522); `dedupe_children` is PROVENANCE.  The cap separates the two.
_MAX_DEDUPE_CHILDREN = 200
_MAX_DEDUPE_CHILDREN_HEAD = 20


class AmendmentOutcome(TypedDict):
    """What ONE :meth:`EscalationQueue.add_members_to_l2` call did to ``amendments``.

    An OUT-PARAM rather than a widened return value: the ``Escalation`` is that
    method's primary result and every existing call site reads it directly, so
    returning a tuple/NamedTuple would churn all of them into saying
    ``.escalation`` for a fact only one caller wants.

    WHY IT EXISTS: ``server.promote_to_l2`` reports ``amendment_recorded`` to its
    caller and triggers the truncation storm escape.  Both are facts the write
    path already computes INSIDE ``escalation_id_lock``.  Re-deriving them in the
    server from a pre-call ``queue.get`` plus a "did the count grow, or did the
    truncation counter grow" heuristic cost a second full read+parse on every
    fold AND was a real TOCTOU: this queue is explicitly built for cross-process
    mutators (the sidecar flocks), so a concurrent fold landing between the
    pre-read and the call made the reported flag wrong in either direction — this
    call's framing landing but reading False, or another caller's append making a
    suppressed repeat read True.  Reported from inside the lock, it is exact.

    Both keys are populated on EVERY return path — including the not-found and
    no-op early returns — so a caller never reads a stale or missing key.
    """

    recorded: bool  # THIS call appended an amendment
    dropped: int    # entries THIS call shed at the amendment-count cap,
                    # escalation/src/escalation/amendments.py::MAX_AMENDMENTS
    # THIS call added a previously-unseen PRE-canonical root_cause spelling
    # (task 3998).  Same TOCTOU argument as `recorded`: "is this spelling new to
    # the record" is only answerable against the record as it is INSIDE the lock.
    variant_added: bool
    # The record's TRUE distinct-spelling total AFTER this call —
    # `len(root_cause_variants) + root_cause_variants_truncated`, NOT the list
    # length, so it keeps climbing past `_MAX_ROOT_CAUSE_VARIANTS` instead of
    # plateauing exactly when a runaway makes it matter.  This is what the
    # server's over-fold threshold crossing is tested against.
    variants: int


class AmendWithRecord(TypedDict):
    """An :meth:`EscalationQueue.amend` call that read the record it names."""

    status: Literal['amended', 'repeat_framing', 'not_pending']
    escalation: Escalation  # as amended, or as found when nothing was recorded
    recorded: bool          # THIS call appended an amendment
    dropped: int            # entries THIS call shed at the amendment-count cap,
                            # escalation/src/escalation/amendments.py::MAX_AMENDMENTS


class AmendWithoutRecord(TypedDict):
    """An :meth:`EscalationQueue.amend` call that read no record."""

    status: Literal['no_framing', 'not_found']
    escalation: None
    recorded: bool
    dropped: int


# What ONE `amend` call did.  A RETURN value rather than an out-param, unlike
# `AmendmentOutcome`: `amend` has no pre-existing call sites to keep reading a
# bare `Escalation`.  Computed inside `escalation_id_lock` for the TOCTOU reason
# `AmendmentOutcome` states.  Discriminated on `status`, so a caller matching on
# it gets `escalation` typed exactly for that status and a type checker flags
# any status the caller leaves unhandled.
AmendResult = AmendWithRecord | AmendWithoutRecord


#: What :meth:`EscalationQueue._mutate` did to one record.
#: ``not_pending`` / ``not_terminal`` name a record the tier gate refused.
#: ``not_in_root`` is the pending tier's answer when the queue root holds no
#: file for the id: absent and archived are not told apart, because telling
#: them apart means walking the archive (see :meth:`EscalationQueue._mutate`).
MutationOutcome = Literal[
    'mutated', 'unchanged', 'not_found', 'not_in_root', 'not_pending', 'not_terminal',
    'unparseable',
]


@dataclass(frozen=True)
class MutationResult:
    """The outcome of one single-record mutation, and the record it concerns.

    ``record`` is the record as written (``mutated``), as the mutate saw it
    (``unchanged``), or as the tier gate found it (``not_pending`` /
    ``not_terminal``).  It is ``None`` for ``not_found``, ``not_in_root`` and
    ``unparseable``.
    """

    outcome: MutationOutcome
    record: Escalation | None


def _set_cascade_parent_if_unset(parent_id: str) -> Callable[[Escalation], bool]:
    """The mutate behind both cascade-parent writers: name *parent_id* unless a parent is already named.

    :meth:`EscalationQueue.mark_held_by_parent` (pending tier) and
    :meth:`EscalationQueue.mark_closed_by_cascade` (terminal tier) differ only
    in the tier they pass this to.
    """
    def set_if_unset(esc: Escalation) -> bool:
        if esc.cascade_parent_id is not None:
            return False
        esc.cascade_parent_id = parent_id
        return True

    return set_if_unset


def _set_filing_site_if_unset(site: FilingSite) -> Callable[[Escalation], bool]:
    """The mutate behind :meth:`EscalationQueue.mark_filing_site`: name *site* unless a site is already named."""
    def set_if_unset(esc: Escalation) -> bool:
        if esc.filing_site is not None:
            return False
        esc.filing_site = site
        return True

    return set_if_unset


# Side outputs of a mutate closure (see EscalationQueue._mutate). ONE idiom for
# every closure: it assigns what it learned under the lock to an enclosing local
# through `nonlocal`, read back after the mutation returns.  A single value is a
# plain local; several values are one of these frozen holders, so a misspelt
# field is a type error rather than a runtime KeyError on the mutated path only.
@dataclass(frozen=True)
class _LateCapture:
    """What :meth:`EscalationQueue._capture_late_resolution`'s mutate appended."""

    entry: LateResolution
    prior_class: str | None
    corrected: str | None
    dropped: int
    chars_elided: int


@dataclass(frozen=True)
class _MemberFold:
    """What :meth:`EscalationQueue.add_members_to_l2`'s mutate wrote."""

    appended: int
    promoted: bool


def _parse_record(escalation_id: str, text: str) -> Escalation | None:
    """Parse one record's JSON text, or ``None`` with a WARNING naming the id."""
    try:
        return Escalation.from_json(text)
    except (json.JSONDecodeError, KeyError, TypeError, UnknownEscalationValue) as e:
        logger.warning(f'Failed to parse escalation {escalation_id}: {e}')
        return None


R = TypeVar('R')
_Payload = TypeVar('_Payload')


@dataclass(frozen=True)
class ClaimResult(Generic[R]):
    """What ONE :meth:`EscalationQueue.claim_policy_class` or :meth:`EscalationQueue.release_policy_class` call did.

    ``record`` is the claimed (or released) record, or ``refusal`` is what the
    caller's refuse callback returned; never both. Both ``None`` means the id
    was not found in the queue root, failed to parse, or is not pending.
    """

    record: Escalation | None
    refusal: R | None

    def __post_init__(self) -> None:
        if self.record is not None and self.refusal is not None:
            raise ValueError('a claim cannot both succeed and be refused')


class ResolveOutcome(TypedDict):
    """What ONE :meth:`EscalationQueue.resolve` call actually DID (task 4495).

    An OUT-PARAM for exactly the reasons ``AmendmentOutcome`` above is one: only
    ``server.resolve_issue`` and ``dismiss_all_pending`` want this fact, while the
    ``Escalation`` is ``resolve()``'s primary return value and every other call
    site reads it directly — the member cascade, the steward, the five workflow
    auto-dismiss backstops — so widening the return into a tuple would churn all
    of them.

    WHY IT EXISTS: ``resolve()``'s already-terminal branch is a no-op, so a caller
    whose text did NOT apply gets back a perfectly healthy-looking ``Escalation``
    and is told nothing.  That is the esc-3902-1 harm: an agent's substantive
    resolution lands microseconds after an automated sweep dismissed the record,
    and the agent is told "success".

    Re-deriving these facts in the server from a pre-call ``queue.get`` would cost
    a second full read+parse on every resolve AND be a real TOCTOU: this queue is
    explicitly built for cross-process mutators (the sidecar flocks), so an
    auto-dismiss landing between the pre-read and the call makes the reported flag
    wrong in either direction — reading "pending, so my text will apply" for a
    call that is about to no-op.  Computed INSIDE ``escalation_id_lock``, where
    the check-and-set itself happens, these are exact.

    Every key is populated on EVERY return path — including the not-found early
    return — so a caller never reads a stale or missing key.
    """

    applied: bool                          # THIS call wrote the incoming resolution
    prior_status: str | None               # the record's status BEFORE this call; None if absent
    prior_resolved_by: str | None          # who had already closed it, when applied is False
    late_resolution_captured: bool         # the text was preserved in `late_resolutions` instead
    resolution_class_corrected: str | None  # the stamp this call re-derived, or None


def blank_resolve_outcome() -> ResolveOutcome:
    """The outcome of a resolve that did nothing, which ``resolve()`` seeds first."""
    return {
        'applied': False,
        'prior_status': None,
        'prior_resolved_by': None,
        'late_resolution_captured': False,
        'resolution_class_corrected': None,
    }


#: Where a queue directory's landing index lives, relative to it.
LANDING_INDEX_SUBDIR = 'by-task'


def landing_index_for(queue_dir: Path) -> LandingIndex:
    """The landing index of *queue_dir*, ``<queue_dir>/by-task/``: the one statement of where it lives.

    The queue writes a filed line at create and ensures one at archive;
    ``archive.prune_archive`` appends tombstones and the startup sweep's
    pass 0 repairs missing lines through this same location.
    """
    return LandingIndex(Path(queue_dir) / LANDING_INDEX_SUBDIR)


@dataclass(frozen=True)
class TaskHistory:
    """One task's records in a queue: the live ones, and the ones pruned past retention.

    ``pruned`` holds the task's tombstones whose id is not among ``records``,
    each as written by ``archive.prune_archive`` from the record it parsed, so
    a pruned record that never had a filed line is still reported.
    """

    records: tuple[Escalation, ...]
    pruned: tuple[IndexTombstone, ...]


def index_pending_l2_parents(records: Iterable[Escalation]) -> dict[str, frozenset[str]]:
    """Map each member id to the ids of the pending level-2 records listing it.

    The one definition of an L1's parents (task 3587).  A member with two
    entries is a co-parent shape: resolution cascades only downward, so when
    one parent closes the other is left pending over dismissed members.
    """
    parents: dict[str, set[str]] = {}
    for record in records:
        if record.level != 2 or record.status != 'pending':
            continue
        for member_id in record.members:
            parents.setdefault(member_id, set()).add(record.id)
    return {member_id: frozenset(ids) for member_id, ids in parents.items()}


class EscalationQueue:
    """Filesystem queue for escalations.

    Each escalation is a JSON file named {id}.json in the queue directory.
    Writes are atomic (tmp file + rename). Reads tolerate partial writes.
    The read paths (``get`` / ``get_by_task`` / ``get_pending``) may run on
    worker threads while writes run on the loop thread, which is why
    iteration over the archive-listing memo is snapshot-based.
    """

    def __init__(self, queue_dir: Path):
        self.queue_dir = Path(queue_dir)
        self.queue_dir.mkdir(parents=True, exist_ok=True)
        self._notify_subscription: Subscription[Escalation] | None = None
        self._resolve_subscription: Subscription[ResolutionEvent] | None = None
        # Deliveries a closed loop refused; see dropped_callback_deliveries.
        self._dropped_callback_deliveries = 0
        self._dropped_lock = threading.Lock()
        # Archive listing cache (serves get()/_locate_path).
        # None = not yet built; dict = {dated-subdir-name: set-of-esc-id-stems}.
        # Lazy-built on first archive lookup; incrementally updated in _archive_resolved.
        self._archive_listing: dict[str, set[str]] | None = None
        # Negative-result cache for _locate_path's cross-process re-probe: an
        # id that a targeted re-probe confirmed genuinely absent, so repeated
        # lookups for it don't re-rglob the archive on every call.  Cleared
        # wholesale in _archive_resolved (this instance's next self-archival)
        # and hard-capped at _ARCHIVE_NEGATIVE_CACHE_MAX_SIZE.  See
        # _locate_path / _cache_archive_negative for the full rationale.
        self._archive_negative_cache: set[str] = set()
        self._landing_index = landing_index_for(self.queue_dir)

    def set_notify_callback(
        self, callback: Callable[[Escalation], None], *,
        deliver_on: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        """Register the callback fired for a newly submitted or refreshed pending record.

        Delivery follows ``escalation/src/escalation/callback_delivery.py``:
        without *deliver_on* the callback runs inline on the firing thread;
        with it, the callback runs on that loop, so a ``submit()`` called off
        the loop returns before the callback runs.
        """
        self._notify_subscription = Subscription(callback, deliver_on)

    def set_resolve_callback(
        self, callback: Callable[[ResolutionEvent], None], *,
        deliver_on: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        """Register the callback fired when a record is resolved, dismissed or parked.

        The callback receives one ``models.ResolutionEvent`` per record, built
        by ``escalation/src/escalation/resolution_events.py::resolution_event``:
        a copy of the record, plus the action its ruling record (itself, or the
        cascade parent that closed or holds it) issued.

        Delivery follows ``escalation/src/escalation/callback_delivery.py``:
        without *deliver_on* the callback runs inline on the firing thread;
        with it, the callback runs on that loop, so ``resolve()``, ``park()``
        and ``submit_resolved()`` called off the loop return before the
        callback runs.  An L2 and its cascade members still arrive in firing
        order.
        """
        self._resolve_subscription = Subscription(callback, deliver_on)

    @property
    def dropped_callback_deliveries(self) -> int:
        """How many callback deliveries a closed ``deliver_on`` loop refused."""
        return self._dropped_callback_deliveries

    def _deliver(
        self, subscription: Subscription[_Payload] | None, payload: _Payload, *, record_id: str,
    ) -> None:
        """Deliver *payload*, about *record_id*, to *subscription*, if registered; count a dropped delivery."""
        if subscription is None:
            return
        if not deliver(subscription, payload, record_id=record_id):
            with self._dropped_lock:
                self._dropped_callback_deliveries += 1

    def _deliver_resolution(self, record: Escalation, *, parent: Escalation | None = None) -> None:
        """Deliver *record*'s ``ResolutionEvent``, ruled by *parent* if given; build none with no callback registered."""
        if self._resolve_subscription is None:
            return
        self._deliver(
            self._resolve_subscription, resolution_event(record, parent=parent), record_id=record.id,
        )

    def _scan_archive_listing(self) -> dict[str, set[str]]:
        """Build the archive listing from a single rglob scan.

        Returns a dict mapping dated-subdir-name (e.g. '2025-06-15') to a set
        of esc-id stems (e.g. {'esc-1-1', 'esc-1-2'}) for all files under the
        archive root.  Returns an empty dict when the archive root does not exist.
        """
        archive_root = self.queue_dir / escalation_layout.ARCHIVE_SUBDIR
        listing: dict[str, set[str]] = {}
        if archive_root.exists():
            for path in archive_root.rglob('esc-*.json'):
                listing.setdefault(path.parent.name, set()).add(path.stem)
        return listing

    def _get_archive_listing(self) -> dict[str, set[str]]:
        """Return the memoised archive listing, building it on first access."""
        if self._archive_listing is None:
            self._archive_listing = self._scan_archive_listing()
        return self._archive_listing

    def _iter_archive_paths(self, pattern: str) -> Iterator[Path]:
        """Yield escalation JSON files from the archive subtree matching *pattern*.

        Returns an empty iterator when the archive root does not exist, avoiding
        a spurious ``rglob`` call on a missing directory.  Centralising the
        existence-check + rglob here means its callers (``_locate_path``'s
        re-probe, ``newest_terminal_by_task``, ``_recover_seq_from_disk``)
        benefit from any future caching added in one place; get_by_task's
        archive tier does not call it, reading through the landing index.
        Note: make_id() uses this only via ``_recover_seq_from_disk`` — i.e.
        when its counter file is absent or unparseable, which includes a
        brand-new task_id's first mint — never while the counter is intact;
        the counter remains authoritative in steady state.
        """
        archive_root = self.queue_dir / escalation_layout.ARCHIVE_SUBDIR
        if archive_root.exists():
            yield from archive_root.rglob(pattern)

    def submit(self, escalation: Escalation) -> str:
        """Write *escalation* as a new pending record, notify, and return its id.

        The write is atomic (``{id}.tmp`` renamed to ``{id}.json``), fsync'd
        before return like the seq counter that names it, and serialized per id
        by ``escalation_id_lock`` (``_write_created``).  The notify callback
        fires outside the lock, so a callback that re-enters the queue for the
        same id does not deadlock.

        An id that does not start with ``esc-{task_id}-`` is legal and lands
        unchanged; an INFO line records both values (see ``make_id``).

        Raises:
            UnregisteredEscalationCategory: an unregistered
                ``escalation.category``, before anything is written.
            ValueError: a ``note_to_file`` record, before anything is written;
                it is never pending.
        """
        require_registered_category(escalation.category)
        if escalation.note_to_file:
            raise ValueError(
                f'note-to-file record {escalation.id} (task {escalation.task_id}) '
                'is filed resolved via submit_resolved and is never pending; '
                'submit() refused it'
            )
        self._write_created(escalation)
        logger.info(f'Escalation submitted: {escalation.id} [{escalation.severity}]')
        # OBSERVABILITY ONLY — never rejects, never raises.  `make_id`'s argument
        # is an id-NAMESPACE key, not a task_id, and five production sites
        # diverge deliberately (curator_escalator.py x3, ticket_janitor.py x2),
        # so this records the divergence where it is CREATED rather than leaving
        # it to be rediscovered by the next failed design (it has already cost
        # two design cycles — ruling esc-3999-2).  Adjacent to the line above so
        # the two correlate in a log.
        # Total over task_id: an f-string interpolation of None yields
        # 'esc-None-' and simply does not match — no branch, no crash.
        # INFO, not DEBUG: DEBUG is off in production, and a guard nobody's log
        # level shows is not observability.  Emitted once PER DIVERGENT SUBMIT
        # with NO module-level "already warned" memo — a memo keyed on ids would
        # grow without bound over a long-lived server process, the identical
        # defect task 4885 closes for `dedupe_children` two functions below, and
        # the divergence is rare enough (42 of 2,972 corpus records, ~1.4%) that
        # a second line on ~1 submit in 70 is proportionate.  Do not "optimise"
        # a memo back in.
        if not escalation.id.startswith(f'esc-{escalation.task_id}-'):
            logger.info(
                'submit: escalation id %r does not encode its task_id %r '
                '(id-namespace key differs from the stored task_id); this is '
                'legitimate — nothing may derive a task_id from a filename or '
                'an escalation id',
                escalation.id, escalation.task_id,
            )

        self._deliver(self._notify_subscription, escalation, record_id=escalation.id)
        return escalation.id

    def _locate_path(self, escalation_id: str) -> Path | None:
        """Return the on-disk path for *escalation_id*, or None if it is in neither tier.

        1. The queue root, ``queue_dir/{escalation_id}.json``.
        2. The archive, through the memoised per-dated-subdir listing.  Several
           dated copies log a WARNING, and the newest ``YYYY-MM-DD`` parent wins
           (a non-date parent name sorts oldest).
        3. On a listing miss, one targeted archive re-probe, because the memo
           can predate another instance's archival.  A hit is folded into the
           memo.  A miss is negative-cached (``_cache_archive_negative``) and
           not re-probed until this instance's next self-archival or the
           ``_ARCHIVE_NEGATIVE_CACHE_MAX_SIZE`` reset.

        Shared by ``get()`` and the terminal tier of ``_mutate()``; the pending
        tier deliberately does not call it.
        """
        path = self.queue_dir / f'{escalation_id}.json'
        if path.exists():
            return path
        # Fall back to archive using the memoised per-subdir listing.
        # Reconstruct candidate paths from the listing without re-rglob-ing.
        archive_root = self.queue_dir / escalation_layout.ARCHIVE_SUBDIR
        listing = self._get_archive_listing()
        candidates = [
            archive_root / subdir / f'{escalation_id}.json'
            for subdir, stems in list(listing.items())
            if escalation_id in stems
            and (archive_root / subdir / f'{escalation_id}.json').exists()
        ]
        reprobed = False
        if not candidates and escalation_id not in self._archive_negative_cache:
            # The memoised listing can predate another EscalationQueue
            # instance's archival of this id (cross-process staleness — see
            # docstring point 3).  Do a single targeted re-probe of the
            # archive subtree before concluding absence.  Skipped when the
            # id is already known-absent (negative-cached) from a prior
            # re-probe this instance lifetime.
            candidates = list(self._iter_archive_paths(f'{escalation_id}.json'))
            reprobed = True
        if not candidates:
            if reprobed:
                # Re-probe confirmed genuine absence: negative-cache it so a
                # repeated lookup for this id doesn't re-scan the archive.
                self._cache_archive_negative(escalation_id)
            return None
        if len(candidates) > 1:
            logger.warning(
                f'Multiple archive files for {escalation_id}: '
                f'{[str(p) for p in candidates]}; selecting newest by parent dir date'
            )
            # YYYY-MM-DD sorts lexicographically == chronologically.
            # Non-YYYY-MM-DD parent names fall back to '' (treated as oldest),
            # matching the comment and ensuring valid date dirs always win.
            selected = max(
                candidates,
                key=lambda p: (
                    p.parent.name
                    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', p.parent.name)
                    else ''
                ),
            )
        else:
            selected = candidates[0]
        if reprobed:
            # Fold the re-probe hit into the memo so a repeated lookup for
            # this id is a cache hit rather than a re-scan (bounds a polled
            # server to at most one targeted rglob per archived-elsewhere id).
            listing.setdefault(selected.parent.name, set()).add(escalation_id)
        return selected

    def _cache_archive_negative(self, escalation_id: str) -> None:
        """Record *escalation_id* as re-probed-and-genuinely-absent.

        Bounds ``_locate_path``'s re-probe cost for an id that never
        resolves to an archived file (a typo, a stale client reference, an
        already-swept id) to at most one targeted rglob per instance
        lifetime *between clears* — without this, a polled server (or an
        adversarial/buggy caller) requesting the same nonexistent id
        repeatedly re-triggers a full ``archive_root.rglob`` on every call,
        exactly the per-call O(archive) cost the positive memo was built to
        eliminate.

        Cleared wholesale in ``_archive_resolved`` (this instance's next
        self-archival) so a negative-cached id that some OTHER instance
        archives afterward is not masked indefinitely — only until this
        instance's own next archival checkpoint.  Hard-capped at
        ``_ARCHIVE_NEGATIVE_CACHE_MAX_SIZE``: past that size the cache is
        reset outright (simplest bound; avoids unbounded growth from a sweep
        of many distinct nonexistent ids without needing LRU bookkeeping).
        """
        if len(self._archive_negative_cache) >= _ARCHIVE_NEGATIVE_CACHE_MAX_SIZE:
            logger.info(
                f'Archive negative cache exceeded {_ARCHIVE_NEGATIVE_CACHE_MAX_SIZE} '
                'entries; resetting'
            )
            self._archive_negative_cache.clear()
        self._archive_negative_cache.add(escalation_id)

    def get(self, escalation_id: str) -> Escalation | None:
        """Read one escalation by id, from the queue root or else the archive.

        Locates the record with ``_locate_path`` (root first, then the newest
        archive copy, behind its re-probe and negative cache) and reads it
        holding no lock.  A ``FileNotFoundError`` between locate and read means
        the record moved, so ``get`` re-locates and retries the read once.
        Returns None when the id is in neither tier, is gone after the retry,
        or does not parse (``_parse_record`` logs a WARNING).  Any other
        ``OSError`` from the read, or a ``UnicodeDecodeError`` decoding it,
        propagates.
        """
        for attempt in range(2):
            path = self._locate_path(escalation_id)
            if path is None:
                return None
            try:
                text = path.read_text()
            except FileNotFoundError:
                if attempt == 0:
                    logger.debug(
                        f'get: {escalation_id} vanished between locate and read '
                        '(likely concurrent archive-sweep relocation); '
                        're-locating and retrying'
                    )
                    continue
                logger.debug(
                    f'get: {escalation_id} still missing after re-locate retry; '
                    'treating as genuinely absent'
                )
                return None
            return _parse_record(escalation_id, text)
        return None  # pragma: no cover - loop always returns within 2 attempts

    def get_by_task(
        self, task_id: str, status: str | None = None, level: int | None = None,
        agent_role: str | None = None,
    ) -> list[Escalation]:
        """Return *task_id*'s records that pass the status / level / agent_role filters.

        - Root tier: every ``esc-*.json`` in the queue root, read tolerantly
          and matched on the STORED task_id, never the filename.  With
          ``status == 'pending'`` the read stops here: the root is the ground
          truth for open records, whichever writer wrote them.
        - Archive tier: the ids in the task's landing index that the root tier
          did not answer, tombstoned ids skipped, each read through
          :meth:`get` (which retries a record moved mid-read, so a root record
          archived during the scan is still listed).  An unreadable record is
          a WARNING and is skipped.  ``get()``'s archive listing is built once
          per instance (one filename walk of the archive, no parse), so only an
          instance's first archive-tier read walks the archive; a caller that
          builds a fresh EscalationQueue per call pays that walk every time.

        A root copy answers for its id, as in ``get()``.
        """
        index_read = None if status == 'pending' else self._read_task_index(task_id)
        return self._records_for_task(
            task_id, index_read, status=status, level=level, agent_role=agent_role,
        )

    def get_task_history(self, task_id: str, *, level: int | None = None) -> TaskHistory:
        """*task_id*'s default-read records and its pruned tombstones, both filtered by *level*.

        ``records`` is what ``get_by_task(task_id, level=level)`` returns.  A
        tombstone is filtered on its own level, and one whose id is a live
        record is not reported pruned.  Records pruned before the landing index
        began left no tombstone, so they appear in neither field.
        """
        index_read = self._read_task_index(task_id)
        records = self._records_for_task(
            task_id, index_read, status=None, level=level, agent_role=None,
        )
        live = {esc.id for esc in records}
        pruned = tuple(
            t for t in index_read.tombstones
            if t.id not in live and (level is None or t.level == level)
        )
        return TaskHistory(tuple(records), pruned)

    def _read_task_index(self, task_id: str) -> TaskIndexRead:
        """*task_id*'s landing-index lines; an unreadable index file is a WARNING and reads empty."""
        try:
            return self._landing_index.read(task_id)
        except OSError as exc:
            logger.warning(
                'Failed to read the landing index of task %r: %s; '
                'its archived records are omitted from this read', task_id, exc,
            )
            return TaskIndexRead((), ())

    def _records_for_task(
        self, task_id: str, index_read: TaskIndexRead | None, *,
        status: str | None, level: int | None, agent_role: str | None,
    ) -> list[Escalation]:
        """The root tier, then (unless *index_read* is None) the index-located archive tier."""

        def wanted(esc: Escalation) -> bool:
            return (
                esc.task_id == task_id
                and (status is None or esc.status == status)
                and (level is None or esc.level == level)
                and (agent_role is None or esc.agent_role == agent_role)
            )

        # handled: the ids whose root file answered for them; seen: the ids
        # already returned, so two files carrying one id count once.
        handled: set[str] = set()
        seen: set[str] = set()
        results: list[Escalation] = []
        for path in self.queue_dir.glob('esc-*.json'):
            esc, reason = read_escalation_for_scan(path, context='queue.get_by_task')
            # A vanished root record moved or was pruned mid-scan; leaving it
            # unhandled lets the archive tier find it where it went.
            if reason != 'vanished':
                handled.add(path.stem)
            if reason == 'ok' and esc is not None and wanted(esc) and esc.id not in seen:
                seen.add(esc.id)
                results.append(esc)
        if index_read is None:
            return results
        tombstoned = index_read.tombstoned_ids
        for entry in index_read.entries:
            if entry.id in handled or entry.id in seen or entry.id in tombstoned:
                continue
            esc = self._get_for_scan(entry.id)
            if esc is not None and wanted(esc) and esc.id not in seen:
                seen.add(esc.id)
                results.append(esc)
        return results

    def _get_for_scan(self, escalation_id: str) -> Escalation | None:
        """:meth:`get`, with a read fault it would propagate turned into a WARNING and None."""
        try:
            return self.get(escalation_id)
        except (OSError, UnicodeDecodeError) as exc:
            logger.warning(
                'Failed to read indexed record %s: %s; skipping it', escalation_id, exc,
            )
            return None

    def has_open(
        self,
        task_id: str,
        *,
        level: int | None,
        category: str | None = None,
        agent_role: str | None = None,
        dedupe_fingerprint: str | None = None,
    ) -> bool:
        """True when *task_id* has a pending record at *level* (any level when None) passing the filters.

        ``category``, when given, keeps only records of that category (a
        signature filter, task 2757: a new root cause is not suppressed by an
        unrelated open record), and must be a registered
        ``escalation.categories.EscalationCategory`` or this raises
        ``UnregisteredEscalationCategory``.  ``agent_role`` and
        ``dedupe_fingerprint`` keep only records carrying exactly that value.
        Every pending record counts whatever its severity.
        """
        return bool(self.find_open(
            task_id, level=level, category=category, agent_role=agent_role,
            dedupe_fingerprint=dedupe_fingerprint,
        ))

    def find_open(
        self,
        task_id: str,
        *,
        level: int | None,
        category: str | None = None,
        agent_role: str | None = None,
        dedupe_fingerprint: str | None = None,
    ) -> list[Escalation]:
        """The pending records :meth:`has_open` answers on, oldest first (timestamp, then id)."""
        if category is not None:
            require_registered_category(category)
        open_records = self.get_by_task(
            task_id, status='pending', level=level, agent_role=agent_role,
        )
        return sorted(
            (
                esc for esc in open_records
                if (category is None or esc.category == category)
                and (dedupe_fingerprint is None or esc.dedupe_fingerprint == dedupe_fingerprint)
            ),
            key=lambda esc: (esc.timestamp, esc.id),
        )

    def has_open_l1(
        self,
        task_id: str,
        *,
        category: str | None = None,
        dedupe_fingerprint: str | None = None,
    ) -> bool:
        """:meth:`has_open` at level 1; S1 ω deletes this forward.

        Level-1 is the handed-to-human tier: the presence of one signals that
        the workflow must not auto-requeue the task — a human will unblock.
        This counts EVERY pending L1 whatever its severity; the workflow's
        hand-off gates instead admit an open L1 only when
        ``escalation.pins.is_queue_handoff`` calls it a hand-off, so an info
        L1 never holds a task there.  ``dedupe_fingerprint``'s first caller is
        ``fused-memory/scripts/memory_eval_runner.py``, which files many
        fingerprints under one synthetic task id.
        """
        return self.has_open(
            task_id, level=1, category=category, dedupe_fingerprint=dedupe_fingerprint,
        )

    def dismiss_if_covered(self, esc: Escalation, *, resolver: str) -> list[str]:
        """Dismiss *esc* when an open L1 of its category covers its task.

        Returns the ids of the covering L1s; when none covers it, nothing is
        written and the list is empty.  Category-scoped, unlike
        :meth:`has_open_l1`'s default: an L1 about another category does not
        cover a new root cause (the unblock-4917 amendment).  An L1 covers only
        once it carries an amendment naming *esc*, so the dismissal never
        silences it.  The category is matched here rather than through
        ``has_open_l1(category=)``, which raises for a legacy category.
        """
        covering = []
        for l1 in self.get_by_task(esc.task_id, status='pending', level=1):
            if l1.category != esc.category:
                continue
            amended = self.amend(
                l1.id,
                agent_role=resolver,
                summary=f'Covered L0 {esc.id}: {esc.summary}',
                detail=(
                    f'{esc.id} ({esc.agent_role}, severity={esc.severity}) was dismissed '
                    f'by {resolver} as covered by this open {esc.category} L1.\n\n{esc.detail}'
                ),
            )
            if amended['status'] in ('amended', 'repeat_framing'):
                covering.append(l1.id)
        if covering:
            self.resolve(
                esc.id,
                (
                    f'Dismissed by {resolver} — open L1 already covers this task '
                    f'(task_id={esc.task_id}, category={esc.category}, '
                    f'covering={", ".join(covering)})'
                ),
                dismiss=True,
                resolved_by=resolver,
            )
        return covering

    def find_terminal_by_citation(
        self, task_id: str, category: str, citation_sha: str | None,
    ) -> Escalation | None:
        """Newest TERMINAL record matching ``(task_id, category, citation_sha)``, or None.

        A PURE READ with no side effects.  It answers one question: *was this
        exact evidence already adjudicated?*  ``has_open_l1`` above answers the
        complementary one — *is a duplicate still OPEN?* — and reads PENDING
        records only.  The two are deliberately disjoint: a PENDING match is
        NOT reported here, because that case is already ``has_open_l1``'s
        contract and reporting it in both places would blur which guard fired.

        Why a terminal-record read exists at all (task 4499): the
        ``provenance_unattributed`` reject condition is ABSORBING — main only
        moves forward, so evidence that stopped surviving stays gone.  Once the
        auto-watcher resolves the L1, the pending-only guard goes False and the
        next tick refiles the identical finding, forever: a close-then-refile
        ping-pong.  Matching the citation sha carried on the RESOLUTION makes
        "already adjudicated" answerable from the archive, so the refile can be
        suppressed while genuine NEW evidence (a different sha, or none at all)
        still gets through.

        A falsy *citation_sha* short-circuits to None — the
        ``find_dedupe_parent`` falsy-key convention.  An absent identity is not
        an identity, and suppressing on one would collapse unrelated findings.

        The scan itself, and why it is targeted, is ``newest_terminal_by_task``.

        A *category* outside ``escalation.categories.EscalationCategory`` raises
        ``UnregisteredEscalationCategory``.
        """
        require_registered_category(category)
        if not citation_sha:
            return None
        return self.newest_terminal_by_task(
            task_id, category, lambda esc: esc.citation_sha == citation_sha,
        )

    def newest_terminal_by_task(
        self, task_id: str, category: str, matches: Callable[[Escalation], bool],
    ) -> Escalation | None:
        """Newest TERMINAL record of *task_id* and *category* that *matches* accepts, or None.

        A PURE READ.  Terminal means ``resolved`` or ``dismissed``; a pending
        record is never returned, whatever *matches* says.  The caller states
        only its own identity rule in *matches*; newest is by ``resolved_at``.

        Cost — why the TARGETED per-task glob (``esc-{task_id}-*.json`` over
        the queue root plus ``_iter_archive_paths``, the shape
        ``_recover_seq_from_disk`` already uses) rather than
        ``get_by_task``'s full-archive ``esc-*.json`` rglob: callers run it on
        paths that recur every tick or cycle in the storm case they suppress,
        over an archive shared across 7+ projects.  An O(whole-archive) parse
        per tick would be the wrong bound.

        The ``.json`` suffix is load-bearing for the same three reasons
        ``_recover_seq_from_disk`` lists: it excludes the
        ``esc-{task_id}{SEQ_COUNTER_SUFFIX}`` counter, the ``{id}.json.lock``
        sidecars, and submit's ``{id}.tmp`` staging files.  The glob
        OVER-matches sibling hyphenated task ids (``esc-1-2-3-9.json`` when
        scanning task ``'1-2'``), so the record's own ``task_id`` field — never
        a filename parse — is the authoritative filter.

        A *category* outside ``escalation.categories.EscalationCategory`` raises
        ``UnregisteredEscalationCategory``.
        """
        require_registered_category(category)

        pattern = f'esc-{task_id}-*.json'
        newest: Escalation | None = None
        newest_ts = datetime.min.replace(tzinfo=UTC)
        for path in itertools.chain(
            self.queue_dir.glob(pattern), self._iter_archive_paths(pattern),
        ):
            esc, reason = read_escalation_for_scan(
                path, context='queue.newest_terminal_by_task',
            )
            if reason != 'ok' or esc is None:
                continue
            # task_id is authoritative — the glob over-matches hyphenated siblings.
            if esc.task_id != task_id:
                continue
            if esc.category != category:
                continue
            if esc.status not in ('resolved', 'dismissed') or not matches(esc):
                continue
            # Malformed stamps sort OLDEST (never dropped, never displacing a
            # well-formed newer match) and are logged loudly, not swallowed.
            ts, _ = parse_timestamp_or_warn(
                esc.resolved_at,
                fallback=datetime.min.replace(tzinfo=UTC),
                context='queue.newest_terminal_by_task',
            )
            # Strictly-newer displaces, so a TIE keeps the incumbent — and the
            # queue root is scanned first, matching get_by_task's "queue_dir
            # copy takes precedence" rule for a root/archive duplicate pair.
            if newest is None or ts > newest_ts:
                newest, newest_ts = esc, ts

        return newest

    def get_pending(self) -> list[Escalation]:
        """Get all pending escalations."""
        results = []
        for path in self.queue_dir.glob('esc-*.json'):
            esc, reason = read_escalation_for_scan(path, context='queue.get_pending')
            if reason != 'ok' or esc is None:
                continue
            if esc.status == 'pending':
                results.append(esc)
        return results

    def get_pending_by_task(self) -> dict[str, list[Escalation]]:
        """``get_pending`` grouped by task id, deduplicated as ``get_by_task`` is.

        For any task id, ``result.get(task_id, [])`` is row for row what
        ``get_by_task(task_id, status='pending')`` returns over the same
        listing, whose first-copy-wins dedup on ``Escalation.id`` is scoped to
        one task. One listing serves every task, which is the point: the root
        also holds thousands of ``.lock`` and ``.seq`` sidecars, so a per-task
        call pays for the glob each time (task 8073).
        """
        grouped: dict[str, list[Escalation]] = {}
        seen: set[tuple[str, str]] = set()
        for esc in self.get_pending():
            if (esc.task_id, esc.id) in seen:
                continue
            seen.add((esc.task_id, esc.id))
            grouped.setdefault(esc.task_id, []).append(esc)
        return grouped

    def pending_l2_parents(self, member_ids: Iterable[str]) -> dict[str, frozenset[str]]:
        """``index_pending_l2_parents`` over one pending scan, for *member_ids* only.

        A requested id with no pending parent is absent from the result.
        """
        index = index_pending_l2_parents(self.get_pending())
        return {
            member_id: index[member_id]
            for member_id in dict.fromkeys(member_ids)
            if member_id in index
        }

    def resolve(
        self, escalation_id: str, resolution: str, dismiss: bool = False,
        *, resolved_by: str | None = None, resolution_turns: int | None = None,
        resolution_class: str | None = None,
        granted_files: list[str] | None = None,
        resolution_action: str | None = None,
        recut: bool = False,
        replan: bool = False,
        outcome: ResolveOutcome | None = None,
        ruled_by_human: bool | None = None,
        children: dict[str, dict] | None = None,
        superseded_by: list[int] | None = None,
        cascade_parent: Escalation | None = None,
        duplicate_of: str | None = None,
        resolved_via: CallerChannel | None = None,
        resolver_detail: str | None = None,
        guard: Callable[[Escalation], None] | None = None,
    ) -> Escalation | None:
        """Update an escalation's status to resolved or dismissed.

        ``granted_files`` (task 2505): an optional structured scope-expansion
        grant — a list of file-level, project-relative paths — stamped onto
        the record when not ``None``. Distinct from ``resolution``, which
        stays free-text human-readable rationale. Not propagated through the
        member cascade below: grants are L0 ``scope_violation`` escalations,
        which carry empty ``members`` lists.

        ``resolution_action`` (task 6617): stamped onto the record when not
        ``None``, inside the locked critical section, so it lands atomically
        with the status flip — in the archived JSON and on the
        resolve callback's event.  Never written on the already-terminal
        path, and not propagated through the member cascade: a member's event
        carries its parent's action instead.  It is parsed
        through ``models.parse_action`` before the lock (task 9687), so a value
        outside ``ResolveAction`` raises ``UnknownEscalationValue`` and nothing
        is written; the write boundary never persists an unparseable record.
        Per-row legality stays the caller's: ``escalation/action_effects.py::effect_for``
        is the authority ``escalation/server.py::resolve_issue`` consults first.

        ``children`` / ``superseded_by`` (task 8145): an abandon's
        cancel-with-children decisions, in their wire form, stamped like
        ``granted_files`` when not ``None``: on the applied path only, never
        on the already-terminal path, and not propagated through the member
        cascade. The archived head is the record the harness's abandon reads
        them from (plans/cancel-with-children-prd.md §4.12 step 3); shape
        validation is the caller's, ``escalation/server.py::resolve_issue``.

        ``recut`` (task 5516): qualifies a ``'restart'`` resolution — the next
        dispatch re-cuts the task fresh off main.  Any other pairing
        (``models.recut_action_conflict``) raises ``ValueError`` BEFORE the
        lock, so nothing is persisted (INV-1).  Stamped beside
        ``resolution_action`` on the applied path only; never on the
        already-terminal path and not propagated through the member cascade —
        a cascade member's event carries its parent's, as it does the action.

        ``replan`` (task 7708): qualifies a ``'restart'`` resolution — the next
        dispatch archives a plan confirmed before the ruling and plans fresh,
        keeping the branch.  Any other pairing
        (``models.replan_action_conflict``) raises ``ValueError`` BEFORE the
        lock, so nothing is persisted (INV-1).  Stamped beside ``recut`` on
        the applied path only; never on the already-terminal path and not
        propagated through the member cascade.

        ``duplicate_of`` (S2 PRD C5): the id of the survivor this record
        duplicates. A non-dismissing close or the record's own id
        (``models.duplicate_of_conflict``), or a value that reads no record or
        reads one under another id, an alias of this record included
        (``models.duplicate_of_survivor_conflict``), raises
        ``models.DuplicateOfRefused``, a ``ValueError``, BEFORE the lock, so
        nothing is persisted (INV-1).
        Stamped on the applied path only; never on the already-terminal path
        and not propagated through the member cascade: a member is no
        duplicate of the survivor.

        ``resolved_via`` / ``resolver_detail`` (S2 PRD ε, C6, D11): the
        escalation server passes its caller's channel and, for a human
        identity, the caller's own ``resolved_by`` argument. On the applied
        path both are written unconditionally, as ``cascade_parent_id`` is,
        because they describe this close's call: a close that names no
        channel (every in-process resolver) therefore clears a park's or a
        promote's earlier stamp. The already-terminal path writes neither.
        The member cascade passes this call's own ``resolved_via``, never the
        head's stored one, so members inherit exactly what the call claimed
        (OQ-8); ``resolver_detail`` stays on the head.

        ``resolution_class`` (plans/escalation-lifecycle-dashboard-prd.md Seam 1):
        an optional explicit ``'benign' | 'actionable'`` classification stamp,
        validated against ``RESOLUTION_CLASSES`` BEFORE the lock is taken —
        an invalid value raises ``ValueError`` naming the legal values and
        nothing is persisted (INV-1). When ``None``, the stamp defaults per
        the caller's ``resolved_by`` (see ``escalation.classify.
        default_resolution_class_for_resolver``). A class the record cannot
        carry (``models.note_to_file_class_conflict``) raises ``ValueError``
        inside the critical section before anything is written. A record whose
        level requires a class (``models.CLASS_REQUIRED_LEVELS``, level 2) closed
        with neither an explicit class nor a non-null resolver default raises
        ``models.ResolutionClassRequired`` there too, so the refusal writes nothing
        (INV-1; plans/instruments-honesty-prd.md decision 8).

        ``ruled_by_human`` (plans/instruments-honesty-prd.md decision 9): the
        caller's assertion that a human ruled on this record, stamped beside
        ``resolution_class`` on the applied path and forwarded through the
        member cascade. The already-terminal path never moves the record's
        flag: a captured late resolution records the assertion on its
        ``late_resolutions`` entry, and an uncaptured call discards it with
        its text.

        ``guard`` (task 8477): called on the pending record as read under
        ``escalation_id_lock``, before anything is written; any exception it
        raises propagates, as ``ResolutionClassRequired`` does, leaving the
        record and *outcome* untouched. It is never called on the
        already-terminal path and not propagated through the member cascade.
        It is opt-in, and its one caller is ``escalation/server.py::resolve_issue``,
        which re-judges its identity gate there. The "Declared pins" argument
        against raising below is about callers that never pass a guard.

        ``outcome`` (task 4495): an optional :class:`ResolveOutcome` dict filled
        in place with what this call DID — whether the resolution was actually
        applied, and the prior status/resolver when it was not.  Every key is
        written on every return path.  Read it rather than assuming a non-None
        return means the text took effect: the already-terminal branch below
        returns the STORED record unchanged.

        Concurrency: the close is a pending-tier mutation with
        ``archive_after`` (:meth:`_mutate_pending`), so two concurrent resolves
        for the same id serialize and produce exactly one archive copy.

        Already-terminal calls are a NON-LOSSY no-op (task 4495).  The record's
        ``status`` / ``resolution`` / ``resolved_at`` / ``resolved_by`` are never
        moved — downstream waiters have already consumed that terminal state —
        but when the stored close was an AUTOMATED sweep and the incoming call
        is a substantive human/agent resolution, the incoming text is appended to
        ``late_resolutions`` and persisted IN PLACE, root or archive, by a second,
        terminal-tier mutation.  ``amendments.py::is_late_resolution_worth_capturing`` is the
        predicate, ``_capture_late_resolution`` the capture itself.  A record
        that vanishes between the two answers ``None``.

        Callbacks and cascade run AFTER releasing the lock:
        - The resolve callback fires after the lock is released, preventing
          re-entrant callback → resolve deadlocks.
        - The member cascade calls ``self.resolve(member_id, …)`` for each L1
          member; each cascaded call takes its OWN distinct sidecar lock
          (different file → different inode → no same-fd re-entrancy/deadlock).

        Cascade: if the escalation is an L2 with a non-empty ``members`` list,
        after archiving the L2 each member id is resolved recursively with the
        same *resolution* text and the L2's own resolver.  The record field
        ``cascade_parent_id``, never ``resolved_by``, is what distinguishes a
        cascade close from a direct one.  *dismiss* is propagated so a
        dismissed L2 dismisses its members too.

        ``cascade_parent`` (S2 β2): the L2 record, as its own close wrote it,
        whose cascade makes this close; passed only by the member cascade
        below.  The applied path writes its id to ``cascade_parent_id``
        unconditionally, so a direct close (``None``) clears a parent a park
        left on a pending member: only a cascade-closed record names a parent.
        The member's callback event is ruled by it (``resolution_event``).

        Cascade contract:
        - Recursion terminates because L1 members carry empty ``members`` lists.
        - Per-member exceptions are caught and logged; a single bad member id
          never blocks the remaining cascade.
        - ``resolve()`` is idempotent, so cascading to an already-resolved member
          is a safe no-op.

        Ordering note (for resolve-callback consumers):
        The L2's callback is DELIVERED before the cascade to member L1s begins,
        but whether it RUNS before them depends on the subscription: inline
        delivery runs it with every member still pending, while a ``deliver_on``
        loop reached from another thread runs it later, usually after the whole
        cascade has completed.  So members may or may not be terminal when the
        L2 callback runs; re-query member state rather than assuming either.

        **Declared pins (task 4377): this method WARNS but never REFUSES.**
        Closing a record carrying ``pin_declared_by`` logs a WARNING naming the
        id, every declarer and the reason — an audit line, so an un-gated close
        is observable from ANY caller rather than silent.  Cascade members are
        covered for free by the self-recursion below.

        REFUSAL lives one layer up, at the
        ``escalation/server.py::resolve_issue`` chokepoint, which consults
        ``escalation/declared_pins.py::blocking_pin_declarations`` as a
        PRE-FLIGHT over the target plus every member.  Two mechanical reasons
        it cannot live here: (i) this method archives the L2 head BEFORE it
        cascades, so a refusal discovered per-member could only ever produce a
        half-closed cluster — head archived, members still pending — which is
        worse than either outcome; and (ii) ``resolve()`` returns
        ``Escalation | None``, so a refusal is indistinguishable from "not
        found" unless it raises, and most in-repo callers (harness
        self-clearing sentinels, workflow.py / steward.py L0 teardown,
        ``dismiss_all_pending``) wrap this call in a best-effort ``try/except``
        — a raise would be swallowed into a silent no-op, turning a protection
        into an invisible one and potentially wedging a sentinel auto-clearing
        a record it filed itself.
        """
        parsed_action = (
            None if resolution_action is None
            else parse_action(resolution_action, record_id=escalation_id)
        )
        if resolution_class is not None and resolution_class not in RESOLUTION_CLASSES:
            raise ValueError(
                f'invalid resolution_class {resolution_class!r}; '
                f'expected one of {sorted(RESOLUTION_CLASSES)} or None'
            )
        if (conflict := recut_action_conflict(parsed_action, recut)) is not None:
            raise ValueError(conflict)
        if (conflict := replan_action_conflict(parsed_action, replan)) is not None:
            raise ValueError(conflict)
        if (conflict := duplicate_of_conflict(escalation_id, duplicate_of, dismiss=dismiss)) is not None:
            raise DuplicateOfRefused(conflict)
        if duplicate_of is not None and (conflict := duplicate_of_survivor_conflict(
            escalation_id, duplicate_of, self.get(duplicate_of),
        )) is not None:
            raise DuplicateOfRefused(f'{conflict} (store {self.queue_dir})')

        # Seed BEFORE the lock so the early returns below leave a complete dict
        # rather than a stale caller-supplied one (the add_members_to_l2
        # convention).  Note this runs AFTER the resolution_class validation
        # above, so an INV-1 rejection leaves the caller's dict untouched —
        # nothing is persisted and nothing is reported.
        if outcome is not None:
            outcome.update(blank_resolve_outcome())

        def apply(esc: Escalation) -> bool:
            if guard is not None:
                guard(esc)
            esc.cascade_parent_id = cascade_parent.id if cascade_parent is not None else None
            stamped_class = stamped_resolution_class(esc, resolution_class, resolved_by)
            if outcome is not None:
                outcome['applied'] = True
                outcome['prior_status'] = esc.status
            esc.status = EscalationStatus.DISMISSED if dismiss else EscalationStatus.RESOLVED
            esc.resolution = resolution
            esc.resolved_at = datetime.now(UTC).isoformat()
            if resolved_by is not None:
                esc.resolved_by = resolved_by
            esc.resolved_via = resolved_via
            esc.resolver_detail = resolver_detail
            if resolution_turns is not None:
                esc.resolution_turns = resolution_turns
            esc.resolution_class = stamped_class
            if ruled_by_human is not None:
                esc.ruled_by_human = ruled_by_human
            if granted_files is not None:
                esc.granted_files = granted_files
            if children is not None:
                esc.children = children
            if superseded_by is not None:
                esc.superseded_by = superseded_by
            if parsed_action is not None:
                esc.resolution_action = parsed_action
            if duplicate_of is not None:
                esc.duplicate_of = duplicate_of
            esc.recut = recut
            esc.replan = replan
            return True

        result = self._mutate_pending(escalation_id, apply, archive_after=True)
        if result.outcome in ('not_pending', 'not_in_root'):
            # NON-LOSSY no-op (task 4495): the incoming text is refused, not
            # DISCARDED.  See _capture_late_resolution.  A root miss is either
            # archived or absent; only the capture's terminal tier tells which.
            return self._capture_late_resolution(
                escalation_id,
                seen_terminal=result.outcome == 'not_pending',
                resolution=resolution,
                resolved_by=resolved_by,
                dismiss=dismiss,
                resolution_class=resolution_class,
                ruled_by_human=ruled_by_human,
                cascade_parent_id=cascade_parent.id if cascade_parent is not None else None,
                outcome=outcome,
            )
        esc = result.record
        if result.outcome != 'mutated' or esc is None:
            return None

        logger.info(f'Escalation {escalation_id} {esc.status}: {resolution[:100]}')

        # Declared-pin AUDIT LINE (task 4377) — see the "Declared pins" section
        # of this docstring.  Because resolve() recurses into itself for each L2
        # member below, cascade members are covered by this same line with no
        # extra code — which matters, since the cascade is the path that spent
        # the mu-gate specimen on 2026-08-08.
        if esc.pin_declared_by:
            logger.warning(
                'Escalation %s closed (%s) despite a DECLARED PIN — declared_by=%s reason=%r. '
                'An open escalation preserves its subject task; this close may have spent it.',
                escalation_id, esc.status, ', '.join(esc.pin_declared_by), esc.pin_declared_reason,
            )

        self._deliver_resolution(esc, parent=cascade_parent)

        # Cascade to member L1s (L2 clusters only — L0/L1 have empty members).
        # Recursion is bounded: L1 members carry empty members[], so no deeper nesting.
        if esc.members:
            for member_id in esc.members:
                try:
                    self.resolve(
                        member_id,
                        resolution,
                        dismiss=dismiss,
                        resolved_by=esc.resolved_by,
                        resolved_via=resolved_via,
                        resolution_class=esc.resolution_class,
                        ruled_by_human=esc.ruled_by_human,
                        cascade_parent=esc,
                    )
                except Exception as e:
                    logger.warning(
                        'cascade: failed to resolve member %s of L2 %s: %s',
                        member_id, escalation_id, e,
                    )

        return esc

    def _capture_late_resolution(
        self, escalation_id: str, *, seen_terminal: bool,
        resolution: str, resolved_by: str | None, dismiss: bool,
        resolution_class: str | None, ruled_by_human: bool | None,
        cascade_parent_id: str | None, outcome: ResolveOutcome | None,
    ) -> Escalation | None:
        """Preserve one late resolution on an already-terminal record; return the record.

        *cascade_parent_id* names the L2 whose member cascade makes the
        incoming close, as :meth:`resolve`'s ``cascade_parent`` states it, else None.

        THE one caller is :meth:`resolve`, after its pending mutation found the
        record not pending, or found no file in the queue root.  Terminal is absorbing, so that stays true; the
        capture is its own terminal-tier mutation (:meth:`_mutate_terminal`),
        which re-reads the record under the lock, so the predicate
        (:func:`escalation.amendments.is_late_resolution_worth_capturing`), the outcome fields and
        the write all concern the same record.

        Fails closed and loud, never crashing the ``resolve()`` it rode in on:

        - a write that raises ``OSError`` → WARNING carrying the entry, and the
          on-disk record (``get``) is returned, so nothing unpersisted is
          handed back;
        - the record gone before the capture (pruned between the two critical
          sections) → WARNING carrying the text, and ``None``.  That needs
          *seen_terminal*: the pending section READ a terminal record in the
          root.  Without it the pending section only missed the root, so a
          record found nowhere is most likely one that never existed, and a
          resolve of an unknown id answers ``None`` and logs at INFO only.

        Fills *outcome*'s ``prior_*`` keys from the record it reads, and
        ``late_resolution_captured`` / ``resolution_class_corrected`` only when
        the entry reached disk.
        """
        captured: _LateCapture | None = None
        via_cascade = cascade_parent_id is not None

        def capture(esc: Escalation) -> bool:
            nonlocal captured
            if outcome is not None:
                outcome['prior_status'] = esc.status
                outcome['prior_resolved_by'] = esc.resolved_by
            logger.info(f'Escalation {escalation_id} already {esc.status}; resolve() is a no-op')
            if not is_late_resolution_worth_capturing(
                esc, resolution, resolved_by, via_cascade=via_cascade,
            ):
                return False

            prior_class = esc.resolution_class
            # Correct the stamp ONLY when it is the one the automated
            # dismissal DERIVED.  `default_resolution_class_for_resolver`
            # maps the reaper-sweep tier to 'benign' — i.e. the sweep
            # asserted "nothing actionable here" about a record whose
            # real resolution is the text we are capturing, which is the
            # esc-3902-1 harm.  An 'actionable' stamp is already the
            # truth this aims at, and 'moot-terminal-subject' (task 2724)
            # says something specific about WHY the record was closed
            # that flattening would destroy — neither is touched.
            #
            # A candidate EQUAL to the stored stamp is not a correction
            # either, so it is reported as none: `corrected` means "the
            # stamp this call re-derived", and re-deriving the value
            # already there re-derived nothing.  Two live routes reach
            # that: an explicit `resolution_class='benign'` argument,
            # and the L2 member cascade (see `resolve`) forwarding a
            # reaper-sweep L2's own 'benign' stamp onto a member that
            # was itself already auto-dismissed 'benign'.
            corrected: str | None = None
            if esc.resolution_class == 'benign':
                # `resolution_class` was validated against RESOLUTION_CLASSES at
                # the top of `resolve` and paired through stamped_resolution_class,
                # so the incoming value is known-legal here.
                candidate = stamped_resolution_class(
                    esc, resolution_class or 'actionable', resolved_by,
                )
                corrected = candidate if candidate != esc.resolution_class else None

            entry, chars_elided = build_late_resolution(
                resolution=resolution,
                resolved_by=resolved_by,
                dismiss=dismiss,
                # Preserved so the correction destroys nothing and the
                # original derivation stays auditable.
                prior_resolution_class=prior_class if corrected else None,
                ruled_by_human=ruled_by_human,
                timestamp=datetime.now(UTC).isoformat(),
            )
            # OLDEST-shed: these entries are strictly additional to the
            # record's own immutable terminal state, and a reader triaging NOW
            # wants the most recent finding.
            dropped_entries = append_late_resolution_capped(
                esc, entry, chars_elided=chars_elided,
            )
            if corrected is not None:
                esc.resolution_class = corrected
            captured = _LateCapture(
                entry=entry, prior_class=prior_class, corrected=corrected,
                dropped=dropped_entries, chars_elided=chars_elided,
            )
            return True

        try:
            result = self._mutate_terminal(escalation_id, capture)
        except OSError as exc:
            logger.warning(
                'Failed to persist late resolution for %s: %s; it survives only in '
                'this log line: %s',
                escalation_id, exc, captured.entry if captured is not None else resolution,
            )
            return self.get(escalation_id)

        if result.outcome == 'not_found':
            logger.log(
                logging.WARNING if seen_terminal else logging.INFO,
                'Could not locate on-disk record for %s; late resolution NOT '
                'persisted and survives only in this log line: %s',
                escalation_id, resolution,
            )
            return None
        esc = result.record
        if result.outcome != 'mutated' or esc is None or captured is None:
            return esc

        corrected = captured.corrected
        if outcome is not None:
            outcome['late_resolution_captured'] = True
            outcome['resolution_class_corrected'] = corrected

        # An L2 member cascade is an ORDINARY close path, not a race: resolving
        # an L2 re-resolves every member, stating the cascade explicitly
        # (`cascade_parent`, hence *cascade_parent_id*), and a member a sweep had
        # already auto-dismissed captures that forwarded text.  The
        # capture itself is still wanted (the L2's resolution can be a human's
        # substantive finding — see is_late_resolution_worth_capturing), but
        # calling it a late arrival "after that automated dismissal" would
        # describe a race that did not happen, and at WARNING it would dilute
        # the signal the real thing is supposed to carry.  Same facts, honest
        # framing, routine level.
        logger.log(
            logging.INFO if via_cascade else logging.WARNING,
            'Escalation %s was already dismissed by %r; %s from %r has been '
            'CAPTURED in late_resolutions '
            "(the record's terminal state is unchanged"
            '%s): %s',
            escalation_id, esc.resolved_by,
            (
                f'an L2 CASCADE forward from {cascade_parent_id}'
                if via_cascade else
                'a LATE resolution arriving after that automated dismissal'
            ),
            resolved_by,
            (
                f'; resolution_class corrected {captured.prior_class!r} -> '
                f'{corrected!r}'
            ) if corrected is not None else '',
            resolution[:200],
        )
        if captured.dropped:
            logger.warning(
                'resolve: %s shed %d oldest late resolution(s) at '
                'the MAX_LATE_RESOLUTIONS=%d cap (running total '
                "truncated=%d); the record's own terminal state is "
                'unaffected',
                escalation_id, captured.dropped, MAX_LATE_RESOLUTIONS,
                esc.late_resolutions_truncated,
            )
        if captured.chars_elided:
            logger.warning(
                'resolve: %s elided %d char(s) from a captured late '
                'resolution at the MAX_LATE_RESOLUTION_CHARS=%d cap '
                '(running total elided=%d); the kept text is the HEAD '
                'of what was submitted and says so in-band',
                escalation_id, captured.chars_elided, MAX_LATE_RESOLUTION_CHARS,
                esc.late_resolutions_chars_elided,
            )
        return esc

    def park(
        self,
        escalation_id: str,
        resolution: str,
        *,
        resolved_by: str | None = None,
        resolution_turns: int | None = None,
        resolved_via: CallerChannel | None = None,
        resolver_detail: str | None = None,
    ) -> Escalation | None:
        """Park an escalation: promote to level=2, stamp resolution_action='park',
        persist resolution text, keep status='pending' (NOT archived).

        Differs from resolve() in three ways:
        - status stays 'pending' (escalation remains OPEN — sweep-quiescence mechanism)
        - level is promoted to 2 (L2 = human-only consumer)
        - _archive_resolved is NOT called (record stays live in queue_dir)
        - resolved_at is NOT set (preserving the resolved_at=None ↔ status='pending' invariant)

        After releasing the per-id lock, fires the resolve callback to trigger the harness
        teardown (kill workflow + set task 'blocked') — same callback, different escalation state.

        For cluster L2s: persists ``cascade_parent_id=<L2-id>`` on each pending
        member (:meth:`mark_held_by_parent`, which keeps a parent already named),
        then fires the resolve callback per member with a ``'parked'`` event
        ruled by the L2.  A held member's ``resolved_by`` stays unset.  Members
        are never resolved or archived — they stay pending L1s covering their
        tasks.

        Idempotent: returns existing record unchanged if either (a) status != 'pending'
        (already resolved/dismissed) or (b) resolution_action == 'park' AND resolution
        is not None (already parked — resolution text was written by a prior park() call).
        The combined second guard prevents a re-park from re-firing teardown callbacks
        without falsely short-circuiting a first-time park() on an L2 whose
        resolution_action was pre-set to 'park' but resolution is still None.
        The first guard matches the contract of resolve().

        ``resolved_via`` / ``resolver_detail`` (S2 PRD ε, C6, D11) are stamped
        beside ``resolved_by`` when not ``None``, as :meth:`resolve` stamps them.
        """
        def stamp_park(esc: Escalation) -> bool:
            if esc.resolution_action == 'park' and esc.resolution is not None:
                return False
            # Promote to L2, stamp park metadata, keep status='pending'.
            esc.level = 2
            esc.resolution_action = ResolveAction.PARK
            esc.resolution = resolution
            if resolved_by is not None:
                esc.resolved_by = resolved_by
            if resolved_via is not None:
                esc.resolved_via = resolved_via
            if resolver_detail is not None:
                esc.resolver_detail = resolver_detail
            if resolution_turns is not None:
                esc.resolution_turns = resolution_turns
            # resolved_at stays None — parked escalation is still open/pending.
            return True

        result = self._mutate_pending(escalation_id, stamp_park)
        if result.outcome == 'unparseable':
            return None
        esc = result.record
        if result.outcome != 'mutated' or esc is None:
            # A root miss is never located by the mutation (archived, or
            # absent); answer with the record as stored, if any.
            found = esc if esc is not None else self.get(escalation_id)
            if found is not None:
                logger.info(
                    'Escalation %s already %s (resolution_action=%r); park() is a no-op',
                    escalation_id, found.status, found.resolution_action,
                )
            return found

        logger.info('Escalation %s parked (kept open at L2): %s', escalation_id, resolution[:100])

        # Fire resolve callback for the L2 itself to trigger harness teardown.
        self._deliver_resolution(esc)

        # Cluster L2: persist the parent on each pending member, then fire the
        # per-member callback with an event the L2 rules. Members are never
        # resolved — they stay pending L1s.
        if esc.members:
            for member_id in esc.members:
                try:
                    held = self.mark_held_by_parent(member_id, escalation_id)
                    match held:
                        case MutationResult(outcome='mutated' | 'unchanged', record=Escalation() as member):
                            self._deliver_resolution(member, parent=esc)
                        case MutationResult(outcome='not_pending', record=Escalation() as member):
                            # Mirror resolve()'s idempotent-member contract: a member
                            # already resolved/dismissed must not have its task
                            # driven to 'blocked' after closure.
                            logger.debug(
                                'park cascade: member %s of L2 %s already %s — skipping',
                                member_id, escalation_id, member.status,
                            )
                        case MutationResult(outcome='not_in_root'):
                            archived = self.get(member_id)
                            if archived is None:
                                logger.warning(
                                    'park cascade: member %s of L2 %s not found — skipping',
                                    member_id, escalation_id,
                                )
                            else:
                                logger.debug(
                                    'park cascade: member %s of L2 %s already %s — skipping',
                                    member_id, escalation_id, archived.status,
                                )
                        case MutationResult(outcome='unparseable'):
                            logger.warning(
                                'park cascade: member %s of L2 %s is unparseable — skipping',
                                member_id, escalation_id,
                            )
                        case _:
                            logger.warning(
                                'park cascade: member %s of L2 %s answered %s — skipping',
                                member_id, escalation_id, held.outcome,
                            )
                except Exception as e:
                    logger.warning(
                        'park cascade: error processing member %s of L2 %s: %s',
                        member_id, escalation_id, e,
                    )

        return esc

    def mark_held_by_parent(self, member_id: str, parent_id: str) -> MutationResult:
        """Persist that pending *member_id* is held by parked L2 *parent_id*; a parent already named is kept."""
        return self._mutate_pending(member_id, _set_cascade_parent_if_unset(parent_id))

    def mark_closed_by_cascade(self, member_id: str, parent_id: str) -> MutationResult:
        """Persist that terminal *member_id* was closed by *parent_id*'s cascade; a parent already named is kept."""
        return self._mutate_terminal(member_id, _set_cascade_parent_if_unset(parent_id))

    def mark_filing_site(self, esc_id: str, site: FilingSite) -> MutationResult:
        """Persist pending *esc_id*'s filing *site*; a site already named is kept."""
        return self._mutate_pending(esc_id, _set_filing_site_if_unset(site))

    def submit_resolved(
        self,
        escalation: Escalation,
        resolution: str,
        *,
        resolved_by: str | None = None,
        resolution_class: str | None = None,
    ) -> Escalation:
        """Atomically write *escalation* directly in resolved state.

        Unlike the two-call ``submit()`` + ``resolve()`` pattern, this helper
        performs a single file write (no transient pending intermediate) and
        fires only the resolve callback — never the notify callback.  This
        eliminates the spurious "pending escalation" wake that the two-call
        path emits before the resolve callback fires.

        ``resolution_class`` mirrors ``resolve()``'s Seam-1 stamp (see its
        docstring): an optional explicit ``'benign' | 'actionable'`` value,
        validated against ``RESOLUTION_CLASSES`` before *escalation* is
        mutated at all — an invalid value raises ``ValueError`` naming the
        legal values and leaves the passed-in object untouched (INV-1).  When
        ``None``, the stamp defaults per *resolved_by* via
        ``amendments.py::stamped_resolution_class``, the stamp site ``resolve()``,
        ``submit_resolved`` and ``_capture_late_resolution`` share (INV-5).
        An unregistered ``escalation.category`` likewise raises
        ``UnregisteredEscalationCategory`` before any mutation (see
        ``escalation.categories``), and so does a ``note_to_file`` flag whose
        stamped class is not ``NOTE_TO_FILE_CLASS``, or that class without the
        flag, as ``ValueError`` naming both values.

        Contract:
        - Mutates *escalation* in-place (status/resolution/resolved_at/resolved_by)
          **before** the disk write.  If the write raises (e.g. ENOSPC), the in-memory
          object is already in resolved state — callers must not reuse it after catching
          the exception.  Treat the input as consumed on call.
        - Writes the resolved JSON durably to ``queue_dir/{id}.json`` through
          the same creator write as ``submit()`` (``_write_created``).
        - Best-effort archives via ``os.replace`` into the dated archive subdir
          (same two-step design as ``resolve()``): if the archive move fails,
          the resolved file stays in ``queue_dir`` where ``get()`` can find it.
        - Fires the resolve callback once (if set); never the notify callback.
        - Returns *escalation* (non-Optional — disk failures raise, no None case).
        """
        require_registered_category(escalation.category)
        if resolution_class is not None and resolution_class not in RESOLUTION_CLASSES:
            raise ValueError(
                f'invalid resolution_class {resolution_class!r}; '
                f'expected one of {sorted(RESOLUTION_CLASSES)} or None'
            )
        stamped_class = stamped_resolution_class(escalation, resolution_class, resolved_by)

        # Step 1: mutate in memory
        escalation.status = EscalationStatus.RESOLVED
        escalation.resolution = resolution
        escalation.resolved_at = datetime.now(UTC).isoformat()
        if resolved_by is not None:
            escalation.resolved_by = resolved_by
        escalation.resolution_class = stamped_class

        # Step 2: durable write + best-effort archive under the per-id lock.
        # The resolve callback fires OUTSIDE the lock.
        self._write_created(escalation)

        # Step 4: log
        logger.info(
            'Escalation submit_resolved: %s [%s]: %s',
            escalation.id, escalation.severity, resolution[:100],
        )

        # Step 5: fire resolve callback only — never notify callback
        self._deliver_resolution(escalation)

        return escalation

    def find_pending_l2_by_root_cause(self, root_cause: str) -> str | None:
        """Return the id of the oldest pending L2 escalation whose root_cause matches.

        Matching is on the CANONICAL FORM, not the raw string (task 3998).  Two
        promotes describing one cause but spelled differently — differing only in
        case, in whitespace runs or in punctuation — used to mint two L2s for one
        incident; they now fold into the first.

        THE CALLER CONTRACT WIDENED WITH THAT CHANGE, and a RESOLVE-by-key caller
        must account for it.  This used to answer "the pending L2 filed under
        EXACTLY this key"; it now answers "the OLDEST pending L2 whose key is
        CANONICALLY EQUAL to this one" — which is what the fold path wants, but is
        strictly weaker than identity.  The one resolve-by-root-cause site in the
        repo, ``orchestrator.harness.Harness._resolve_watcher_outage_l2``, feeds
        the returned id straight into ``resolve(..., 'watcher recovered')``, so a
        pending L2 filed under a case- or trailing-punctuation variant of
        ``watcher_supervisor_down`` (``WATCHER_SUPERVISOR_DOWN``,
        ``watcher_supervisor_down.``) would be auto-resolved by a supervisor that
        never filed it.  Unrealised today — that constant has a single spelling in
        the repo and the live corpus holds no variant of it, and the plausible
        hyphenated re-spelling ``watcher-supervisor-down`` does NOT fold anyway
        (``_`` is a word character and survives, ``-`` becomes a separator, so the
        two canonicalise apart) — but the widening is real.  A caller that wants
        IDENTITY rather than a fold must re-check ``esc.root_cause`` against its
        own key on the returned record; this function deliberately grows no
        exact-match mode, because one matcher with one policy is the whole point
        (INV-5).

        Algorithm:
        1. Canonicalise *root_cause* via
           :func:`escalation.canonical.canonical_root_cause` — THE single
           canonicalisation site, shared with dedupe's two normalisation
           consumers.  Return None immediately when the CANONICAL form is empty
           (the falsy-key guard — mirrors ``dedupe.find_dedupe_parent``'s
           convention).  Note this is stricter than ``.strip()``: an
           all-punctuation key like ``'::'`` survives stripping but canonicalises
           to nothing, and such a key can never identify a cluster.
        2. Iterate ``self.get_pending()``, filtering to ``level == 2`` and
           ``canonical_root_cause(esc.root_cause) == candidate``.  BOTH SIDES are
           canonicalised at compare time; the record's own ``root_cause`` is
           stored and displayed VERBATIM and is never overwritten with the
           canonical form — an L2's framing is human-facing and immutable, and a
           persisted derived value could silently desynchronise from the function
           that derives it.
        3. Among matches, return the id of the entry with the OLDEST timestamp
           (ISO 8601 string comparison; malformed timestamps fall back to
           ``datetime.min`` so they sort first — never silently lost).

        PUNCTUATION IS A SEPARATOR, NOT DELETED (``a.b`` -> ``a b``): root_cause
        keys are delimiter-dense identity strings — 69% of the distinct live keys
        carry a digit adjacent to a separator (task ids, SHA prefixes, dates) —
        so deleting the separator would glue ``risk:3184`` onto ``risk:318:4``
        and silently merge two distinct incidents into one L2.  The full
        measurement and the asymmetric-cost argument are in
        :mod:`escalation.canonical`'s docstring.

        Cost: O(N) over pending escalations, where N is the current queue depth.
        Acceptable at current escalation rates; mirrors the existing
        ``find_dedupe_parent`` O(N) pattern in dedupe.py.
        """
        candidate = canonical_root_cause(root_cause)
        if not candidate:
            return None

        oldest_id: str | None = None
        oldest_ts: datetime = datetime.max.replace(tzinfo=UTC)

        for esc in self.get_pending():
            if esc.level != 2:
                continue
            if canonical_root_cause(esc.root_cause) != candidate:
                continue
            # Parse timestamp; fall back to datetime.min on bad input so malformed
            # entries are treated as oldest (never silently dropped). Emits a WARNING
            # (loud-over-silent) via parse_timestamp_or_warn when the timestamp is bad.
            ts, _ = parse_timestamp_or_warn(
                esc.timestamp,
                context='queue.find_pending_l2_by_root_cause',
            )
            if ts < oldest_ts:
                oldest_ts = ts
                oldest_id = esc.id

        return oldest_id

    def add_members_to_l2(
        self, escalation_id: str, new_member_ids: list[str],
        *, severity_floor: str | None = None,
        root_cause: str = '', evidence: str = '', options: list[str] | None = None,
        summary: str = '', agent_role: str = '',
        outcome: AmendmentOutcome | None = None,
        resolved_via: CallerChannel | None = None,
    ) -> Escalation | None:
        """Fold *new_member_ids* and any incoming framing into a pending L2 record.

        One locked read-modify-write (:meth:`_mutate_pending`), so concurrent
        folds from several processes preserve the union and every change below
        lands in a single write.  A closed L2, archived or still in the root, is
        refused rather than re-opened.

        - ``members``: set-union.  *new_member_ids* is deduplicated in
          first-seen order; each new id is stamped in ``member_folded_at`` with
          the write time, and an id already present keeps its stamp.
        - ``severity``: raised to *severity_floor* through ``max_severity``,
          never lowered; with no floor it is untouched.
        - Framing: the record's own ``root_cause`` / ``summary`` / ``detail`` /
          ``options`` / ``timestamp`` are never overwritten.  Non-empty
          incoming *root_cause* / *evidence* (stored as ``detail``) /
          *options* / *summary* become one
          :class:`~escalation.models.Amendment` through
          ``escalation/src/escalation/amendments.py::append_amendment_capped``,
          which elides each field, caps the list at ``MAX_AMENDMENTS``
          (oldest shed, each drop counted) and skips framing identical to what
          the record already says.
        - ``root_cause_variants``: each distinct stripped pre-canonical
          *root_cause* spelling, the record's own seeded first, oldest-shed at
          ``_MAX_ROOT_CAUSE_VARIANTS`` with each drop counted in
          ``root_cause_variants_truncated``.
        - ``updated_at`` is bumped when a member, a severity rise, an amendment
          or a variant is recorded, and only then: the watcher re-assesses on
          ``updated_at > triaged_at``.
        - ``resolved_via`` (S2 PRD ε, C6): the promoting caller's channel,
          stamped beside ``updated_at`` when not ``None``, on the write path
          only, so a fold that records nothing writes nothing.

        *outcome*, when given, is filled on every return path with what this
        call did to ``amendments`` and ``root_cause_variants``
        (:class:`AmendmentOutcome`), computed inside the lock.

        Returns the updated record, the unchanged record when there is nothing
        to apply, or None when no pending record is in the queue root.
        """
        # Defaults FIRST: the two early returns below leave them as-is, so the
        # caller's dict is complete no matter which path this call takes.
        if outcome is not None:
            outcome['recorded'] = False
            outcome['dropped'] = 0
            outcome['variant_added'] = False
            outcome['variants'] = 0
        folded: _MemberFold | None = None

        def apply(esc: Escalation) -> bool:
            nonlocal folded
            incoming_framing = has_framing(
                root_cause=root_cause, summary=summary, evidence=evidence,
                options=options,
            )
            if not new_member_ids and severity_floor is None and not incoming_framing:
                return False

            existing = set(esc.members)
            appended = [m for m in dict.fromkeys(new_member_ids) if m not in existing]

            # Upward-only: max_severity can only return the higher-ranked of
            # the two, so a floor at or below the current severity is inert by
            # construction.  An unrecognised floor falls to rank 0 there (with
            # a WARNING) and likewise leaves the record alone.
            new_severity = (
                max_severity(esc.severity, severity_floor)
                if severity_floor is not None
                else esc.severity
            )
            severity_changed = new_severity != esc.severity

            # Track the DISTINCT pre-canonical root_cause spellings this cluster
            # has been addressed by (task 3998).  Canonicalising the match makes
            # more promotes fold BY DESIGN, so the failure it introduces is
            # OVER-folding — distinct causes silently merged under one canonical
            # key — and this list is that failure's only observable signature.
            # Written in the SAME critical section and folded into the SAME
            # single write as the member append and the amendment: no second
            # write path, no new durability story, and cross-process
            # union-preservation is inherited from the lock rather than
            # re-established.
            variant_added = False
            # STRIPPED, exactly as
            # `escalation/src/escalation/amendments.py::_framing_view` compares
            # root_cause and as the create path stores it: a key differing only
            # in surrounding whitespace was folded by the lookup even BEFORE
            # canonicalisation,
            # so it is not a distinct SPELLING and carries no over-fold
            # information.  Recording it would also contradict the pinned
            # contract that such a fold is a no-op (no spurious `updated_at`
            # bump, hence no spurious re-assess trigger).
            incoming_variant = root_cause.strip()
            if incoming_variant:
                # Seed the record's OWN spelling first, so the count reflects
                # every spelling the cluster has EVER been addressed by rather
                # than only the post-mint ones.
                if not esc.root_cause_variants and esc.root_cause.strip():
                    seeded, _ = elide(esc.root_cause.strip(), MAX_AMENDMENT_LINE_CHARS)
                    esc.root_cause_variants.append(seeded)
                # Elide through the SAME helper as amendment fields, so an
                # over-long spelling is capped with the in-band marker rather
                # than silently truncated — and so the comparison below is
                # against the STORED form, exactly as
                # `escalation/src/escalation/amendments.py::_is_repeat_framing` does.
                incoming, _ = elide(incoming_variant, MAX_AMENDMENT_LINE_CHARS)
                if incoming not in esc.root_cause_variants:
                    esc.root_cause_variants.append(incoming)
                    variant_added = True
                    if len(esc.root_cause_variants) > _MAX_ROOT_CAUSE_VARIANTS:
                        shed = len(esc.root_cause_variants) - _MAX_ROOT_CAUSE_VARIANTS
                        del esc.root_cause_variants[:shed]
                        esc.root_cause_variants_truncated += shed
                        logger.warning(
                            'add_members_to_l2: %s shed %d oldest root_cause '
                            'variant(s) at the _MAX_ROOT_CAUSE_VARIANTS=%d cap '
                            '(running total truncated=%d); the TRUE distinct '
                            'count is still len(variants)+truncated=%d',
                            escalation_id, shed, _MAX_ROOT_CAUSE_VARIANTS,
                            esc.root_cause_variants_truncated,
                            len(esc.root_cause_variants)
                            + esc.root_cause_variants_truncated,
                        )

            # Preserve the incoming framing rather than discarding it, inside
            # the SAME critical section as the member append, so it lands in
            # the same single write.
            amendment_recorded, dropped_entries = append_amendment_capped(
                esc, root_cause=root_cause, summary=summary, evidence=evidence,
                options=options, agent_role=agent_role,
                caller='add_members_to_l2',
            )

            # Reported from INSIDE the lock, so it describes THIS call's write
            # and cannot be invalidated by a concurrent fold.
            if outcome is not None:
                outcome['recorded'] = amendment_recorded
                outcome['dropped'] = dropped_entries
                outcome['variant_added'] = variant_added
                # The TRUE distinct total, not the list length: past the cap the
                # list stops growing, and reporting its length would make the
                # over-fold signal plateau exactly when it matters most.
                outcome['variants'] = (
                    len(esc.root_cause_variants) + esc.root_cause_variants_truncated
                )

            # A new variant is a real content change, so it joins the existing
            # write condition rather than getting a write of its own — a fold
            # that ONLY re-spells the cause must still be durable.
            if not (appended or severity_changed or amendment_recorded or variant_added):
                return False
            now = datetime.now(UTC).isoformat()
            esc.members.extend(appended)
            for member_id in appended:
                esc.member_folded_at[member_id] = now
            esc.severity = new_severity
            # Bump the "changed since triaged" signal — a member append, a
            # severity promotion or a new framing amendment is exactly the
            # re-assess trigger the watcher's stamp-then-skip protocol keys
            # off (updated_at > triaged_at).
            esc.updated_at = now
            if resolved_via is not None:
                esc.resolved_via = resolved_via
            folded = _MemberFold(appended=len(appended), promoted=severity_changed)
            return True

        result = self._mutate_pending(escalation_id, apply)
        if result.outcome == 'mutated' and result.record is not None and folded is not None:
            esc = result.record
            logger.info(
                'add_members_to_l2: added %d new member(s) to %s '
                '(total=%d, severity=%s%s, amendments=%d)',
                folded.appended, escalation_id, len(esc.members), esc.severity,
                ' [promoted]' if folded.promoted else '', len(esc.amendments),
            )
        if result.outcome in ('mutated', 'unchanged'):
            return result.record
        return None

    def stamp_triage(
        self, escalation_id: str, *, triaged_by: str | None = None, triage_note: str = '',
    ) -> Escalation | None:
        """Stamp a triage-ack ANNOTATION on a pending escalation.

        This is deliberately NOT a resolution — it records that a watcher
        assessed the item (so future rotations can skip re-deriving its
        disposition) without changing ``status``, ``level``, or archiving it.
        A {0,1}-level-capped connection that is forbidden to resolve a pending
        L2 can still stamp triage on it (see server.stamp_triage — ungated).

        A pending-tier mutation (:meth:`_mutate_pending`): annotating a closed
        decision is meaningless, so a closed record is refused, never
        resurrected.

        Sets ``triaged_at`` (now, UTC ISO). ``triaged_by`` is overwritten only
        when not ``None``, and ``triage_note`` is overwritten only when
        non-empty — a ``None``/omitted arg leaves the existing value of each
        field untouched. This symmetry is deliberate: a bare re-stamp (no new
        ``triaged_by``/``triage_note`` supplied) is a harmless freshness bump
        that refreshes ``triaged_at`` without silently wiping a
        previously-recorded predicate/probe. Does NOT touch ``updated_at``:
        an annotation must not masquerade as a content change.  The mutations
        that DO bump ``updated_at`` — and therefore DO re-trigger the watcher's
        "changed since I triaged it" re-assess rule — are, exhaustively:
        ``add_members_to_l2`` (a real member append, severity promotion or
        recorded amendment; guarded, since a true no-op must not bump),
        ``amend`` (a recorded explicit amendment; guarded the same way),
        ``attach_dedupe_child`` (a dedupe fold; unconditional, since every
        successful call appends a child and increments ``dedupe_count``) and
        ``release_merge_halt`` (a first release stamp; a repeat is a no-op).

        Returns the updated ``Escalation``, or ``None`` when *escalation_id*
        is not found in the queue root, fails to parse, or is not pending
        (archived/resolved/dismissed).
        """
        def stamp(esc: Escalation) -> bool:
            esc.triaged_at = datetime.now(UTC).isoformat()
            if triaged_by is not None:
                esc.triaged_by = triaged_by
            if triage_note:
                esc.triage_note = triage_note
            return True

        result = self._mutate_pending(escalation_id, stamp)
        if result.outcome != 'mutated':
            return None
        logger.info('stamp_triage: stamped triage ack on %s', escalation_id)
        return result.record

    def refresh_pending(
        self, escalation_id: str, *, level: int, summary: str, detail: str,
        fields: frozenset[str] = REFRESH_FIELDS,
    ) -> Escalation | None:
        """Refresh a pending record in place and count the repeat; ``None`` when there is none to refresh.

        Rewrites the :data:`REFRESH_FIELDS` named in *fields* (all four by
        default): ``summary``, ``detail``, ``timestamp`` (now, UTC) and
        ``dedupe_count`` (plus one).  A name outside :data:`REFRESH_FIELDS`
        raises ``ValueError`` naming it.  Keeps every other field, including ``id``,
        ``filing_claimant_run_id`` and ``updated_at``: a refresh is not one of
        the ``updated_at`` writers :meth:`stamp_triage` enumerates.

        A pending-tier mutation (:meth:`_mutate_pending`), so a record closed
        meanwhile is never resurrected and concurrent refreshes each count.
        Returns ``None`` when the record is absent, not pending, or no longer
        at *level*.

        The write is durable, and notify fires outside the lock, both as in
        :meth:`submit`.
        """
        unknown = sorted(fields - REFRESH_FIELDS)
        if unknown:
            raise ValueError(
                f'refresh_pending: unknown refresh field(s) {unknown}; '
                f'expected a subset of {sorted(REFRESH_FIELDS)}'
            )

        def refresh(esc: Escalation) -> bool:
            if esc.level != level:
                return False
            if 'summary' in fields:
                esc.summary = summary
            if 'detail' in fields:
                esc.detail = detail
            if 'timestamp' in fields:
                esc.timestamp = datetime.now(UTC).isoformat()
            if 'dedupe_count' in fields:
                esc.dedupe_count += 1
            return True

        result = self._mutate_pending(escalation_id, refresh, durable=True)
        esc = result.record
        if result.outcome != 'mutated' or esc is None:
            return None
        logger.info(
            'refresh_pending: refreshed %s (dedupe_count=%d)', escalation_id, esc.dedupe_count,
        )
        self._deliver(self._notify_subscription, esc, record_id=esc.id)
        return esc

    def claim_policy_class(
        self, escalation_id: str, *, policy_class: str, claimed_by: str,
        refuse: Callable[[Escalation], R | None],
    ) -> ClaimResult[R]:
        """Stamp a policy-class claim on a pending escalation (task 8422).

        One of the two writers of ``policy_class`` / ``claimed_at`` /
        ``claimed_by``: this method sets them, and :meth:`release_policy_class`
        clears them. A pending-tier mutation (:meth:`_mutate_pending`), like
        :meth:`stamp_triage`, and it leaves ``updated_at`` alone because a
        claim is not a content change.

        *refuse* is evaluated on the record as read under the lock, so a
        check on the existing claim cannot race another claim. A non-``None``
        return is handed back as the refusal and nothing is written. This
        method owns ``claimed_at``'s clock, as :meth:`stamp_triage` owns
        ``triaged_at``'s.
        """
        refusal: R | None = None

        def claim(esc: Escalation) -> bool:
            nonlocal refusal
            refusal = refuse(esc)
            if refusal is not None:
                return False
            esc.policy_class = policy_class
            esc.claimed_at = datetime.now(UTC).isoformat()
            esc.claimed_by = claimed_by
            return True

        result = self._mutate_pending(escalation_id, claim)
        if refusal is not None:
            return ClaimResult(record=None, refusal=refusal)
        if result.outcome != 'mutated':
            return ClaimResult(record=None, refusal=None)
        logger.info(
            'claim_policy_class: %s claimed %s as %s', claimed_by, escalation_id, policy_class,
        )
        return ClaimResult(record=result.record, refusal=None)

    def release_policy_class(
        self, escalation_id: str, *, refuse: Callable[[Escalation], R | None],
    ) -> ClaimResult[R]:
        """Clear the policy-class claim on a pending escalation (task 8477).

        Sets ``policy_class``, ``claimed_at`` and ``claimed_by`` back to ``None``,
        so the record is claimable again. A pending-tier mutation
        (:meth:`_mutate_pending`) in :meth:`claim_policy_class`'s shape: *refuse*
        is evaluated on the record as read under the lock, a non-``None`` return
        is handed back as the refusal with nothing written, and ``updated_at`` is
        left alone, as a claim leaves it.
        """
        refusal: R | None = None

        def release(esc: Escalation) -> bool:
            nonlocal refusal
            refusal = refuse(esc)
            if refusal is not None:
                return False
            esc.policy_class = None
            esc.claimed_at = None
            esc.claimed_by = None
            return True

        result = self._mutate_pending(escalation_id, release)
        if refusal is not None:
            return ClaimResult(record=None, refusal=refusal)
        if result.outcome != 'mutated':
            return ClaimResult(record=None, refusal=None)
        logger.info('release_policy_class: released the claim on %s', escalation_id)
        return ClaimResult(record=result.record, refusal=None)

    def release_merge_halt(self, escalation_id: str, *, note: str) -> Escalation | None:
        """Record that a pending merge-halt record stopped owning the queue halt (task 3876).

        The sole writer of ``halt_released_at`` / ``halt_release_note``. It bumps
        ``updated_at``: the record no longer halts the merge queue, a substantive
        change the watcher's "changed since I triaged it" rule must see.

        A pending-tier mutation (:meth:`_mutate_pending`), so a closed record
        is refused rather than resurrected. Idempotent: a released record
        is returned unchanged, keeping its first stamp. ``None`` when there is no
        pending record to release.
        """
        def release(esc: Escalation) -> bool:
            if esc.halt_released_at is not None:
                return False
            now = datetime.now(UTC).isoformat()
            esc.halt_released_at = now
            esc.updated_at = now
            esc.halt_release_note = note
            return True

        result = self._mutate_pending(escalation_id, release)
        if result.outcome == 'mutated':
            logger.info('release_merge_halt: released the merge halt owned by %s', escalation_id)
        if result.outcome in ('mutated', 'unchanged'):
            return result.record
        return None

    def amend(
        self, escalation_id: str, *, root_cause: str = '', summary: str = '',
        detail: str = '', options: list[str] | None = None, agent_role: str = '',
        repeat_scope: RepeatScope = RepeatScope.RECORD_POSITION,
    ) -> AmendResult:
        """Append one framing :class:`~escalation.models.Amendment` to a pending record.

        The explicit counterpart of the framing a ``promote_to_l2`` fold carries
        in: a ruling made elsewhere can be written onto the record it rules on
        WITHOUT a fold's side effects.  APPEND-ONLY through
        :func:`append_amendment_capped`, so the per-field elision, repeat
        suppression and
        ``escalation/src/escalation/amendments.py::MAX_AMENDMENTS`` oldest-shed
        policy are exactly the fold's.  *detail* lands under the amendment's
        ``detail`` key.

        It NEVER writes ``status``, ``severity``, ``level``, ``members``,
        ``resolution`` / ``resolved_at`` / ``resolved_by`` /
        ``resolution_action``, the triage quad, the record's own framing, or
        ``root_cause_variants`` (an explicit amend is not a fold, so it must
        not feed the over-fold signal).  There is NO severity floor, and it is
        category-agnostic.

        PENDING-ONLY, parked records included: a pending-tier mutation
        (:meth:`_mutate_pending`), so an archived record is ``not_found`` and is
        never resurrected.

        An ``updated_at`` writer (see ``stamp_triage``'s enumeration), guarded:
        only a RECORDED amendment bumps it and rewrites the file.  A repeat of
        what the record already says and an all-empty framing write nothing.

        *repeat_scope* is passed to :func:`append_amendment_capped` and decides
        what counts as already said.  The default is the record's last
        position.  A periodic writer re-stating one fact each pass passes
        ``RepeatScope.ROLE_LATEST``, so its unchanged statement stays a repeat
        whatever other roles amended in between (task 3587).  The check runs
        here, under the per-id lock, against the freshly loaded record.

        The result is computed inside the mutation's lock.  See
        :class:`AmendResult`.
        """
        if not has_framing(
            root_cause=root_cause, summary=summary, evidence=detail, options=options,
        ):
            return {'status': 'no_framing', 'escalation': None, 'recorded': False, 'dropped': 0}
        shed = 0

        def append(esc: Escalation) -> bool:
            nonlocal shed
            recorded, dropped = append_amendment_capped(
                esc, root_cause=root_cause, summary=summary, evidence=detail,
                options=options, agent_role=agent_role, caller='amend',
                repeat_scope=repeat_scope,
            )
            if not recorded:
                return False
            shed = dropped
            esc.updated_at = datetime.now(UTC).isoformat()
            return True

        result = self._mutate_pending(escalation_id, append)
        esc = result.record
        if esc is None:
            # Absent, unparseable, or closed and archived: never read.
            return {'status': 'not_found', 'escalation': None, 'recorded': False, 'dropped': 0}
        if result.outcome == 'not_pending':
            return {'status': 'not_pending', 'escalation': esc, 'recorded': False, 'dropped': 0}
        if result.outcome == 'unchanged':
            # Framing already passed has_framing above, so nothing recorded
            # can only mean the record already says it.
            return {'status': 'repeat_framing', 'escalation': esc, 'recorded': False, 'dropped': 0}
        logger.info(
            'amend: %s recorded an amendment by %r (amendments=%d, shed=%d)',
            escalation_id, agent_role, len(esc.amendments), shed,
        )
        return {'status': 'amended', 'escalation': esc, 'recorded': True, 'dropped': shed}

    def declare_pin(
        self, escalation_id: str, *, declared_by: list[str], reason: str = '',
    ) -> Escalation | None:
        """Declare that something outside the escalation store RELIES on this
        record staying OPEN (task 4377).

        NOT a triage-class annotation, despite the shared shape.  ``stamp_triage``
        records that a watcher looked at a record; this CHANGES WHAT A RESOLVER
        MAY DO to it — ``escalation/server.py::resolve_issue`` refuses every
        non-``park`` action on a marked record (via
        ``escalation/declared_pins.py::blocking_pin_declarations``) unless the
        caller names its id in ``acknowledge_declared_pins``.  That is why a
        no-op stamp here returns ``None`` rather than quietly succeeding: a
        declarer who believes a record is protected when it is not is exactly
        the failure this marker exists to close.

        *declared_by* names WHAT relies on the record — a deviation notice, an
        operator gate (``'task-3546-second-deviation-notice'``) — NOT who
        stamped it.  Entries go through
        ``escalation/declared_pins.py::normalise_declarers`` (stripped, blanks
        dropped, de-duplicated order-preservingly) — THE one normalisation, so
        this writer and the read-side predicate cannot drift — and are then
        filtered against the entries already on the record before being
        APPENDED in declaration order.  When nothing
        survives that normalisation (empty, all-blank, or wholly redundant)
        this returns ``None`` and writes nothing — including when *reason* was
        supplied, since a reason with no new declarer changes no protection.

        *reason* is the free-text why, overwritten only when NON-EMPTY — the
        asymmetric-overwrite contract ``stamp_triage`` establishes for
        ``triage_note``, so appending a second declarer with no new prose does
        not silently wipe the recorded rationale.

        A pending-tier mutation (:meth:`_mutate_pending`): declaring a
        dependency on an already-closed record is meaningless, so a closed
        record is refused, never resurrected.

        Does NOT touch ``status``, ``level``, ``triaged_at`` or ``updated_at``
        — it is not among the ``updated_at`` writers ``stamp_triage``'s
        docstring enumerates, so that signal keeps meaning "the record's
        content changed"; the protection here is the loud refusal at resolve
        time, not a freshness bump (see the task's design decision).

        Returns the updated ``Escalation``, or ``None`` when *escalation_id* is
        not found in the queue root, fails to parse, is not pending, or when
        *declared_by* normalises to nothing new.
        """
        added: list[str] = []

        def declare(esc: Escalation) -> bool:
            nonlocal added
            existing = list(esc.pin_declared_by)
            # Shared normalisation (strip / drop blanks / order-preserving
            # de-dup), then the write-side-only step: drop entries the record
            # already carries, so a re-declaration never duplicates one.
            added = [
                declarer for declarer in normalise_declarers(declared_by)
                if declarer not in existing
            ]
            if not added:
                return False
            esc.pin_declared_by = existing + added
            if reason:
                esc.pin_declared_reason = reason
            return True

        result = self._mutate_pending(escalation_id, declare)
        esc = result.record
        if result.outcome != 'mutated' or esc is None:
            return None
        logger.info(
            'declare_pin: %s is now declared load-bearing by %s (reason=%r)',
            escalation_id, ', '.join(added), esc.pin_declared_reason,
        )
        return esc

    def record_unidentified_act(
        self, escalation_id: str, *, tool: str, action: str | None, level: int | None,
    ) -> MutationResult:
        """Append one :class:`~escalation.models.UnidentifiedAct` to the record, stamped now.

        The sole writer of ``Escalation.unidentified_acts``, which is
        append-only: nothing rewrites or trims it. It works on an open or a
        closed record, because a close archives the record before its act is
        noted. It touches no other field, ``updated_at`` included, and fires no
        callback. The answer is ``mutated`` when the act was written, else
        ``not_found`` or ``unparseable``.
        """
        def append(esc: Escalation) -> bool:
            esc.unidentified_acts.append({
                'tool': tool, 'action': action, 'level': level,
                'at': datetime.now(UTC).isoformat(),
            })
            return True

        result = self._mutate_pending(escalation_id, append)
        if result.outcome in ('not_pending', 'not_in_root'):
            return self._mutate_terminal(escalation_id, append)
        return result

    def attach_dedupe_child(
        self, parent_id: str, child_id: str, *, child_severity: str = 'info',
    ) -> Escalation | None:
        """Append *child_id* to the pending parent's dedupe_children list.

        A pending-tier mutation (:meth:`_mutate_pending`): all four changes —
        ``dedupe_count``, ``dedupe_children``, ``severity`` and ``updated_at`` —
        land in one locked read-modify-write, so concurrent attaches from
        several processes lose no child, revert no count and undo no severity
        promotion.  A resolved or dismissed parent, archived or still in the
        root, is not eligible and returns ``None`` without any mutation.

        On a successful attach:
        - ``parent.dedupe_children`` gains *child_id* (appended), and is capped
          at ``_MAX_DEDUPE_CHILDREN`` entries: past the cap the OLDEST NON-HEAD
          ids are shed (the first ``_MAX_DEDUPE_CHILDREN_HEAD`` are always
          retained), each drop counted in ``parent.dedupe_children_truncated``
          so the TRUE provenance total stays readable from the record.
        - ``parent.dedupe_count`` is incremented by 1.
        - ``parent.severity`` is promoted via
          ``max_severity(parent.severity, child_severity)``; never demoted.
        - ``parent.updated_at`` is stamped — the watcher's "changed since I
          triaged it" signal.  A fold raises the recurrence count and can
          promote severity, so a folded parent that still read
          ``updated_at is None`` would make an L1/L2 rotation applying the
          "newer than triaged_at" re-verify rule trust a stale triage note and
          skip a record that has materially changed.
        - The updated parent is written back to disk in one atomic
          tmp+rename.
        - The updated ``Escalation`` object is returned.

        Returns ``None`` when there is no pending parent in the queue root
        (unknown id, unparseable, or already resolved / dismissed).

        **Recon reuse contract (A7a/A7b):**  ``dedupe.submit_or_dedupe`` calls
        this function for *both* infra and recon dedup.  Two invariants hold:

        1. ``dedupe_count`` doubles as the recon *recurrence count* — each
           successful fold into a recon parent increments it by 1, so the
           steward can read ``dedupe_count`` as "this finding recurred N times".

        2. ``parent.dedupe_fingerprint`` is **preserved** across each
           write — this function does not touch it.  The
           invariant is that ``submit_or_dedupe`` can match successive folds
           to the same canonical parent by fingerprint without the parent ever
           losing its fingerprint identity after the first write.

        3. ``dedupe_count`` is NEVER capped, trimmed or reset.  It is the
           recurrence SIGNAL; ``dedupe_children`` is PROVENANCE, and only the
           latter is bounded (``_MAX_DEDUPE_CHILDREN``).  The cap separates the
           two deliberately — a drain that sorts the longest-rotting gates by
           ``dedupe_count``, and ``sweep._pick_richer`` which ranks on it, must
           not be silently blunted by a provenance bound.
        """
        def fold(parent: Escalation) -> bool:
            parent.dedupe_children.append(child_id)
            # Incremented BEFORE the trim below purely so the shed WARNING can
            # report THIS attach's count: a message whose job is to assert
            # "dedupe_count is unaffected" must not quote a value one behind.
            parent.dedupe_count += 1
            # Enforce the cap in the SAME critical section, so the trim lands in
            # the same single write as the append and there is no durable
            # window in which an over-cap list exists.  HEAD-PRESERVING: the
            # first _MAX_DEDUPE_CHILDREN_HEAD ids established the fold and are
            # the only record of where this parent came from, so unlike
            # `amendments` this list is NOT shed purely oldest-first.  In steady
            # state `shed == 1`, so the del is O(cap) with no whole-list reslice.
            if len(parent.dedupe_children) > _MAX_DEDUPE_CHILDREN:
                shed = len(parent.dedupe_children) - _MAX_DEDUPE_CHILDREN
                del parent.dedupe_children[
                    _MAX_DEDUPE_CHILDREN_HEAD:_MAX_DEDUPE_CHILDREN_HEAD + shed
                ]
                parent.dedupe_children_truncated += shed
                logger.warning(
                    'attach_dedupe_child: %s shed %d oldest non-head child id(s) '
                    'at the _MAX_DEDUPE_CHILDREN=%d cap (running total '
                    'truncated=%d); the TRUE provenance total is still '
                    'len(children)+truncated=%d, and dedupe_count=%d is '
                    'unaffected',
                    parent_id, shed, _MAX_DEDUPE_CHILDREN,
                    parent.dedupe_children_truncated,
                    len(parent.dedupe_children) + parent.dedupe_children_truncated,
                    parent.dedupe_count,
                )
            parent.severity = max_severity(parent.severity, child_severity)
            # Bump the "changed since triaged" signal — a fold is a substantive
            # change (recurrence count up, possible severity promotion), which is
            # exactly the re-assess trigger the watcher's stamp-then-skip
            # protocol keys off (updated_at > triaged_at).
            # UNCONDITIONAL, unlike add_members_to_l2's guarded bump: that
            # function CAN be a genuine no-op (re-appending an already-present
            # member id), this one cannot — every successful call appends a child
            # and increments the count.  A "did anything change?" guard here could
            # only ever evaluate true, while implying to a reader that a silent
            # no-op path exists.
            parent.updated_at = datetime.now(UTC).isoformat()
            return True

        result = self._mutate_pending(parent_id, fold)
        parent = result.record
        if result.outcome != 'mutated' or parent is None:
            return None
        logger.info(
            f'Dedupe: folded {child_id} into parent {parent_id} '
            f'(dedupe_count={parent.dedupe_count}, severity={parent.severity})'
        )
        return parent

    def patch_resolution_metadata(
        self,
        escalation_id: str,
        *,
        resolved_by: str | None = None,
        resolution_turns: int | None = None,
        append_to_resolution: str | None = None,
    ) -> Escalation | None:
        """Patch resolution fields on an already-closed escalation.

        ``append_to_resolution`` appends a note to the resolution text after a
        blank line.  It is append-only, and idempotent on the EXACT note text:
        when that text already occurs anywhere in the resolution (a substring
        test), nothing is appended or written.  A note that differs in any
        character, for example one carrying a different pause reason, is a
        new note and is appended.

        Updates the existing file in place wherever it lives (root or archive); never
        resurrects an archived file into the queue root.  The tmp file used for the
        atomic write is created in the target file's parent directory, so the rename
        stays within the same filesystem subtree.

        Multi-date duplicates: when multiple archive copies exist for the same id, only
        the newest copy (newest parent directory name in YYYY-MM-DD lexicographic order)
        is patched; staler copies remain untouched.  Callers should clean up duplicate
        archive copies independently.

        Returns None when the escalation is missing OR still pending — caller must have
        already resolved/dismissed it.

        Returns the updated Escalation on success, or the unmodified Escalation when
        there is nothing to patch (every argument None, or the note already present).

        A terminal-tier mutation (:meth:`_mutate_terminal`): one locked
        read-modify-write of the FULL record, so an interleave with any other
        mutator cannot drop either side's change.  Pinned by
        ``tests/test_queue.py::TestPatchResolutionMetadataLock``.
        """
        def patch(esc: Escalation) -> bool:
            note_needed = (
                append_to_resolution is not None
                and append_to_resolution not in (esc.resolution or '')
            )
            if resolved_by is None and resolution_turns is None and not note_needed:
                return False
            if resolved_by is not None:
                esc.resolved_by = resolved_by
            if resolution_turns is not None:
                esc.resolution_turns = resolution_turns
            if note_needed:
                esc.resolution = (
                    f'{esc.resolution}\n\n{append_to_resolution}'
                    if esc.resolution else append_to_resolution
                )
            return True

        result = self._mutate_terminal(escalation_id, patch)
        if result.outcome in ('mutated', 'unchanged'):
            return result.record
        return None

    def note_suppressed_refile(self, escalation_id: str) -> Escalation | None:
        """Record that this record's resolution absorbed one identical refile.

        The INV-4 storm counter for the auto-dismiss path (task 4499).  When
        ``find_terminal_by_citation`` matches, the refile is dropped without a
        record being filed — so without this bump the suppression would be
        LOG-ONLY, and "this adjudication has silently absorbed 900 refiles"
        would be unobservable from the record itself (INV-2
        ``structured-facts-at-failure``).  ``refiles_suppressed`` plays the
        same role for suppression that ``dedupe_count`` plays for the fold
        path: a durable, bounded recurrence signal on the surviving record.

        Deliberately UNTHRESHOLDED — it never escalates at a count.  Escalating
        on repeated suppression would file the very escalation the suppression
        exists to stop, recreating the close-then-refile storm one level up.
        INV-4's applicable house pattern here is the storm COUNTER, not a
        threshold escalation.

        WHO HEARS ABOUT IT — INV-4's other half, answered by name rather than
        left for the next reader to hunt for (amendment pass, task 4499).  The
        counter is readable from the ``get_escalation(escalation_id)`` MCP tool,
        which returns ``Escalation.to_dict()`` — a bare ``asdict``, so both
        ``refiles_suppressed`` and ``citation_sha`` are on that response with no
        whitelist to widen (verified end-to-end, not assumed).  It is
        deliberately NOT on the compact LIST rows: ``_COMPACT_ESCALATION_FIELDS``
        is an exact-key-tested whitelist for triage drains, and a field that is
        non-zero only on already-adjudicated records has no business inflating
        every pending row.

        DISCOVERY is a separate surface from access: the counter accrues only
        on RESOLVED/DISMISSED records, which no triage surface lists.  The
        suppression WARNING in ``file_unattributed_landing_escalation`` names
        the id on every suppression; the listing of every record with a
        non-zero counter is
        ``escalation/src/escalation/refile_absorption.py::absorbing_resolutions``,
        run as the named operator query in OPERATIONS.md §"Which resolutions
        are absorbing refiles?".

        A terminal-tier mutation (:meth:`_mutate_terminal`), patched in place
        wherever the record lives, root or archive.  The lock matters more here
        than for ``patch_resolution_metadata``: a lost INCREMENT is invisible in
        the final value, so a concurrent same-id bump from another process
        would leave the counter under-reporting forever, under exactly the load
        that makes a storm likely.

        Returns None (writing nothing) when the record is missing, unparseable,
        or still pending — a pending record has absorbed nothing, since it is
        its own open-L1 veto that suppresses the refile.
        """
        def bump(esc: Escalation) -> bool:
            esc.refiles_suppressed += 1
            return True

        result = self._mutate_terminal(escalation_id, bump)
        esc = result.record
        if result.outcome != 'mutated' or esc is None:
            return None
        logger.info(
            f'Escalation {escalation_id} has now absorbed '
            f'{esc.refiles_suppressed} identical refile(s)'
        )
        return esc

    def _mutate(
        self, escalation_id: str, mutate: Callable[[Escalation], bool], *,
        tier: Literal['pending', 'terminal'], archive_after: bool, durable: bool,
    ) -> MutationResult:
        """THE single-record read-modify-write: lock, locate, parse, gate, mutate, write.

        Under ``escalation_id_lock``, in order:

        1. Find the file. The pending tier looks in the queue root only, and a
           root miss is ``not_in_root``. The terminal tier locates root then
           archive (``_locate_path``), and nowhere is ``not_found``.
        2. Read and parse (``_parse_record``) → ``unparseable`` on failure. A
           file gone by the read (archived or pruned under another process) is
           the tier's miss outcome again.
        3. Tier gate: the pending tier needs ``status == 'pending'``, the
           terminal tier anything else; a refusal carries the parsed record.
        4. ``mutate(record)``; False → ``unchanged``, nothing written.
        5. Write in place at the located path. With *archive_after*, then move
           the record into the archive and ensure its task's landing index has
           a line for it (``_index_record``); a mutate that left it pending raises
           ``ValueError`` before the write (as does a missing ``resolved_at``),
           since an archived pending record would vanish from the root scan.

        Exceptions from *mutate* or the write propagate. Callbacks, cascades
        and logging that read the result belong after this returns, outside
        the lock.

        Why the pending tier never locates into the archive: a pending record
        lives only in the root, so the archive cannot change its answer, and
        ``_locate_path`` on a root miss can rglob the whole archive while this
        lock is held. Two pending-tier callers fold into a parent found moments
        earlier (``add_members_to_l2`` from ``escalation/server.py::create_server``'s
        async ``promote_to_l2``, and ``attach_dedupe_child`` from
        ``escalation/dedupe.py::attach_to_parent``, which
        ``escalation/filing.py::EscalationFiler`` calls off the loop), and their
        parent being resolved in the find→write window is exactly the case they
        guard. A
        caller that wants the archived record asks for it after this returns:
        ``park`` through ``get()``, ``resolve`` through its terminal-tier capture.

        Not every holder of ``escalation_id_lock`` comes through here. Callers
        outside this class take it and write on their own: the relocation
        passes in ``escalation/src/escalation/sweep.py``,
        ``fused-memory/src/fused_memory/recon_state/backlog_policy.py::BacklogPolicy._merge_onto_persisted``
        and ``fused-memory/scripts/backfill_gate_backlog_summaries.py``.
        """
        root = self.queue_dir / f'{escalation_id}.json'
        miss: MutationOutcome = 'not_in_root' if tier == 'pending' else 'not_found'
        with escalation_id_lock(self.queue_dir, escalation_id):
            if tier == 'pending':
                path: Path | None = root if root.exists() else None
            else:
                path = self._locate_path(escalation_id)
            if path is None:
                return MutationResult(miss, None)
            try:
                text = path.read_text()
            except FileNotFoundError:
                return MutationResult(miss, None)
            esc = _parse_record(escalation_id, text)
            if esc is None:
                return MutationResult('unparseable', None)
            if (esc.status == 'pending') != (tier == 'pending'):
                return MutationResult('not_pending' if tier == 'pending' else 'not_terminal', esc)
            if not mutate(esc):
                return MutationResult('unchanged', esc)
            resolved_at = esc.resolved_at
            if archive_after and (esc.status == 'pending' or resolved_at is None):
                raise ValueError(
                    f'refusing to archive {escalation_id}: the mutation left it '
                    f'{str(esc.status)!r} with resolved_at={resolved_at!r}, and an '
                    'archived open record leaves the root scan'
                )
            self._atomic_write_path(path, esc.to_json(), durable=durable)
            if archive_after and resolved_at is not None:
                self._archive_resolved(escalation_id, resolved_at)
                # A record filed by an index-unaware writer has no line yet, and
                # the archive tier finds a record only through its line.
                self._index_record(esc, ensure=True)
        return MutationResult('mutated', esc)

    def _mutate_pending(
        self, escalation_id: str, mutate: Callable[[Escalation], bool], *,
        archive_after: bool = False, durable: bool = False,
    ) -> MutationResult:
        """Mutate a PENDING record in the queue root; see :meth:`_mutate`.

        *mutate* returns whether it changed the record; only a change is
        written. *archive_after* moves the written record into the archive and
        requires the mutate to have closed it. *durable* fsyncs the write.
        """
        return self._mutate(
            escalation_id, mutate, tier='pending', archive_after=archive_after, durable=durable,
        )

    def _mutate_terminal(
        self, escalation_id: str, mutate: Callable[[Escalation], bool],
    ) -> MutationResult:
        """Mutate a resolved or dismissed record in place, root or archive; see :meth:`_mutate`."""
        return self._mutate(
            escalation_id, mutate, tier='terminal', archive_after=False, durable=False,
        )

    def _atomic_write(self, escalation_id: str, json_text: str, *, durable: bool = False) -> None:
        """Write *json_text* atomically to ``queue_dir/{escalation_id}.json``.

        Thin wrapper around ``_atomic_write_path`` that constructs the target
        path from *escalation_id* and ``queue_dir``.  Always writes to the queue
        root — not the archive.

        *durable*, when True, is forwarded to ``_atomic_write_path``'s existing
        fsync branch (temp-file fd before rename, containing-directory fd
        after) — the same durability guarantee ``_write_seq_counter`` already
        uses. Defaults to False so existing callers are byte-identical.

        Callers: _write_created() (durable=True).
        """
        self._atomic_write_path(self.queue_dir / f'{escalation_id}.json', json_text, durable=durable)

    def _atomic_write_path(self, path: Path, json_text: str, *, durable: bool = False) -> None:
        """Write *json_text* atomically to *path*.

        Uses the tmp+rename pattern: the tmp file is created in ``path.parent``
        (not hard-coded to ``queue_dir``) so that the ``os.rename`` stays within
        the same directory — required for archive targets where *path* lives in
        a dated subdir.  On failure the tmp file is cleaned up and the exception
        propagates unchanged.

        When *durable* is True, the tmp file is fsync'd before the rename and
        the containing directory is fsync'd after the rename — for callers
        (e.g. ``_write_seq_counter``) that must survive a crash immediately
        after this call returns.  Plain tmp+rename alone only guarantees the
        rename is atomic, not that it is durable yet.

        Callers: _atomic_write() (root targets), _mutate() (root or archive
        targets), _write_seq_counter() (durable=True).
        """
        fd, tmp_path_str = tempfile.mkstemp(
            suffix='.tmp', prefix=path.stem, dir=str(path.parent)
        )
        try:
            with os.fdopen(fd, 'w') as f:
                f.write(json_text)
                if durable:
                    f.flush()
                    durable_fsync(f.fileno())
            os.rename(tmp_path_str, str(path))
        except Exception:
            with contextlib.suppress(OSError):
                os.unlink(tmp_path_str)
            raise
        if durable:
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            try:
                durable_fsync(dir_fd)
            finally:
                os.close(dir_fd)

    def _write_created(self, escalation: Escalation) -> None:
        """Write a NEW record durably to the queue root; archive it when it is born closed.

        The one write path of the creators, :meth:`submit` and
        :meth:`submit_resolved`.  Takes ``escalation_id_lock`` so a concurrent
        same-id mutation cannot interleave with the write.  A new record is a
        durable fact whether it is born pending or resolved, so the write is
        fsync'd either way.
        """
        with escalation_id_lock(self.queue_dir, escalation.id):
            self._atomic_write(escalation.id, escalation.to_json(), durable=True)
            self._index_record(escalation, ensure=False)
            if escalation.status != 'pending' and escalation.resolved_at is not None:
                self._archive_resolved(escalation.id, escalation.resolved_at)

    def _index_record(self, escalation: Escalation, *, ensure: bool) -> None:
        """Append *escalation*'s landing-index line; with *ensure*, only when its id has none.

        Called under the record's lock, after the record is durable.  A failed
        append is a WARNING, never a raise: the record is already written, the
        root glob still finds it while pending, and the startup sweep's pass 0
        indexes it.  A record with no task_id is never indexed, nor is one a
        line cannot hold (a field not of its declared type), which is a WARNING.
        """
        try:
            entry = IndexEntry.of(escalation)
        except ValueError as exc:
            logger.warning(
                'Escalation %s cannot be indexed in the landing index: %s; '
                'its archived copy is not read by task', escalation.id, exc,
            )
            return
        if entry is None:
            return
        try:
            if ensure and any(e.id == entry.id for e in self._landing_index.read(entry.task_id).entries):
                return
            self._landing_index.append_entry(entry)
        except OSError as exc:
            logger.warning(
                'Failed to index escalation %s (task %r) in the landing index: %s; '
                "indexed by the next startup sweep's pass 0", entry.id, entry.task_id, exc,
            )

    def _archive_resolved(self, escalation_id: str, resolved_at: str) -> None:
        """Best-effort move ``queue_dir/{escalation_id}.json`` into the dated archive subdir.

        Two-step design (write-to-root then os.replace to archive) is intentional:
        if the archive move fails, the resolved file remains in ``queue_dir`` so
        ``get()`` can still return it — no data is lost.  Failure logs a warning
        but does not abort the resolution.

        Callers: _mutate() (resolve's archive_after) and _write_created().

        This is also the checkpoint that clears ``_archive_negative_cache``
        (see ``_cache_archive_negative``): a self-archival is a natural
        "state changed" signal for this instance, so it's used to bound how
        long a negative-cached id (re-probed absent earlier) can keep
        masking an id that some OTHER instance archived in the meantime.
        """
        path = self.queue_dir / f'{escalation_id}.json'
        try:
            archive_dir = escalation_layout.archive_dir_for_date(self.queue_dir, resolved_at)
            archive_dir.mkdir(parents=True, exist_ok=True)
            os.replace(str(path), str(archive_dir / f'{escalation_id}.json'))
            # Incrementally update the listing cache so get() finds the newly-archived
            # id without a full rescan.  Only update if the cache has already been built.
            if self._archive_listing is not None:
                self._archive_listing.setdefault(archive_dir.name, set()).add(escalation_id)
            # Clear the negative-result cache wholesale — see docstring above.
            self._archive_negative_cache.clear()
        except OSError as exc:
            logger.warning(
                f'Failed to archive escalation {escalation_id}: {exc}; '
                'file remains in queue_dir'
            )

    def dismiss_all_pending(
        self,
        resolution: str,
        *,
        strand_age_secs: float | None = None,
        now: datetime | None = None,
        keep: Callable[[Escalation], bool] | None = None,
    ) -> int:
        """Dismiss all pending L0 escalations with the given resolution message.

        Level-1 escalations are PRESERVED — they represent steward→human work
        that must survive orchestrator restart and require human attention.
        Only level-0 (agent→steward) escalations are dismissed.

        Every dismissed record's resolution gains a structured
        ``[pending_secs=<n> severity=<s>]`` suffix recording how long it had
        been waiting when the sweep closed it (task 3172).  Before this, one
        fixed string was written to every record, so a level-0 that had been
        pending 20h58m with a workflow parked on it (esc-5189-7) and one
        pending ~90s (esc-5685-1) were indistinguishable afterwards.

        ``strand_age_secs``: opt-in threshold, in seconds.  A level-0 that had
        been pending at least this long is stamped
        ``resolution_class='stale-strand'`` — a distinct, non-benign class
        (models.RESOLUTION_CLASSES) that keeps the strand auditable.  Records
        below the threshold are left unstamped, so
        ``default_resolution_class_for_resolver('auto-dismissed')`` keeps
        stamping them ``'benign'`` exactly as before.  When *None* (the
        default) NO record is stamped ``'stale-strand'``, making the
        classification behaviour identical to the pre-3172 sweep for any
        caller that does not opt in; only the age suffix is new.

        ``now``: injectable clock for tests.  Read ONCE and hoisted out of the
        loop, mirroring ``Harness._reap_orphan_l0_escalations``, so every
        record in one sweep is aged against the same instant.

        ``keep``: an optional predicate over each pending level-0 record; a
        record it returns True for is neither dismissed nor counted.  The
        startup amnesty passes it so the info-L0 router's held or unrouted
        notes survive for the orphan reaper
        (plans/info-l0-disposition-router-prd.md boundary #16).

        Returns the exact number of records THIS call dismissed: a record is
        counted only when resolve()'s ``ResolveOutcome`` reports it applied.
        Other processes, among them fused-memory's middlewares and
        reconciliation, routinely write this queue directory, so a record one
        of them resolves between get_pending() and resolve() is an
        already-terminal no-op here and is not counted.  The stale-strand tally
        in the INFO line is counted the same way.  The count does not
        distinguish the three per-record outcomes — age-annotated,
        strand-stamped, or ``pending_secs=unknown`` for a record whose
        timestamp would not parse; a caller that needs that detail reads the
        resolved records themselves.
        """
        pending = self.get_pending()
        now = now or datetime.now(UTC)
        count = 0
        strands = 0
        for esc in (e for e in pending if e.level == 0 and not (keep and keep(e))):
            try:
                # fallback=datetime.max: an unparseable timestamp sorts as
                # NEWEST, never as infinitely stale (the dedupe.py sentinel
                # rationale).  A corrupt record must not be promoted to
                # 'stale-strand' by the sentinel alone.  parse_timestamp_or_warn
                # stamps a naive timestamp UTC and logs a WARNING naming this
                # escalation on failure — loud, not a silent skip.
                parsed, ok = parse_timestamp_or_warn(
                    esc.timestamp,
                    fallback=datetime.max.replace(tzinfo=UTC),
                    context=f'dismiss_all_pending:{esc.id}',
                )
                # An unknowable age claims no age and is never a strand; the
                # record is still dismissed — clearing stale L0s at startup
                # stays correct regardless of one bad timestamp.
                if ok:
                    age_secs = (now - parsed.astimezone(UTC)).total_seconds()
                    is_strand = strand_age_secs is not None and age_secs >= strand_age_secs
                    per_record = (
                        f'{resolution} [pending_secs={age_secs:.0f} severity={esc.severity}]'
                    )
                else:
                    is_strand = False
                    per_record = f'{resolution} [pending_secs=unknown severity={esc.severity}]'
                outcome = blank_resolve_outcome()
                self.resolve(
                    esc.id,
                    per_record,
                    dismiss=True,
                    resolved_by='auto-dismissed',
                    resolution_class='stale-strand' if is_strand else None,
                    outcome=outcome,
                )
                if outcome['applied']:
                    count += 1
                    strands += int(is_strand)
            except Exception as e:
                logger.warning(f'Failed to dismiss escalation {esc.id}: {e}')
        if count:
            logger.info(
                f'Dismissed {count} stale L0 escalation(s) '
                f'({strands} stale-strand): {resolution[:100]}'
            )
        return count

    def _write_seq_counter(self, path: Path, value: int) -> None:
        """Durably persist *value* as the counter contents at *path*.

        Delegates to ``_atomic_write_path(durable=True)`` — the counter must
        survive a crash immediately after this call returns (PRD C9:
        "fsync-incremented").
        """
        self._atomic_write_path(path, str(value), durable=True)

    def _recover_seq_from_disk(self, key: str) -> int:
        """Highest sequence on disk under id-namespace *key* (see ``make_id``), or 0.

        Run only when ``make_id`` finds the counter absent or unparseable, so
        the counter stays the sole source of the next sequence in steady state;
        a brand-new key's first mint takes this path once.

        Scans the queue root plus a FRESH targeted archive rglob for
        ``esc-{key}-*.json``.  Not the memoised archive listing: a stale memo
        would under-report the maximum and mint a colliding id.  The ``.json``
        suffix excludes the ``.seq`` counter, the ``.json.lock`` sidecars and
        the ``.tmp`` staging files.  Extraction is prefix-anchored on the known
        key, so key ``'1-2'`` ignores ``esc-1-2-3-9.json``, and the maximum is
        numeric, never lexicographic.

        Observes submitted records only: an id minted but not yet submitted
        when the counter was lost can still be re-minted.
        """
        prefix = f'esc-{key}-'
        pattern = f'{prefix}*.json'
        highest = 0
        for path in itertools.chain(
            self.queue_dir.glob(pattern), self._iter_archive_paths(pattern),
        ):
            stem = path.stem
            if not stem.startswith(prefix):
                continue
            try:
                seq = int(stem[len(prefix):])
            except ValueError:
                # A sibling key the glob over-matched (e.g. esc-1-2-3-9
                # while recovering '1-2'), or a non-numeric suffix.
                continue
            highest = max(highest, seq)
        return highest

    def make_id(self, key: str) -> str:
        """Mint the next escalation id, ``esc-{key}-{n}``, from a durable per-key counter.

        *key* is an id-namespace key, not a task_id: it names the counter
        ``esc-{key}.seq`` and the id stem, and need not equal the record's
        stored ``task_id`` (several production minters diverge deliberately).
        Nothing may derive a task_id from a filename or an escalation id, so
        ``get_by_task`` filters on the stored field over an unscoped glob
        (pinned by
        ``tests/test_queue.py::TestGetByTaskFindsRecordsWhoseStemDoesNotEncodeTaskId``).

        The counter file holds the last-issued sequence as integer text:

        - present and parseable: authoritative, with no disk scan;
        - unparseable: reconciled by ``_recover_seq_from_disk``, logged at ERROR;
        - absent: reconciled the same way, silent when nothing is found (a new
          key) and logged at ERROR when records under the key already exist;
        - ``OSError`` reading an existing file: propagates, because a
          momentarily unreadable counter is not evidence of loss.

        A reconciled id is ``max(observed) + 1``, so it never collides with a
        root or archived record.  The read, the increment and the durable write
        (``_write_seq_counter``) happen under
        ``escalation_id_lock(queue_dir, f'esc-{key}.seq')``, so concurrent
        processes minting under one key never observe the same value.
        """
        counter_id = f'esc-{key}{SEQ_COUNTER_SUFFIX}'
        counter_path = self.queue_dir / counter_id
        with escalation_id_lock(self.queue_dir, counter_id):
            current = 0
            if counter_path.exists():
                try:
                    current = int(counter_path.read_text().strip())
                except ValueError as e:
                    current = self._recover_seq_from_disk(key)
                    logger.error(
                        f'make_id: could not parse counter file {counter_path}: {e}; '
                        f'reconciled it from a one-shot bounded root+archive scan for '
                        f'id-namespace key {key!r} (highest observed sequence {current}) '
                        f'and resuming at {current + 1}, so no already-recorded id is '
                        'reused (an id minted but never submitted is not observable '
                        'on disk and is not covered)'
                    )
            else:
                current = self._recover_seq_from_disk(key)
                if current > 0:
                    logger.error(
                        f'make_id: counter file {counter_path} is absent but '
                        f'escalations under id-namespace key {key!r} already exist on '
                        f'disk (highest observed sequence {current}); reconciled the '
                        f'counter from a one-shot bounded root+archive scan and '
                        f'resuming at {current + 1} rather than re-minting from 1, '
                        'so no already-recorded id is reused (an id minted but '
                        'never submitted is not observable on disk and is not '
                        'covered)'
                    )
            nxt = current + 1
            self._write_seq_counter(counter_path, nxt)
            return f'esc-{key}-{nxt}'


def observed_submit_response(
    queue: EscalationQueue,
    esc_id: str,
    *,
    fallback_level: int | None = None,
) -> dict[str, Any]:
    """Shape a post-write response from OBSERVED state, never from write intent.

    Task 3236.  The submit paths used to return a hardcoded
    ``{'id': ..., 'status': 'queued'}`` with no re-read, so a filing that a
    concurrent resolver/sweep had already dismissed in the same instant was
    still reported to its filer as 'queued'.  The filer then had no way to
    learn its escalation had been swallowed.

    Task 5368 AMENDS that fix.  3236 left the two degraded branches — a re-read
    that returns ``None``, and one that raises — returning the historical
    ``'queued'`` shape, byte-identical to the branch that had actually
    confirmed the record on disk.  That reintroduced 3236's own failure one
    case over: a filer whose write never landed was told it had.  This function
    now NEVER reports write intent as observed state on any branch.

    Re-reads the persisted record and returns:
    - still pending → ``{'id', 'status': 'queued', 'level'}`` (as before, plus
      the persisted level so a caller that asked for ``level=1`` can confirm
      it landed).  ``'queued'`` means, and only means, that the re-read found
      the record pending on disk;
    - re-read unavailable → ``{'id', 'status': 'accepted_unpersisted',
      'persist_check', 'level'}``.  The write was accepted but its durability
      is UNCONFIRMED, so nothing is guaranteed for L1 or L2 to drain and the
      caller must keep driving the blocked task rather than standing down;
    - anything else → the auto-resolved shape ``escalate_blocker``'s docstring
      already promises, ``{'id', 'status', 'resolution', 'resolved_by',
      'level'}``, carrying the record's REAL values.

    ``persist_check`` discriminates the two causes, which are materially
    different for an operator debugging the outage: ``'absent'`` means nothing
    for that id is on disk — ``queue.get`` exhausted the queue root, the
    archive, a targeted archive re-probe AND the TOCTOU re-locate retry, and a
    path re-probe agrees; ``'unreadable'`` means a read was attempted and
    yielded no record, so the record's state is unknown rather than known to be
    missing.  ``get`` answers ``None`` for BOTH — a file it cannot parse is a
    ``None`` too — which is why the ``None`` branch re-probes instead of
    assuming absence (``_classify_failed_reread``).  It is a structured field
    rather than two statuses because the distinction does not change what the
    caller should do.

    STILL FAIL-OPEN, in the sense that matters: a bookkeeping read never raises
    at the ladder's front door and never costs the caller its escalation id.
    What it no longer does is launder an unconfirmed write into a confirmation.

    ``fallback_level`` is the level the CALLER wrote (i.e. ``esc.level``).  It
    is echoed on the two unpersisted branches so ``level`` is present on EVERY
    response this function can return: the ``level`` echo is documented as the
    way a caller confirms its requested level landed, and a caller written to
    that contract must not hit a ``KeyError`` in exactly the degraded case
    these branches exist to survive.  It is a fallback, never an override — when
    the re-read succeeds, the PERSISTED level is reported even if it differs
    from what the caller asked for (born-at-L2 severity legitimately overrides
    a requested level=1).

    Lives in ``queue`` rather than ``dedupe`` because it re-reads a persisted
    record and shapes a response — it has nothing to do with fold logic.  Its
    typed core is :func:`observe_persisted`, which
    ``escalation/filing.py::EscalationFiler`` also reads, so a write that does
    NOT route through dedupe (a born-at-L2 filing) is observed the same way.

    COST NOTE: this adds one ``queue.get()`` per successful submit.  For a
    just-written record that is a cheap queue-root hit, but ``get()`` falls
    through to ``_locate_path``'s archive listing when the record is absent
    from the root — i.e. an O(archive) scan is possible on the submit path in
    exactly the resolve+archive race this targets.  Acceptable at current
    volumes; if it ever shows up in a storm profile (e.g. a 30-task infra
    fan-out), read ``queue_dir/{id}.json`` directly — but note that a bare
    root read cannot tell an archived record from an absent one, so it would
    report ``'accepted_unpersisted'`` for a record that legitimately landed and
    was archived between submit and re-read.
    """
    observed = observe_persisted(queue, esc_id)
    if isinstance(observed, UnconfirmedPersist):
        return unpersisted_response(esc_id, fallback_level, observed.persist_check)
    if observed.status == 'pending':
        return queued_response(esc_id, observed.level)
    return closed_at_filing_response(
        esc_id, observed.status, observed.resolution, observed.resolved_by, observed.level,
    )


# The post-write response shapes.  Each has this one home: the dict paths here
# and ``escalation/filing.py``'s outcome ``tool_response()`` methods both call
# them, so the MCP door and the residual dict-returning filers cannot drift.


def queued_response(esc_id: str, level: int) -> dict[str, Any]:
    """The response for a record the re-read found pending."""
    return {'id': esc_id, 'status': 'queued', 'level': level}


def closed_at_filing_response(
    esc_id: str, status: str, resolution: str | None, resolved_by: str | None, level: int,
) -> dict[str, Any]:
    """The response for a record already closed when the filing returned (auto-resolved, contained, raced)."""
    return {
        'id': esc_id,
        'status': status,
        'resolution': resolution,
        'resolved_by': resolved_by,
        'level': level,
    }


@dataclass(frozen=True)
class UnconfirmedPersist:
    """A post-write re-read that could not confirm the record: *persist_check* is a ``models.PERSIST_CHECKS`` verdict."""

    persist_check: str


def observe_persisted(queue: EscalationQueue, esc_id: str) -> Escalation | UnconfirmedPersist:
    """Re-read *esc_id* after a write: the persisted record, or why its persistence is unconfirmed.

    The typed core of :func:`observed_submit_response`, which projects it to
    the tool-response dict; ``escalation/filing.py::EscalationFiler`` maps it
    to its outcomes.  Never raises: a failed read is
    ``UnconfirmedPersist('unreadable')``, a ``None`` read is classified
    absent or unreadable by :func:`_classify_failed_reread`, each logged at
    ERROR.  A record already closed at filing time is returned and logged at
    WARNING.
    """
    try:
        persisted = queue.get(esc_id)
    except Exception as exc:
        logger.error(
            'Post-submit re-read of %s failed (%s); its persistence is '
            'UNCONFIRMED and it may never reach L1 or L2',
            esc_id, exc,
        )
        return UnconfirmedPersist(PERSIST_CHECK_UNREADABLE)
    if persisted is None:
        persist_check = _classify_failed_reread(queue, esc_id)
        if persist_check == PERSIST_CHECK_ABSENT:
            logger.error(
                'Post-submit re-read of %s found no record in the queue root or '
                'the archive; the filing did not persist and will never reach '
                'L1 or L2',
                esc_id,
            )
        else:
            logger.error(
                'Post-submit re-read of %s found a file on disk that yielded no '
                'record (a torn or corrupt write is the likely cause); its '
                'persistence is UNCONFIRMED and it may never reach L1 or L2',
                esc_id,
            )
        return UnconfirmedPersist(persist_check)
    if persisted.status != 'pending':
        logger.warning(
            'Escalation %s was already %s at filing time (resolved_by=%r); '
            'reporting observed state instead of queued',
            esc_id, persisted.status, persisted.resolved_by,
        )
    return persisted


def _classify_failed_reread(queue: EscalationQueue, esc_id: str) -> str:
    """Why a ``None`` re-read yielded nothing: absent, or present-but-unreadable.

    ``EscalationQueue.get`` answers ``None`` for two materially different
    reasons.  The record may be nowhere — queue root, archive, the targeted
    archive re-probe and the TOCTOU re-locate retry all missed.  Or a file for
    that id IS on disk and yields no record: ``get`` warns and returns ``None``
    when the JSON will not parse into an ``Escalation``, which is the torn or
    corrupt write — precisely the "accepted but not durable" failure this
    response exists to name.  Calling that ``'absent'`` would send an operator
    hunting for a file that is sitting right there, so the path is re-probed to
    tell the two apart.

    Cheap by construction: the ``_locate_path`` call ``get`` just made
    negative-caches a genuinely absent id, so this re-probe is a set hit rather
    than a second archive scan.

    Uses ``queue._locate_path`` because it is the one thing that answers "is
    anything on disk for this id" without re-reading the record.  That is an
    intra-module use of the class this module defines, not a reach into another
    module's internals.
    """
    try:
        located = queue._locate_path(esc_id)
    except Exception as exc:
        logger.warning(
            'Post-submit path re-probe of %s failed (%s); reporting its persist '
            'state as unknown rather than as a confirmed absence',
            esc_id, exc,
        )
        return PERSIST_CHECK_UNREADABLE
    return PERSIST_CHECK_ABSENT if located is None else PERSIST_CHECK_UNREADABLE


def unpersisted_response(
    esc_id: str,
    fallback_level: int | None,
    persist_check: str,
) -> dict[str, Any]:
    """The unconfirmed-persist response, carrying *fallback_level* when known.

    *persist_check* is one of ``models.PERSIST_CHECKS`` — see the
    ``persist_check`` paragraph in ``observed_submit_response``'s docstring for
    what each verdict claims.

    ``level`` is omitted only when the caller supplied no fallback — legacy
    callers that predate the echo contract — so the key is never fabricated.
    """
    response = {
        'id': esc_id,
        'status': STATUS_ACCEPTED_UNPERSISTED,
        'persist_check': persist_check,
    }
    if fallback_level is None:
        return response
    return {**response, 'level': fallback_level}
