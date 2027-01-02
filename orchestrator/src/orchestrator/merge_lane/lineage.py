"""Judge from recorded commits whether a base can still land (task 13293).

The rule plans/merge-lane-verify-base-class-2026-12-08.md §5 "The invariant
the lane lacks" asks for: a base can land only while no commit at or below it
is dead.  :class:`Lineage` is an immutable view built per call from what the
lane already records (the in-flight entries, the built items, main and the
INV-3 dead-base ledger); it keeps no state, persists nothing, runs no git and
never awaits.  The lineage shadow (merge_lane/lineage_shadow.py) compares it
with today's base rules; the lane itself does not read it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from shared.merge_evidence import Evidence

from orchestrator.merge_lane.contained_entries import LANDED_STATUSES, built_on_commits
from orchestrator.merge_lane.dead_base_ledger import DeadBaseLedger
from orchestrator.merge_lane.pipeline_items import (
    InflightEntry,
    PendingGate,
    RealMergeItem,
)
from orchestrator.merge_lane.remerge_base import (
    entry_bases,
    entry_commit,
    entry_successor_base,
    tree_contains,
)
from orchestrator.merge_lane.types import GroupMergeRequest, MergeOutcome, MergeRequest

__all__ = [
    'Death',
    'DeathCause',
    'Dependent',
    'Landability',
    'Lineage',
    'NotJudgedReason',
    'TipJudgement',
    'Verdict',
    'verify_running',
]


class DeathCause(StrEnum):
    """Why a commit can no longer land."""

    #: The INV-3 dead-base ledger holds it, or the lane is about to record it.
    LEDGER = 'ledger'
    #: The verify of the entry it stands for came back red (Evidence.RED), as every lane reader of red
    #: reads it; a trivial pass and a verify with no evidence (timed out, infra, skipped) kill nothing.
    RED = 'red'
    #: A reserved chain link at or below it in its tree was decided elsewhere.
    LINK_DECIDED = 'link_decided'
    #: The entry it belongs to was vacated, or its request resolved not-landed.
    OWNER_DECIDED = 'owner_decided'


class NotJudgedReason(StrEnum):
    """Why the lineage judge leaves a commit unjudged; gate 11058 owns these."""

    TRAIN = 'train'
    #: No longer produced (task 15766); kept so recorded rows still decode.
    DOCS_LANE = 'docs_lane'
    GATE_PARKED = 'gate_parked'


class Verdict(StrEnum):
    LANDABLE = 'landable'
    DEAD = 'dead'
    NOT_JUDGED = 'not_judged'


@dataclass(frozen=True)
class Death:
    """A commit recorded dead: its cause, the cause's detail, and a request.

    *request_id* is the decided link's request for LINK_DECIDED; for every
    other cause it is the request that owns the dead commit (which for RED and
    OWNER_DECIDED is also the request that decided it), None for a LEDGER
    death of a commit no entry or built item owns.
    """

    commit: str
    cause: DeathCause
    detail: str | None
    request_id: str | None


@dataclass(frozen=True)
class Landability:
    """Whether a commit can still land; *death* is the nearest dead commit at or below it."""

    verdict: Verdict
    death: Death | None = None
    not_judged: NotJudgedReason | None = None

    def __post_init__(self) -> None:
        values = f'verdict={self.verdict.value}, death={self.death!r}, not_judged={self.not_judged!r}'
        if (self.death is not None) != (self.verdict is Verdict.DEAD):
            raise ValueError(f'death: a death is set exactly on a dead verdict ({values})')
        if (self.not_judged is not None) != (self.verdict is Verdict.NOT_JUDGED):
            raise ValueError(f'not_judged: a reason is set exactly on a not_judged verdict ({values})')


_LANDABLE = Landability(Verdict.LANDABLE)


@dataclass(frozen=True)
class TipJudgement:
    """The newest landable successor base and the request that owns it; *not_judged* when an
    unjudged entry was met first, with that entry's successor base as *unjudged_base*.  All are
    None when the walk found nothing to stack on."""

    tip: str | None
    owner_request_id: str | None
    not_judged: NotJudgedReason | None
    unjudged_base: str | None = None


@dataclass(frozen=True)
class Dependent:
    """An entry or built item whose tree holds a commit, and whether its verify is running."""

    request_id: str
    task_id: str
    running: bool
    started_at: float | None


@dataclass(frozen=True)
class _Owner:
    """A lane request's commits in land order, the base they were built on, and its unjudged reason."""

    request_id: str
    base: str
    commits: tuple[str, ...]
    not_judged: NotJudgedReason | None


def _unique(commits: Iterable[str | None]) -> tuple[str, ...]:
    """*commits* stripped, blanks dropped, each kept at its first position."""
    stripped = (c.strip() for c in commits if c)
    return tuple(dict.fromkeys(c for c in stripped if c))


def _decision(future: asyncio.Future[MergeOutcome]) -> str | None:
    """How a request was decided: 'withdrawn', 'error' or its outcome status; None while undecided."""
    if not future.done():
        return None
    if future.cancelled():
        return 'withdrawn'
    if future.exception() is not None:
        return 'error'
    return future.result().status


def _not_judged(request: MergeRequest, gate: PendingGate | None) -> NotJudgedReason | None:
    if isinstance(request, GroupMergeRequest):
        return NotJudgedReason.TRAIN
    return NotJudgedReason.GATE_PARKED if gate is not None else None


def _entry_commits(entry: InflightEntry) -> tuple[str, ...]:
    """*entry*'s commits in land order: its tree's own members, else its own commit and chain."""
    tree = entry.tree
    if tree is not None:
        built = (m.merge_commit for m in tree.own_members)
    else:
        chain = entry.chain
        built = (entry_commit(entry), *(c for _, c in (chain.links if chain is not None else ())))
    return _unique((*built, entry_successor_base(entry)))


def _entry_owner(entry: InflightEntry) -> _Owner | None:
    item = entry.item
    commits = _entry_commits(entry)
    if not isinstance(item, RealMergeItem) or not commits:
        return None
    base = entry.tree.base_commit if entry.tree is not None else item.base_sha
    return _Owner(
        item.request.request_id, base.strip(), commits, _not_judged(item.request, entry.gate),
    )


def _item_owner(item: RealMergeItem) -> _Owner | None:
    commits = _unique((item.merge_result.merge_commit,))
    if not commits:
        return None
    return _Owner(item.request.request_id, item.base_sha.strip(), commits, _not_judged(item.request, None))


def _member_commits(entry: InflightEntry) -> dict[str, str]:
    """Each own member's merge commit by request id, from the tree, else the built chain."""
    if entry.tree is not None:
        return {m.request_id: m.merge_commit.strip() for m in entry.tree.own_members}
    chain = entry.chain
    if chain is None:
        return {}
    return {rid: commit.strip() for rid, (_, commit) in zip(chain.link_request_ids, chain.links, strict=False)}


def _link_death(entry: InflightEntry, commits: tuple[str, ...]) -> dict[str, Death]:
    """The commits from the earliest decided reserved link on, dead with that link's decision.

    A link that landed counts as landed elsewhere only while the owner's own
    request is undecided: a chain that landed lands its links after its owner.
    """
    plan = entry.chain_plan
    if plan is None:
        return {}
    owner_landed = _decision(entry.item.request.result) in LANDED_STATUSES
    members = _member_commits(entry)
    earliest: tuple[int, str, str] | None = None
    for link in plan.links:
        detail = _decision(link.result)
        if detail in LANDED_STATUSES:
            detail = None if owner_landed else 'landed_elsewhere'
        commit = members.get(link.request_id)
        if detail is None or commit not in commits:
            continue
        at = commits.index(commit)
        if earliest is None or at < earliest[0]:
            earliest = (at, detail, link.request_id)
    if earliest is None:
        return {}
    at, detail, request_id = earliest
    return {c: Death(c, DeathCause.LINK_DECIDED, detail, request_id) for c in commits[at:]}


def _owner_decided(request: MergeRequest, vacated: str | None) -> str | None:
    """Why the owner is decided: its vacated status, or a not-landed decision; None while it can land."""
    if vacated is not None:
        return vacated
    decided = _decision(request.result)
    return decided if decided is not None and decided not in LANDED_STATUSES else None


def _entry_deaths(entry: InflightEntry, commits: tuple[str, ...]) -> dict[str, Death]:
    """*entry*'s own deaths, red first, then a decided link, then a decided owner."""
    rid = entry.item.request.request_id
    deaths: dict[str, Death] = {}
    facts = entry.verdict_facts
    if facts is not None and facts.evidence is Evidence.RED:
        for commit in entry_bases(entry):
            deaths[commit] = Death(commit, DeathCause.RED, facts.evidence.value, rid)
    for commit, death in _link_death(entry, commits).items():
        deaths.setdefault(commit, death)
    vacated = entry.status.value.lower() if entry.vacated and entry.status is not None else None
    decided = _owner_decided(entry.item.request, vacated)
    if decided is not None:
        for commit in commits:
            deaths.setdefault(commit, Death(commit, DeathCause.OWNER_DECIDED, decided, rid))
    return deaths


def _item_deaths(item: RealMergeItem, commits: tuple[str, ...]) -> dict[str, Death]:
    decided = _owner_decided(item.request, None)
    if decided is None:
        return {}
    rid = item.request.request_id
    return {c: Death(c, DeathCause.OWNER_DECIDED, decided, rid) for c in commits}


class _Recorded:
    """The ledger and the pending dead set, read as LEDGER deaths."""

    def __init__(self, ledger: DeadBaseLedger, pending_dead: Collection[str]) -> None:
        self.ledger = ledger
        self.pending = frozenset(_unique(pending_dead))

    def death(self, commit: str, request_id: str | None) -> Death | None:
        if commit in self.ledger:
            killer = self.ledger.killer_of(commit)
            return Death(commit, DeathCause.LEDGER, None if killer is None else killer.site.value, request_id)
        if commit in self.pending:
            return Death(commit, DeathCause.LEDGER, 'pending', request_id)
        return None

    def commits(self) -> tuple[str, ...]:
        return _unique((*self.ledger, *sorted(self.pending)))


@dataclass(frozen=True)
class Lineage:
    """The lane's recorded commits, who owns each, what lies below each, and which are dead.

    Build it with :meth:`of`.  A commit that no entry or built item owns and
    nothing recorded dead counts as on main, as worker.py::_chain_dead_link
    treats an unrecorded base.
    """

    main_sha: str
    entries: tuple[InflightEntry, ...]
    built_items: tuple[RealMergeItem, ...]
    _owners: Mapping[str, _Owner]
    _below: Mapping[str, str]
    _deaths: Mapping[str, Death]

    @classmethod
    def of(
        cls,
        entries: Sequence[InflightEntry],
        built_items: Sequence[RealMergeItem],
        *,
        main_sha: str,
        ledger: DeadBaseLedger,
        pending_dead: Collection[str] = (),
    ) -> Lineage:
        recorded = _Recorded(ledger, pending_dead)
        owners: dict[str, _Owner] = {}
        below: dict[str, str] = {}
        deaths: dict[str, Death] = {}
        for owner, source in _owned_sources(entries, built_items):
            own = _index(owner, owners, below)
            deaths.update(_owned_deaths(recorded, owner, own, _source_deaths(source, owner.commits)))
        deaths.update(_unowned_deaths(recorded, owners))
        return cls(main_sha.strip(), tuple(entries), tuple(built_items), owners, below, deaths)

    def landable(self, commit: str) -> Landability:
        """Walk down the recorded base chain from *commit*: the nearest dead commit wins.

        A not-judged owner on the way makes the answer not judged unless a
        dead commit lies further down; main, or a commit no one owns, ends the
        walk.  A visited set ends a hand-built base cycle.
        """
        reason: NotJudgedReason | None = None
        seen: set[str] = set()
        current = commit.strip()
        while current and current != self.main_sha and current not in seen:
            seen.add(current)
            death = self._deaths.get(current)
            if death is not None:
                return Landability(Verdict.DEAD, death=death)
            owner = self._owners.get(current)
            if owner is None:
                break
            reason = reason or owner.not_judged
            current = self._below.get(current, '')
        if reason is not None:
            return Landability(Verdict.NOT_JUDGED, not_judged=reason)
        return _LANDABLE

    def live_tip(self) -> TipJudgement:
        """Walk the entries newest to oldest to the first landable successor base.

        A base equal to main ends the walk, as remerge_base.py::_newest_live_base does.
        """
        for entry in reversed(self.entries):
            base = entry_successor_base(entry)
            if base is None:
                continue
            if base.strip() == self.main_sha:
                break
            judged = self.landable(base)
            if judged.verdict is Verdict.NOT_JUDGED:
                return TipJudgement(None, None, judged.not_judged, base.strip())
            if judged.verdict is Verdict.LANDABLE:
                return TipJudgement(base.strip(), entry.item.request.request_id, None)
        return TipJudgement(None, None, None)

    def dependents(self, commit: str) -> tuple[Dependent, ...]:
        """The entries and built items, never *commit*'s owner, whose tree holds *commit*.

        A published root-resolved tree holds it as a built-on member
        (contained_entries.built_on_commits); otherwise the recorded base
        chain reaches it (remerge_base.tree_contains).
        """
        target = commit.strip()
        owner = self._owners.get(target)
        skip = owner.request_id if owner is not None else None
        found = [
            _entry_dependent(e) for e in self.entries
            if e.item.request.request_id != skip and self._entry_holds(e, target)
        ]
        found += [
            Dependent(i.request.request_id, i.request.task_id, running=False, started_at=None)
            for i in self.built_items
            if i.request.request_id != skip and tree_contains(i.base_sha, target, self.entries)
        ]
        return tuple(found)

    def _entry_holds(self, entry: InflightEntry, commit: str) -> bool:
        tree = entry.tree
        if tree is not None and tree.root_commit is not None:
            return commit in built_on_commits(tree)
        item = entry.item
        return isinstance(item, RealMergeItem) and tree_contains(item.base_sha, commit, self.entries)

    def deaths(self) -> dict[str, Death]:
        """Every commit recorded dead in its own right, by commit.

        An owner's commits come in its land order, so of one owner's deaths
        the last is its newest commit; off-lane recorded deaths come last.
        """
        return dict(self._deaths)


def _entry_dependent(entry: InflightEntry) -> Dependent:
    request = entry.item.request
    return Dependent(request.request_id, request.task_id, verify_running(entry), entry.started_at)


def verify_running(entry: InflightEntry) -> bool:
    """Whether *entry*'s verify, or its parked gate's re-verify, is still running."""
    task = entry.verify_task
    gate = entry.gate
    return (task is not None and not task.done()) or (gate is not None and not gate.task.done())


def _owned_sources(
    entries: Sequence[InflightEntry], built_items: Sequence[RealMergeItem],
) -> list[tuple[_Owner, InflightEntry | RealMergeItem]]:
    """Each entry and built item that owns a commit, with its owner, entries first."""
    sources: list[tuple[_Owner | None, InflightEntry | RealMergeItem]] = [
        *((_entry_owner(entry), entry) for entry in entries),
        *((_item_owner(item), item) for item in built_items),
    ]
    return [(owner, source) for owner, source in sources if owner is not None]


def _source_deaths(source: InflightEntry | RealMergeItem, commits: tuple[str, ...]) -> dict[str, Death]:
    if isinstance(source, InflightEntry):
        return _entry_deaths(source, commits)
    return _item_deaths(source, commits)


def _owned_deaths(
    recorded: _Recorded, owner: _Owner, own: tuple[str, ...], found: Mapping[str, Death],
) -> dict[str, Death]:
    """The deaths of *owner*'s *own* commits: a recorded one first, else one its own state decided."""
    deaths: dict[str, Death] = {}
    for commit in own:
        death = recorded.death(commit, owner.request_id) or found.get(commit)
        if death is not None:
            deaths[commit] = death
    return deaths


def _unowned_deaths(recorded: _Recorded, owners: Mapping[str, _Owner]) -> dict[str, Death]:
    """The recorded deaths of commits no entry or built item owns."""
    deaths: dict[str, Death] = {}
    for commit in recorded.commits():
        death = None if commit in owners else recorded.death(commit, None)
        if death is not None:
            deaths[commit] = death
    return deaths


def _index(owner: _Owner, owners: dict[str, _Owner], below: dict[str, str]) -> tuple[str, ...]:
    """Register *owner*'s commits not already owned, each standing on the one before; return them."""
    own = tuple(c for c in owner.commits if c not in owners)
    previous = owner.base
    for commit in owner.commits:
        if commit in own:
            owners[commit] = owner
            below[commit] = previous
        previous = commit
    return own
