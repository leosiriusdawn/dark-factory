"""Which declared claims the overtaken-claim adjudicator judges, and when.

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7, "Candidates".
A note that declares ``blocker`` or ``fix`` on a task makes a claim that may be
overtaken when the task finishes. A note that declares a file makes a claim
that may be overtaken when a commit on ``main`` changes that file. Code picks
the candidates; only the verdict comes from a model.

:class:`QdrantDeclaringNotesCensus` lists a project's declaring notes with one
direct scroll of its collection, as ``link_heal_store.QdrantLinkCensus`` does.
The due rules and the run cap are pure functions over values.

This is the bottom layer of the overtaken-claim modules and imports none of
them. It holds their shared vocabulary.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Protocol, TypeVar

from qdrant_client.models import Filter, IsEmptyCondition, PayloadField
from shared.memory_supersession import SUPERSEDED_BY_METADATA_KEY
from shared.task_statuses import TERMINAL

from fused_memory.maintenance.link_heal_store import (
    CREATED_AT_KEY,
    CensusFailed,
    PointScroller,
    parse_record_time,
)
from fused_memory.memory_metadata import FILE_LINKS_KEY, TASK_LINKS_KEY, declaration
from fused_memory.models.scope import Scope
from fused_memory.server.grouped_read import child_parent_id
from fused_memory.utils.referent_resolution import Declaration, Relation, qualified_referent

logger = logging.getLogger(__name__)

#: The ``source`` metadata value of every amendment the adjudicator writes.
SOURCE = 'overtaken_claims'
SOURCE_KEY = 'source'

#: The relations whose claim a finished task can overtake.
JUDGED_RELATIONS: frozenset[Relation] = frozenset({Relation.BLOCKER, Relation.FIX})


class ClaimKind(StrEnum):
    TASK_LINK = 'task_link'
    FILE_MARKER = 'file_marker'


class ClaimVerdict(StrEnum):
    """The judge's scale; this is its one home."""

    OVERTAKEN = 'overtaken'
    HOLDS = 'holds'
    UNCLEAR = 'unclear'


class UnlandedWrite(StrEnum):
    """What an ``overtaken`` verdict calls for when a writing run tried to write
    its amendment and none landed: write the same verdict again, or judge the
    claim again because what it was judged on moved."""

    RETRY = 'retry'
    REJUDGE = 'rejudge'


class WriteRetry(StrEnum):
    """What becomes of an ``overtaken`` verdict whose write is to be retried."""

    DUE = 'due'
    GIVEN_UP = 'given_up'


@dataclass(frozen=True)
class ClaimKey:
    """One judged claim: a note, a kind and its subject.

    The subject is the ``project:id`` task reference for a task link and the
    repo-relative path for a file marker.
    """

    project_id: str
    note_id: str
    kind: ClaimKind
    subject: str


@dataclass(frozen=True)
class PriorJudgment:
    """The newest verdict ledgered for a claim, and what was seen when it was given.

    *seen* is the task's finished status for a task link and the newest
    commit's sha for a file marker. *unlanded* is set only for an
    ``overtaken`` verdict whose amendment a writing run tried and did not
    land; *failed_writes* counts that verdict's failed write attempts.
    """

    verdict: ClaimVerdict
    seen: str
    judged_at: datetime
    unlanded: UnlandedWrite | None = None
    failed_writes: int = 0

    def __post_init__(self) -> None:
        if self.unlanded is not None and self.verdict is not ClaimVerdict.OVERTAKEN:
            raise ValueError(
                'only an overtaken verdict has an unlanded write; got '
                f'verdict={self.verdict!r} unlanded={self.unlanded!r}',
            )
        if self.failed_writes < 0:
            raise ValueError(f'a count of failed writes, got failed_writes={self.failed_writes!r}')


@dataclass(frozen=True)
class CommitSighting:
    """The newest commit on ``main`` that touched a path after some instant."""

    sha: str
    committed_at: datetime


@dataclass(frozen=True)
class DeclaringNote:
    """A notes-store record that declares a task link or a file.

    *parent_id* is set only for a child note: an amendment about a child's
    claim attaches to that parent, since grouping is one level deep.
    """

    project_id: str
    note_id: str
    created_at: datetime
    parent_id: str | None
    declaration: Declaration

    @property
    def amended_note_id(self) -> str:
        """The note an amendment about this note's claims attaches to."""
        return self.parent_id or self.note_id


@dataclass(frozen=True)
class TaskClaim:
    note: DeclaringNote
    ref: str
    relation: Relation

    @property
    def key(self) -> ClaimKey:
        return ClaimKey(self.note.project_id, self.note.note_id, ClaimKind.TASK_LINK, self.ref)


@dataclass(frozen=True)
class FileClaim:
    note: DeclaringNote
    path: str

    @property
    def key(self) -> ClaimKey:
        return ClaimKey(self.note.project_id, self.note.note_id, ClaimKind.FILE_MARKER, self.path)


Claim = TaskClaim | FileClaim
_SomeClaim = TypeVar('_SomeClaim', TaskClaim, FileClaim)


def _once_per_key(claims: Iterable[_SomeClaim]) -> tuple[_SomeClaim, ...]:
    """*claims* with each key kept at its first appearance: a stored list may repeat a subject."""
    kept: dict[ClaimKey, _SomeClaim] = {}
    for claim in claims:
        kept.setdefault(claim.key, claim)
    return tuple(kept.values())


def task_claims(note: DeclaringNote) -> tuple[TaskClaim, ...]:
    """The note's ``blocker`` and ``fix`` links; any other relation claims nothing a finish overtakes."""
    return _once_per_key(
        TaskClaim(
            note=note,
            ref=qualified_referent(link.referent, project_id=note.project_id).node_name,
            relation=relation,
        )
        for link in note.declaration.task_links
        if (relation := link.relation) is not None and relation in JUDGED_RELATIONS
    )


def file_claims(note: DeclaringNote) -> tuple[FileClaim, ...]:
    return _once_per_key(FileClaim(note=note, path=path) for path in note.declaration.file_paths)


def task_link_due(
    *, status: str, prior: PriorJudgment | None, last_unfinished_at: datetime | None,
) -> bool:
    """Judged once per finish: again only if the task was seen unfinished since the
    verdict, or the verdict's write saw stale input."""
    if status not in TERMINAL:
        return False
    if prior is None or prior.unlanded is UnlandedWrite.REJUDGE:
        return True
    return last_unfinished_at is not None and last_unfinished_at > prior.judged_at


def file_marker_may_be_due(
    *, prior: PriorJudgment | None, now: datetime, rejudge_after_days: int,
) -> bool:
    """Whether some commit could make the marker due: after ``overtaken`` only if its
    write saw stale input, and after ``holds`` or ``unclear`` only once
    *rejudge_after_days* have passed."""
    if prior is None:
        return True
    if prior.verdict is ClaimVerdict.OVERTAKEN:
        return prior.unlanded is UnlandedWrite.REJUDGE
    return now - prior.judged_at >= timedelta(days=rejudge_after_days)


def file_marker_due(
    *,
    newest: CommitSighting | None,
    prior: PriorJudgment | None,
    now: datetime,
    rejudge_after_days: int,
) -> bool:
    """Due on the first commit after the note; an overtaken marker never again,
    unless its write saw stale input.

    After ``holds`` or ``unclear`` it waits for a further commit and for
    *rejudge_after_days* since the verdict.
    """
    if newest is None:
        return False
    if not file_marker_may_be_due(prior=prior, now=now, rejudge_after_days=rejudge_after_days):
        return False
    return prior is None or prior.unlanded is UnlandedWrite.REJUDGE or newest.sha != prior.seen


def write_retry(*, prior: PriorJudgment | None, max_write_attempts: int) -> WriteRetry | None:
    """Whether a verdict whose write did not land and is to be retried is written again,
    which it is while that write has failed fewer than *max_write_attempts* times, or
    given up; ``None`` for a verdict whose write is not to be retried."""
    if prior is None or prior.unlanded is not UnlandedWrite.RETRY:
        return None
    if prior.failed_writes < max_write_attempts:
        return WriteRetry.DUE
    return WriteRetry.GIVEN_UP


@dataclass(frozen=True)
class CappedCandidates:
    """One run's share of the candidates, and the backlog left per kind."""

    taken: tuple[Claim, ...]
    backlog: Mapping[ClaimKind, int]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'backlog', MappingProxyType(dict(self.backlog)))


_KIND_ORDER = {kind: position for position, kind in enumerate(ClaimKind)}


def _age_order(claim: Claim) -> tuple[datetime, str, int, str]:
    key = claim.key
    return (claim.note.created_at, key.note_id, _KIND_ORDER[key.kind], key.subject)


def cap_oldest_first(candidates: Iterable[Claim], cap: int) -> CappedCandidates:
    ordered = sorted(candidates, key=_age_order)
    rest = ordered[cap:]
    return CappedCandidates(
        taken=tuple(ordered[:cap]),
        backlog={kind: sum(1 for claim in rest if claim.key.kind is kind) for kind in ClaimKind},
    )


class DeclaringNotesCensus(Protocol):
    """Lists a project's live declaring notes; one that cannot raises ``CensusFailed``."""

    async def declaring_notes(self, project_id: str) -> list[DeclaringNote]: ...


def _declares_a_link() -> Filter:
    return Filter(should=[
        Filter(must_not=[IsEmptyCondition(is_empty=PayloadField(key=TASK_LINKS_KEY))]),
        Filter(must_not=[IsEmptyCondition(is_empty=PayloadField(key=FILE_LINKS_KEY))]),
    ])


def _is_judged_note(payload: Mapping[str, Any]) -> bool:
    """Neither replaced by a newer note nor one of the adjudicator's own amendments."""
    return not payload.get(SUPERSEDED_BY_METADATA_KEY) and payload.get(SOURCE_KEY) != SOURCE


def _declaring_note(project_id: str, point: Any) -> DeclaringNote | None:
    payload = point.payload or {}
    if not _is_judged_note(payload):
        return None
    created_at = parse_record_time(payload.get(CREATED_AT_KEY))
    if created_at is None:
        logger.warning(
            'overtaken-claims census: %s note %s has no aware %s; skipped',
            project_id, point.id, CREATED_AT_KEY,
        )
        return None
    return DeclaringNote(
        project_id=project_id,
        note_id=str(point.id),
        created_at=created_at,
        parent_id=child_parent_id(payload),
        declaration=declaration(payload),
    )


class QdrantDeclaringNotesCensus:
    """A read-only scroll of a project's collection for its declaring notes."""

    def __init__(self, backend: PointScroller, collection_prefix: str) -> None:
        self._backend = backend
        self._collection_prefix = collection_prefix

    async def declaring_notes(self, project_id: str) -> list[DeclaringNote]:
        collection = Scope(project_id=project_id).mem0_collection_name(self._collection_prefix)
        points: AsyncIterator[Any] = self._backend.scroll_collection_pages(
            collection, scroll_filter=_declares_a_link(),
        )
        try:
            notes = [_declaring_note(project_id, point) async for point in points]
        except Exception as exc:  # a partial census is no census
            raise CensusFailed(project_id, type(exc).__name__, str(exc)) from exc
        return [note for note in notes if note is not None]
