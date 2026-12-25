"""The overtaken-claim write path.

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7, "Writes".
Every write is one pipeline: re-read the note and find its attachment parent
and that parent's notes category; re-read what was judged (the task's facts
or the path's newest commit, and the note's hash) and write nothing if it
changed; adopt an amendment a crashed run left on the parent; otherwise add
one through the server; then ledger the outcome. A phase that ends the
pipeline raises :class:`_Halt` with the result.

An ``overtaken`` amendment contests its note and carries only the judge's
sentence. A ``reopened`` amendment carries :data:`REOPENED_SENTENCE` and
contests nothing: it qualifies the earlier amendment. Neither states a status
or a commit, since recall prints the task's live facts beside it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from shared.task_statuses import TERMINAL

from fused_memory.maintenance.link_heal_store import LiveRecord, StoreReadFailed
from fused_memory.maintenance.overtaken_claim_candidates import ClaimKey, ClaimKind
from fused_memory.maintenance.overtaken_claim_file_history import (
    FileHistory,
    FileHistoryUnavailable,
)
from fused_memory.maintenance.overtaken_claim_ledger import (
    AmendmentClaim,
    AmendmentRow,
    OvertakenClaimsLedger,
    WriteOutcome,
)
from fused_memory.maintenance.overtaken_claim_server import (
    AmendmentRequest,
    ClaimsServer,
    ExistingAmendment,
    TaskFactsView,
    TaskLookup,
)
from fused_memory.memory_metadata import child_parent_id, declaration
from fused_memory.models.enums import MEM0_PRIMARY, MemoryCategory
from fused_memory.server.grouped_read import CONTESTED_METADATA_KEY
from fused_memory.utils.referent_resolution import qualified_referent

AGENT_ID = 'overtaken-claims-adjudicator'
#: Which claim an amendment makes, as an ``AmendmentClaim`` value.
CLAIM_KEY = 'x_overtaken_claim'
#: The id of the note whose claim was judged (a child's amendment attaches to its parent).
NOTE_KEY = 'x_overtaken_note'
CATEGORY_KEY = 'category'
REOPENED_SENTENCE = (
    'The task this note names was reopened after an earlier amendment said the claim was '
    'overtaken, so that amendment may no longer apply.'
)

_NOTES_CATEGORIES = frozenset(category.value for category in MEM0_PRIMARY)


@dataclass(frozen=True)
class JudgedTaskFacts:
    """What a task-link verdict saw of its task."""

    status: str
    finished_how: str | None


@dataclass(frozen=True)
class JudgedCommit:
    """What a file-marker verdict saw: the newest commit on the path after *after*."""

    project_root: Path
    after: datetime
    sha: str


@dataclass(frozen=True)
class JudgedInput:
    """One ``overtaken`` verdict and the inputs it was given."""

    key: ClaimKey
    note_sha256: str
    seen: JudgedTaskFacts | JudgedCommit
    sentence: str

    def __post_init__(self) -> None:
        wanted = JudgedTaskFacts if self.key.kind is ClaimKind.TASK_LINK else JudgedCommit
        if not isinstance(self.seen, wanted):
            raise ValueError(
                f'a {self.key.kind} verdict is judged on {wanted.__name__}, '
                f'got {type(self.seen).__name__}',
            )
        if not self.sentence.strip():
            raise ValueError(f'a judged input needs the judge sentence, got {self.sentence!r}')


@dataclass(frozen=True)
class WriteResult:
    outcome: WriteOutcome
    amendment_id: str | None = None
    detail: str = ''


@dataclass(frozen=True)
class _Target:
    """Where an amendment goes: the note's attachment parent, in the parent's category."""

    parent_id: str
    category: MemoryCategory


class _Halt(Exception):
    def __init__(self, result: WriteResult) -> None:
        super().__init__(result.detail)
        self.result = result


#: A write's phases: they return the parent the amendment attaches to and the result, or raise.
_Pipeline = Callable[[], Awaitable[tuple[str, WriteResult]]]


def _stale(detail: str) -> _Halt:
    return _Halt(WriteResult(WriteOutcome.STALE_INPUT, detail=detail))


def _failed(detail: str) -> _Halt:
    return _Halt(WriteResult(WriteOutcome.FAILED, detail=detail))


def reopen_due(history: Sequence[AmendmentRow]) -> bool:
    """An overtaken amendment stands with no reopened one after it."""
    return bool(history) and history[-1].claim is AmendmentClaim.OVERTAKEN


async def write_overtaken(
    server: ClaimsServer,
    ledger: OvertakenClaimsLedger,
    history: FileHistory,
    judged: JudgedInput,
    *,
    run_id: str,
    now: datetime,
) -> WriteResult:
    """Corroborate *judged*, then attach one contesting amendment carrying its sentence."""
    key = judged.key

    async def pipeline() -> tuple[str, WriteResult]:
        note = await _live_note(server, key)
        target = await _target(server, key, note)
        if note.text_sha256 != judged.note_sha256:
            raise _stale('note_sha256: the note was rewritten after it was judged')
        await _check_seen(server, history, key, judged.seen)
        return target.parent_id, await _amend(
            server, ledger, key, target, AmendmentClaim.OVERTAKEN, judged.sentence,
        )

    return await _settle(ledger, key, AmendmentClaim.OVERTAKEN, pipeline, run_id=run_id, now=now)


async def write_reopened(
    server: ClaimsServer,
    ledger: OvertakenClaimsLedger,
    key: ClaimKey,
    *,
    run_id: str,
    now: datetime,
) -> WriteResult | None:
    """Qualify a standing overtaken amendment whose task is unfinished again; ``None`` if none stands."""
    if key.kind is not ClaimKind.TASK_LINK:
        raise ValueError(f'only a task link can be reopened, got {key.kind}')
    if not reopen_due(ledger.amendment_history(key)):
        return None

    async def pipeline() -> tuple[str, WriteResult]:
        note = await _live_note(server, key)
        target = await _target(server, key, note)
        view = await _task_view(server, key)
        if view.status in TERMINAL:
            raise _stale(f'status: the task is {view.status} again')
        return target.parent_id, await _amend(
            server, ledger, key, target, AmendmentClaim.REOPENED, REOPENED_SENTENCE,
        )

    return await _settle(ledger, key, AmendmentClaim.REOPENED, pipeline, run_id=run_id, now=now)


async def _settle(
    ledger: OvertakenClaimsLedger,
    key: ClaimKey,
    claim: AmendmentClaim,
    pipeline: _Pipeline,
    *,
    run_id: str,
    now: datetime,
) -> WriteResult:
    parent_id = key.note_id
    try:
        parent_id, result = await pipeline()
    except _Halt as halt:
        result = halt.result
    except (StoreReadFailed, FileHistoryUnavailable) as exc:
        result = WriteResult(WriteOutcome.FAILED, detail=f'{type(exc).__name__}: {exc}')
    ledger.record_write(
        run_id, key, claim, result.outcome,
        parent_id=parent_id, amendment_id=result.amendment_id, at=now, detail=result.detail,
    )
    return result


async def _live_note(server: ClaimsServer, key: ClaimKey) -> LiveRecord:
    note = await server.read_note(key.project_id, key.note_id)
    if note is None:
        raise _stale('note: gone since it was judged')
    return note


async def _target(server: ClaimsServer, key: ClaimKey, note: LiveRecord) -> _Target:
    parent_id = child_parent_id(note.metadata) or note.memory_id
    parent = note if parent_id == note.memory_id else await server.read_note(key.project_id, parent_id)
    if parent is None:
        raise _failed(f'parent: {parent_id} is gone')
    category = parent.metadata.get(CATEGORY_KEY)
    if category not in _NOTES_CATEGORIES:
        raise _failed(f'category: the parent {parent_id} is in {category!r}, not a notes category')
    return _Target(parent_id=parent_id, category=MemoryCategory(category))


async def _task_view(server: ClaimsServer, key: ClaimKey) -> TaskFactsView:
    view = (await server.task_facts([key.subject], key.project_id)).get(key.subject)
    if view is None:
        raise _failed(f'task: the facts reply has no entry for {key.subject}')
    if view.lookup is TaskLookup.COULD_NOT_CHECK:
        raise _failed(f'task: {key.subject} could not be checked')
    if view.lookup is TaskLookup.NO_SUCH_TASK:
        raise _stale(f'task: {key.subject} no longer exists')
    return view


def _require_same(field: str, judged: object, now: object) -> None:
    if judged != now:
        raise _stale(f'{field}: judged {judged!r}, now {now!r}')


async def _check_seen(
    server: ClaimsServer, history: FileHistory, key: ClaimKey, seen: JudgedTaskFacts | JudgedCommit,
) -> None:
    if isinstance(seen, JudgedTaskFacts):
        view = await _task_view(server, key)
        _require_same('status', seen.status, view.status)
        _require_same('finished_how', seen.finished_how, view.finished_how)
        return
    newest = await history.newest_commit(seen.project_root, key.subject, seen.after)
    _require_same('newest_commit', seen.sha, None if newest is None else newest.sha)


def _declares_subject(amendment: ExistingAmendment, key: ClaimKey) -> bool:
    declared = declaration(amendment.metadata)
    if key.kind is ClaimKind.FILE_MARKER:
        return key.subject in declared.file_paths
    return key.subject in {
        qualified_referent(link.referent, project_id=key.project_id).node_name
        for link in declared.task_links
    }


async def _unledgered_twin(
    server: ClaimsServer,
    ledger: OvertakenClaimsLedger,
    key: ClaimKey,
    parent_id: str,
    claim: AmendmentClaim,
) -> str | None:
    """The id of an amendment for this claim already on the parent that the ledger never recorded."""
    ledgered = ledger.ledgered_amendment_ids(key.project_id, parent_id)
    for amendment in await server.amendments_of(key.project_id, parent_id):
        if (
            amendment.memory_id not in ledgered
            and amendment.metadata.get(CLAIM_KEY) == claim.value
            and amendment.metadata.get(NOTE_KEY) == key.note_id
            and _declares_subject(amendment, key)
        ):
            return amendment.memory_id
    return None


def _request(key: ClaimKey, target: _Target, claim: AmendmentClaim, sentence: str) -> AmendmentRequest:
    metadata: dict[str, object] = {CLAIM_KEY: claim.value, NOTE_KEY: key.note_id}
    if claim is AmendmentClaim.OVERTAKEN:
        metadata[CONTESTED_METADATA_KEY] = True
    task_link = key.kind is ClaimKind.TASK_LINK
    return AmendmentRequest(
        parent_id=target.parent_id,
        text=sentence,
        category=target.category,
        agent_id=AGENT_ID,
        metadata=metadata,
        task_refs=(key.subject,) if task_link else (),
        file_paths=() if task_link else (key.subject,),
    )


async def _amend(
    server: ClaimsServer,
    ledger: OvertakenClaimsLedger,
    key: ClaimKey,
    target: _Target,
    claim: AmendmentClaim,
    sentence: str,
) -> WriteResult:
    adopted = await _unledgered_twin(server, ledger, key, target.parent_id, claim)
    if adopted is not None:
        return WriteResult(WriteOutcome.ADOPTED, amendment_id=adopted)
    reply = await server.add_amendment(key.project_id, _request(key, target, claim, sentence))
    if not reply.landed:
        return WriteResult(WriteOutcome.FAILED, detail=f'{reply.error_type}: {reply.error}')
    return WriteResult(WriteOutcome.WRITTEN, amendment_id=reply.memory_id)
