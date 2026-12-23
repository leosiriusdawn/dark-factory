"""Listing declaring notes and choosing overtaken-claim candidates (PRD C7 "Candidates").

plans/fused-recall-relations-and-routes-prd.md C7. The census runs against a
real in-memory Qdrant, as tests/test_mem0_client.py::TestScrollByMetadataMatchesAListMember
does; the claim and due rules are pure functions over values.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from qdrant_client import AsyncQdrantClient
from qdrant_client import models as qmodels

from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.maintenance.link_heal_store import CensusFailed
from fused_memory.maintenance.overtaken_claim_candidates import (
    SOURCE,
    ClaimKind,
    ClaimVerdict,
    CommitSighting,
    DeclaringNote,
    PriorJudgment,
    QdrantDeclaringNotesCensus,
    UnlandedWrite,
    WriteRetry,
    cap_oldest_first,
    file_claims,
    file_marker_due,
    file_marker_may_be_due,
    task_claims,
    task_link_due,
    write_retry,
)
from fused_memory.memory_metadata import declaration, stamp_declaration
from fused_memory.models.scope import Scope
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import Declaration, DeclaredLink, Relation

PROJECT = 'dark_factory'
CREATED = datetime(2026, 11, 1, tzinfo=UTC)


def _id(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f'overtaken-claims/{name}'))


def _declared(*links: tuple[str, Relation | None], paths: tuple[str, ...] = ()) -> dict[str, Any]:
    meta: dict[str, Any] = {}
    stamp_declaration(
        meta,
        Declaration(
            task_links=tuple(DeclaredLink(Referent(number=n), r) for n, r in links),
            file_paths=paths,
        ),
        project_id=PROJECT,
    )
    return meta


def _payload(meta: dict[str, Any], *, created: datetime = CREATED) -> dict[str, Any]:
    return {
        'user_id': PROJECT,
        'data': 'a note',
        'created_at': created.isoformat(),
        **meta,
    }


async def _census(mock_config, points: dict[str, dict[str, Any]]) -> list[DeclaringNote]:
    collection = Scope(project_id=PROJECT).mem0_collection_name(mock_config.mem0.collection_prefix)
    client = AsyncQdrantClient(location=':memory:')
    await client.create_collection(
        collection,
        vectors_config=qmodels.VectorParams(size=3, distance=qmodels.Distance.COSINE),
    )
    await client.upsert(collection, points=[
        qmodels.PointStruct(id=_id(name), vector=[1.0, 0.0, 0.0], payload=payload)
        for name, payload in points.items()
    ])
    backend = Mem0Backend(mock_config)
    try:
        with (
            patch.object(backend, '_get_async_qdrant', AsyncMock(return_value=client)),
            patch.object(backend, '_get_instance', AsyncMock()),
        ):
            census = QdrantDeclaringNotesCensus(backend, mock_config.mem0.collection_prefix)
            return await census.declaring_notes(PROJECT)
    finally:
        await client.close()


class TestCensus:
    @pytest.mark.asyncio
    async def test_lists_only_live_declaring_notes(self, mock_config):
        notes = await _census(mock_config, {
            'blocker': _payload(_declared(('12', Relation.BLOCKER))),
            'file-only': _payload(_declared(paths=('src/a.py',))),
            'neither': _payload({}),
            'superseded': _payload({
                **_declared(('13', Relation.FIX)), 'x_superseded_by': _id('newer'),
            }),
            'own-amendment': _payload({**_declared(('14', None)), 'source': SOURCE}),
        })

        assert {note.note_id for note in notes} == {_id('blocker'), _id('file-only')}

    @pytest.mark.asyncio
    async def test_a_note_carries_its_project_creation_parent_and_declaration(self, mock_config):
        notes = await _census(mock_config, {
            'top': _payload(_declared(('12', Relation.BLOCKER), paths=('src/a.py',))),
            'child': _payload({
                **_declared(('15', Relation.FIX)),
                'parent_id': _id('top'), 'kind': 'amendment',
            }, created=CREATED + timedelta(days=1)),
        })
        by_id = {note.note_id: note for note in notes}

        top = by_id[_id('top')]
        assert top.project_id == PROJECT
        assert top.created_at == CREATED
        assert top.created_at.tzinfo is not None
        assert top.parent_id is None
        assert top.declaration.file_paths == ('src/a.py',)
        assert [link.relation for link in top.declaration.task_links] == [Relation.BLOCKER]

        child = by_id[_id('child')]
        assert child.parent_id == _id('top')
        assert child.created_at == CREATED + timedelta(days=1)

    @pytest.mark.asyncio
    async def test_a_failed_scroll_is_no_census(self, mock_config):
        class FailingScroller:
            async def scroll_collection_pages(self, collection_name, *, scroll_filter=None):
                raise TimeoutError('qdrant read timed out')
                yield

        census = QdrantDeclaringNotesCensus(FailingScroller(), 'fused')
        with pytest.raises(CensusFailed) as caught:
            await census.declaring_notes(PROJECT)
        assert caught.value.project_id == PROJECT
        assert PROJECT in str(caught.value)


def _note(meta: dict[str, Any], *, name: str = 'n', created: datetime = CREATED) -> DeclaringNote:
    return DeclaringNote(
        project_id=PROJECT, note_id=_id(name), created_at=created, parent_id=None,
        declaration=declaration(meta),
    )


class TestClaims:
    def test_task_claims_come_only_from_blocker_and_fix(self):
        note = _note(_declared(
            ('1', Relation.BLOCKER), ('2', Relation.FIX), ('3', Relation.CAUSE),
            ('4', Relation.RELEVANT), ('5', None),
        ))

        claims = task_claims(note)

        assert [(c.ref, c.relation) for c in claims] == [
            (f'{PROJECT}:1', Relation.BLOCKER), (f'{PROJECT}:2', Relation.FIX),
        ]
        assert {c.key.kind for c in claims} == {ClaimKind.TASK_LINK}
        assert claims[0].key.subject == f'{PROJECT}:1'
        assert claims[0].key.note_id == note.note_id

    def test_one_file_claim_per_declared_path(self):
        note = _note(_declared(('1', Relation.BLOCKER), paths=('src/a.py', 'docs/b.md')))

        claims = file_claims(note)

        assert [c.path for c in claims] == ['src/a.py', 'docs/b.md']
        assert [c.key.subject for c in claims] == ['src/a.py', 'docs/b.md']
        assert {c.key.kind for c in claims} == {ClaimKind.FILE_MARKER}

    def test_a_repeated_task_or_path_makes_one_claim(self):
        note = _note(_declared(
            ('1', Relation.BLOCKER), ('2', Relation.FIX), ('1', Relation.BLOCKER),
            paths=('src/a.py', 'docs/b.md', 'src/a.py'),
        ))

        assert [(c.ref, c.relation) for c in task_claims(note)] == [
            (f'{PROJECT}:1', Relation.BLOCKER), (f'{PROJECT}:2', Relation.FIX),
        ]
        assert [c.path for c in file_claims(note)] == ['src/a.py', 'docs/b.md']


JUDGED_AT = datetime(2026, 11, 10, tzinfo=UTC)


def _prior(verdict: ClaimVerdict, seen: str = 'done') -> PriorJudgment:
    return PriorJudgment(verdict=verdict, seen=seen, judged_at=JUDGED_AT)


def _unlanded(unlanded: UnlandedWrite | None, *, failed_writes: int = 0, seen: str = 'done') -> PriorJudgment:
    """An overtaken verdict whose amendment write did not land."""
    return PriorJudgment(
        verdict=ClaimVerdict.OVERTAKEN, seen=seen, judged_at=JUDGED_AT,
        unlanded=unlanded, failed_writes=failed_writes,
    )


class TestTaskLinkDue:
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    def test_a_finished_task_with_no_prior_verdict_is_due(self, status):
        assert task_link_due(status=status, prior=None, last_unfinished_at=None)

    def test_judged_and_not_seen_unfinished_since_is_not_due(self):
        assert not task_link_due(
            status='done', prior=_prior(ClaimVerdict.OVERTAKEN),
            last_unfinished_at=JUDGED_AT - timedelta(days=1),
        )
        assert not task_link_due(
            status='done', prior=_prior(ClaimVerdict.HOLDS), last_unfinished_at=None,
        )

    def test_seen_unfinished_after_the_verdict_is_due_again(self):
        assert task_link_due(
            status='done', prior=_prior(ClaimVerdict.OVERTAKEN),
            last_unfinished_at=JUDGED_AT + timedelta(hours=1),
        )

    @pytest.mark.parametrize('status', ['pending', 'in-progress', 'blocked', 'deferred'])
    def test_an_unfinished_task_is_never_due(self, status):
        assert not task_link_due(status=status, prior=None, last_unfinished_at=None)
        assert not task_link_due(
            status=status, prior=_prior(ClaimVerdict.OVERTAKEN),
            last_unfinished_at=JUDGED_AT + timedelta(days=1),
        )
        assert not task_link_due(
            status=status, prior=_unlanded(UnlandedWrite.REJUDGE), last_unfinished_at=None,
        )

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    def test_a_verdict_whose_write_saw_stale_input_is_due_again(self, status):
        assert task_link_due(
            status=status, prior=_unlanded(UnlandedWrite.REJUDGE), last_unfinished_at=None,
        )

    def test_a_verdict_whose_write_is_to_be_retried_is_not_judged_again(self):
        assert not task_link_due(
            status='done', prior=_unlanded(UnlandedWrite.RETRY, failed_writes=1), last_unfinished_at=None,
        )


def _commit(sha: str, days_after_judged: float = 1) -> CommitSighting:
    return CommitSighting(sha=sha, committed_at=JUDGED_AT + timedelta(days=days_after_judged))


class TestFileMarkerDue:
    def test_no_commit_after_creation_is_not_due(self):
        assert not file_marker_due(newest=None, prior=None, now=JUDGED_AT, rejudge_after_days=30)

    def test_the_first_commit_after_creation_is_due(self):
        assert file_marker_due(
            newest=_commit('a1'), prior=None, now=JUDGED_AT, rejudge_after_days=30,
        )

    def test_an_overtaken_marker_is_never_judged_again(self):
        assert not file_marker_due(
            newest=_commit('b2', 90), prior=_prior(ClaimVerdict.OVERTAKEN, seen='a1'),
            now=JUDGED_AT + timedelta(days=365), rejudge_after_days=30,
        )

    @pytest.mark.parametrize('verdict', [ClaimVerdict.HOLDS, ClaimVerdict.UNCLEAR])
    def test_holds_or_unclear_waits_for_a_new_commit_and_the_interval(self, verdict):
        prior = _prior(verdict, seen='a1')
        same_commit = _commit('a1', -1)
        new_commit = _commit('b2', 5)

        assert not file_marker_due(
            newest=same_commit, prior=prior,
            now=JUDGED_AT + timedelta(days=60), rejudge_after_days=30,
        )
        assert not file_marker_due(
            newest=new_commit, prior=prior,
            now=JUDGED_AT + timedelta(days=29), rejudge_after_days=30,
        )
        assert file_marker_due(
            newest=new_commit, prior=prior,
            now=JUDGED_AT + timedelta(days=30), rejudge_after_days=30,
        )

    def test_whether_any_commit_could_make_it_due(self):
        def may_be_due(prior: PriorJudgment | None, days_after_judged: int) -> bool:
            return file_marker_may_be_due(
                prior=prior, now=JUDGED_AT + timedelta(days=days_after_judged), rejudge_after_days=30,
            )

        assert may_be_due(None, 0)
        assert not may_be_due(_prior(ClaimVerdict.OVERTAKEN, seen='a1'), 365)
        assert not may_be_due(_prior(ClaimVerdict.HOLDS, seen='a1'), 29)
        assert may_be_due(_prior(ClaimVerdict.UNCLEAR, seen='a1'), 30)
        assert may_be_due(_unlanded(UnlandedWrite.REJUDGE, seen='a1'), 1)
        assert not may_be_due(_unlanded(UnlandedWrite.RETRY, seen='a1'), 365)

    def test_an_overtaken_marker_whose_write_saw_stale_input_is_judged_again(self):
        prior = _unlanded(UnlandedWrite.REJUDGE, seen='a1')

        assert file_marker_due(
            newest=_commit('a1', -1), prior=prior, now=JUDGED_AT + timedelta(days=1), rejudge_after_days=30,
        )
        assert not file_marker_due(
            newest=None, prior=prior, now=JUDGED_AT + timedelta(days=1), rejudge_after_days=30,
        )


class TestPriorJudgment:
    @pytest.mark.parametrize('verdict', [ClaimVerdict.HOLDS, ClaimVerdict.UNCLEAR])
    @pytest.mark.parametrize('unlanded', list(UnlandedWrite))
    def test_only_an_overtaken_verdict_has_an_unlanded_write(self, verdict, unlanded):
        with pytest.raises(ValueError, match=f'verdict=.*{verdict.value}.*unlanded=.*{unlanded.value}'):
            PriorJudgment(verdict=verdict, seen='done', judged_at=JUDGED_AT, unlanded=unlanded)

    def test_failed_writes_is_a_count(self):
        with pytest.raises(ValueError, match='failed_writes=-1'):
            _unlanded(UnlandedWrite.RETRY, failed_writes=-1)


class TestWriteRetry:
    def test_a_retry_is_due_while_its_failures_are_under_the_bound(self):
        assert write_retry(prior=_unlanded(UnlandedWrite.RETRY), max_write_attempts=3) is WriteRetry.DUE
        assert write_retry(
            prior=_unlanded(UnlandedWrite.RETRY, failed_writes=2), max_write_attempts=3,
        ) is WriteRetry.DUE

    def test_a_retry_that_reached_the_bound_is_given_up(self):
        assert write_retry(
            prior=_unlanded(UnlandedWrite.RETRY, failed_writes=3), max_write_attempts=3,
        ) is WriteRetry.GIVEN_UP

    def test_only_a_retry_is_written_again_or_given_up(self):
        assert write_retry(prior=_unlanded(UnlandedWrite.REJUDGE, failed_writes=5), max_write_attempts=3) is None
        assert write_retry(prior=_unlanded(None), max_write_attempts=3) is None
        assert write_retry(prior=_prior(ClaimVerdict.HOLDS), max_write_attempts=3) is None
        assert write_retry(prior=None, max_write_attempts=3) is None


class TestCapOldestFirst:
    def test_takes_the_oldest_notes_and_counts_the_rest_per_kind(self):
        old = _note(_declared(('1', Relation.BLOCKER)), name='old', created=CREATED)
        mid = _note(
            _declared(('2', Relation.FIX), paths=('src/a.py',)), name='mid',
            created=CREATED + timedelta(days=1),
        )
        new = _note(
            _declared(paths=('src/b.py',)), name='new', created=CREATED + timedelta(days=2),
        )
        candidates = [*file_claims(new), *task_claims(mid), *file_claims(mid), *task_claims(old)]

        capped = cap_oldest_first(candidates, 2)

        assert [c.key.note_id for c in capped.taken] == [old.note_id, mid.note_id]
        assert capped.backlog == {ClaimKind.TASK_LINK: 0, ClaimKind.FILE_MARKER: 2}

    def test_under_the_cap_takes_everything(self):
        note = _note(_declared(('1', Relation.BLOCKER)))

        capped = cap_oldest_first(task_claims(note), 5)

        assert len(capped.taken) == 1
        assert capped.backlog == {ClaimKind.TASK_LINK: 0, ClaimKind.FILE_MARKER: 0}
