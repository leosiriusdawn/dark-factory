"""SqliteTaskBackend.drop_edges_with_metadata — follow-up promotion's batched writer (task 11406).

One all-or-nothing write unit drops each task's edge to its holder and merges its metadata, under
update_task's metadata floors, and returns each task's remaining local dependencies. Driven
against a real backend on a temp store in enforce mode.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from pydantic import ValidationError
from shared.declared_files import FilesToModifyRetiredError

from fused_memory.backends.edge_drop import EdgeDrop
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_backend_errors import (
    CancelReasonWriteAuthorityError,
    DefectRecordsWriteAuthorityError,
    DeferralWriteAuthorityError,
    DoneProvenanceWriteAuthorityError,
    TaskmasterError,
    TaskNotFoundError,
)
from fused_memory.config.schema import TaskmasterConfig

HELD_AT = '2026-12-01T00:00:00Z'
OLD_UPDATED_AT = '2000-01-01T00:00:00.000Z'


def _promoted(holder: int, *, by: str = 'human', ref: str | None = 'release_holder') -> dict[str, Any]:
    return {'followup_hold': {
        'holder': holder, 'held_at': HELD_AT,
        'promoted': {'by': by, 'at': '2026-12-17T00:00:00Z', 'ref': ref},
    }}


@dataclass
class Store:
    backend: SqliteTaskBackend
    root: str
    holder: int
    other: int

    async def held(self, title: str, metadata: dict[str, Any] | None = None) -> int:
        """A task held behind the holder that also depends on ``other``."""
        record = {'followup_hold': {'holder': self.holder, 'held_at': HELD_AT}}
        created = await self.backend.add_task(
            project_root=self.root, title=title,
            metadata=json.dumps({'files': [f'src/{title}.py'], **record, **(metadata or {})}),
        )
        task_id = int(created['id'])
        for dependency in (self.holder, self.other):
            await self.backend.add_dependency(str(task_id), str(dependency), self.root)
        return task_id

    async def metadata(self, task_id: int) -> dict[str, Any]:
        return (await self.backend.get_task(str(task_id), self.root))['metadata']

    async def edges(self) -> dict[int, list[int]]:
        return await self.backend.get_dependency_edges(self.root)

    def stored_column(self, task_id: int, column: str) -> Any:
        conn = sqlite3.connect(f'file:{_db(self.root)}?mode=ro', uri=True)
        try:
            return conn.execute(f'SELECT {column} FROM tasks WHERE id = ?', (task_id,)).fetchone()[0]
        finally:
            conn.close()

    def set_stored_column(self, task_id: int, column: str, value: str) -> None:
        conn = sqlite3.connect(_db(self.root))
        try:
            conn.execute(f'UPDATE tasks SET {column} = ? WHERE id = ?', (value, task_id))
            conn.commit()
        finally:
            conn.close()


def _db(root: str) -> Path:
    return Path(root) / '.taskmaster' / 'tasks' / 'tasks.db'


@pytest_asyncio.fixture
async def store(tmp_path: Path) -> AsyncIterator[Store]:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(tmp_path)), task_metadata_enforce=True)
    await backend.start()
    root = str(tmp_path)
    try:
        holder = int((await backend.add_task(project_root=root, title='Holder'))['id'])
        other = int((await backend.add_task(project_root=root, title='Other'))['id'])
        yield Store(backend, root, holder, other)
    finally:
        await backend.close()


# ── (a) the batch drops each holder edge and merges each record ────────


@pytest.mark.asyncio
async def test_a_batch_drops_each_holder_edge_and_merges_each_record(store: Store):
    a, b = await store.held('a'), await store.held('b')
    pending_since = (await store.metadata(a))['pending_since']
    store.set_stored_column(a, 'updated_at', OLD_UPDATED_AT)

    remaining = await store.backend.drop_edges_with_metadata(store.root, [
        EdgeDrop(task_id=a, depends_on=store.holder, metadata=_promoted(store.holder)),
        EdgeDrop(task_id=b, depends_on=store.holder, metadata=_promoted(store.holder)),
    ])

    assert remaining == {a: [store.other], b: [store.other]}
    edges = await store.edges()
    assert edges[a] == [store.other]
    assert edges[b] == [store.other]
    for task_id in (a, b):
        metadata = await store.metadata(task_id)
        assert metadata['followup_hold'] == _promoted(store.holder)['followup_hold']
        assert metadata['files'] == [f'src/{"a" if task_id == a else "b"}.py']
    assert (await store.metadata(a))['pending_since'] == pending_since
    assert store.stored_column(a, 'updated_at') > OLD_UPDATED_AT


# ── (b) all or nothing ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_missing_task_rolls_the_whole_batch_back(store: Store):
    a = await store.held('a')
    before = await store.metadata(a)

    with pytest.raises(TaskNotFoundError) as raised:
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=a, depends_on=store.holder, metadata=_promoted(store.holder)),
            EdgeDrop(task_id=999, depends_on=store.holder, metadata=_promoted(store.holder)),
        ])

    assert isinstance(raised.value, TaskmasterError)
    assert (await store.edges())[a] == sorted([store.holder, store.other])
    assert await store.metadata(a) == before


# ── (c)-(f) update_task's metadata floors ──────────────────────────────


@pytest.mark.asyncio
async def test_a_payload_moving_the_candidate_key_inputs_is_refused(store: Store):
    a = await store.held('a')
    before = await store.metadata(a)

    with pytest.raises(ValueError, match=str(a)):
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=a, depends_on=store.holder,
                     metadata={**_promoted(store.holder), 'files': ['src/moved.py']}),
        ])

    assert (await store.edges())[a] == sorted([store.holder, store.other])
    assert await store.metadata(a) == before


@pytest.mark.asyncio
async def test_a_payload_carrying_the_retired_files_key_is_refused_as_retired(store: Store):
    a = await store.held('a')
    b = await store.held('b')
    before = {a: await store.metadata(a), b: await store.metadata(b)}

    with pytest.raises(FilesToModifyRetiredError):
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=b, depends_on=store.holder, metadata=_promoted(store.holder)),
            EdgeDrop(task_id=a, depends_on=store.holder,
                     metadata={**_promoted(store.holder), 'files_to_modify': ['src/moved.py']}),
        ])

    edges = await store.edges()
    for task_id in (a, b):
        assert edges[task_id] == sorted([store.holder, store.other])
        assert await store.metadata(task_id) == before[task_id]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('key', 'value', 'refusal'),
    [
        ('done_provenance', {'kind': 'merged', 'commit': 'a' * 40}, DoneProvenanceWriteAuthorityError),
        ('defects', [], DefectRecordsWriteAuthorityError),
        ('defect_test_retirements', [], DefectRecordsWriteAuthorityError),
    ],
)
async def test_a_passthrough_only_key_is_refused(
    store: Store, key: str, value: object, refusal: type[TaskmasterError],
):
    a = await store.held('a')
    before = await store.metadata(a)

    with pytest.raises(refusal):
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=a, depends_on=store.holder, metadata={**_promoted(store.holder), key: value}),
        ])

    assert (await store.edges())[a] == sorted([store.holder, store.other])
    assert await store.metadata(a) == before


@pytest.mark.asyncio
async def test_a_payload_altering_a_stored_cancel_reason_is_refused(store: Store):
    a = await store.held('a')
    # A pre-gate free-text reason, as a legacy row stores it: add_task in enforce mode refuses one.
    stored = json.loads(store.stored_column(a, 'metadata'))
    store.set_stored_column(a, 'metadata', json.dumps({**stored, 'cancel_reason': 'old text'}))
    before = await store.metadata(a)

    with pytest.raises(CancelReasonWriteAuthorityError):
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=a, depends_on=store.holder,
                     metadata={**_promoted(store.holder), 'cancel_reason': 'new text'}),
        ])

    assert (await store.edges())[a] == sorted([store.holder, store.other])
    assert await store.metadata(a) == before


@pytest.mark.asyncio
async def test_a_payload_adding_a_deferral_is_refused(store: Store):
    a = await store.held('a')
    before = await store.metadata(a)

    with pytest.raises(DeferralWriteAuthorityError):
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=a, depends_on=store.holder,
                     metadata={**_promoted(store.holder), 'deferral': {'reason': 'later'}}),
        ])

    assert (await store.edges())[a] == sorted([store.holder, store.other])
    assert await store.metadata(a) == before


@pytest.mark.asyncio
async def test_a_caller_pending_since_is_stripped_and_the_stored_anchor_survives(store: Store):
    a = await store.held('a')
    anchor = (await store.metadata(a))['pending_since']

    await store.backend.drop_edges_with_metadata(store.root, [
        EdgeDrop(task_id=a, depends_on=store.holder,
                 metadata={**_promoted(store.holder), 'pending_since': '2000-01-01T00:00:00.000Z'}),
    ])

    assert (await store.metadata(a))['pending_since'] == anchor
    assert (await store.edges())[a] == [store.other]


@pytest.mark.asyncio
async def test_a_malformed_hold_record_is_refused_in_enforce_mode(store: Store):
    a = await store.held('a')
    before = await store.metadata(a)

    with pytest.raises(ValidationError):
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=a, depends_on=store.holder,
                     metadata={'followup_hold': {'holder': 'x', 'held_at': HELD_AT}}),
        ])

    assert (await store.edges())[a] == sorted([store.holder, store.other])
    assert await store.metadata(a) == before


# ── (g) empty and duplicate batches ────────────────────────────────────


@pytest.mark.asyncio
async def test_an_empty_batch_writes_nothing(store: Store):
    assert await store.backend.drop_edges_with_metadata(store.root, []) == {}


@pytest.mark.asyncio
async def test_a_task_named_twice_in_one_batch_is_refused(store: Store):
    a = await store.held('a')
    before = await store.metadata(a)

    with pytest.raises(ValueError, match=str(a)):
        await store.backend.drop_edges_with_metadata(store.root, [
            EdgeDrop(task_id=a, depends_on=store.holder, metadata=_promoted(store.holder)),
            EdgeDrop(task_id=a, depends_on=store.other, metadata=_promoted(store.holder)),
        ])

    assert (await store.edges())[a] == sorted([store.holder, store.other])
    assert await store.metadata(a) == before


# ── (h) an absent edge is idempotent ───────────────────────────────────


@pytest.mark.asyncio
async def test_a_drop_whose_edge_is_already_gone_still_merges(store: Store):
    a = await store.held('a')
    await store.backend.remove_dependency(str(a), str(store.holder), store.root)

    remaining = await store.backend.drop_edges_with_metadata(store.root, [
        EdgeDrop(task_id=a, depends_on=store.holder, metadata=_promoted(store.holder)),
    ])

    assert remaining == {a: [store.other]}
    assert (await store.metadata(a))['followup_hold'] == _promoted(store.holder)['followup_hold']


@pytest.mark.asyncio
async def test_a_task_left_with_no_dependency_maps_to_an_empty_list(store: Store):
    created = await store.backend.add_task(
        project_root=store.root, title='lone',
        metadata=json.dumps({'followup_hold': {'holder': store.holder, 'held_at': HELD_AT}}),
    )
    lone = int(created['id'])
    await store.backend.add_dependency(str(lone), str(store.holder), store.root)

    remaining = await store.backend.drop_edges_with_metadata(store.root, [
        EdgeDrop(task_id=lone, depends_on=store.holder, metadata=_promoted(store.holder)),
    ])

    assert remaining == {lone: []}
    assert lone not in await store.edges()
