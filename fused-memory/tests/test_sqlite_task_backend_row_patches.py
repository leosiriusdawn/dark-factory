"""SqliteTaskBackend.apply_row_patches, and the row_patches of set_status_and_stamp_audit (task 8440).

One write unit patches several rows: it merges and removes metadata keys, drops edges, replaces
details and lands a status, under update_task's metadata floors and the transition verdict. Every
row lands or none does, and a refusal names the row it came from. Driven against a real backend on
a temp store in enforce mode, with faults injected by SQLite triggers.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from shared.project_layout import tasks_db
from shared.task_fields import dependency_ids
from shared.task_transitions import ActorClass

from fused_memory.backends.row_patch import RowPatch, RowPatchError
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_backend_errors import (
    CancelReasonWriteAuthorityError,
    IllegalTransitionError,
    TaskNotFoundError,
)
from fused_memory.config.schema import TaskmasterConfig

pytestmark = pytest.mark.asyncio

PROVENANCE = {'kind': 'merged', 'commit': 'a' * 40}
MISSING = 999


@dataclass
class Store:
    backend: SqliteTaskBackend
    root: str

    async def add(self, title: str, metadata: dict[str, Any] | None = None, **fields: Any) -> int:
        created = await self.backend.add_task(
            project_root=self.root, title=title, metadata=json.dumps({'files': [f'src/{title}.py'], **(metadata or {})}),
            **fields,
        )
        return int(created['id'])

    async def depend(self, task_id: int, *on: int) -> None:
        for dependency in on:
            await self.backend.add_dependency(str(task_id), str(dependency), self.root)

    async def row(self, task_id: int) -> dict[str, Any]:
        return await self.backend.get_task(str(task_id), self.root)

    async def rows(self, *task_ids: int) -> list[dict[str, Any]]:
        return [await self.row(task_id) for task_id in task_ids]

    async def apply(self, *patches: RowPatch) -> None:
        await self.backend.apply_row_patches(self.root, patches, actor=ActorClass.HUMAN)

    async def land(self, task_id: int, *patches: RowPatch, status: str = 'done') -> Any:
        audit_fields = {'done_provenance': PROVENANCE} if status == 'done' else {}
        return await self.backend.set_status_and_stamp_audit(
            str(task_id), status, self.root, audit_fields=audit_fields, actor=ActorClass.HUMAN,
            row_patches=patches,
        )

    @contextmanager
    def fault(self, task_id: int, body: str) -> Iterator[None]:
        """While open, a trigger runs *body* before every update of *task_id*."""
        self._execute(
            f'CREATE TRIGGER fault BEFORE UPDATE ON tasks WHEN NEW.id = {task_id} BEGIN {body}; END',
        )
        try:
            yield
        finally:
            self._execute('DROP TRIGGER fault')

    def _execute(self, sql: str) -> None:
        conn = sqlite3.connect(tasks_db(self.root))
        try:
            conn.execute(sql)
            conn.commit()
        finally:
            conn.close()


REFUSE = "SELECT RAISE(ABORT, 'refused')"
LOSE = 'SELECT RAISE(IGNORE)'


@pytest_asyncio.fixture
async def store(tmp_path: Path) -> AsyncIterator[Store]:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(tmp_path)), task_metadata_enforce=True)
    await backend.start()
    try:
        yield Store(backend, str(tmp_path))
    finally:
        await backend.close()


async def test_one_call_patches_every_part_of_two_rows(store: Store) -> None:
    first, second, kept = await store.add('first'), await store.add('second'), await store.add('kept')
    rider = await store.add('rider', {'x_gone': 1, 'x_stays': 2})
    host = await store.add('host', {'x_note': 'old'}, details='Old details')
    await store.depend(rider, first, second, kept)

    await store.apply(
        RowPatch(
            rider, metadata={'x_new': 3}, clear_keys=frozenset({'x_gone', 'x_never_there'}),
            drop_edges=frozenset({first, second}), status='done', audit_fields={'done_provenance': PROVENANCE},
        ),
        RowPatch(host, metadata={'x_note': 'new'}, details='New details'),
    )

    rider_row, host_row = await store.rows(rider, host)
    assert dependency_ids(rider_row) == [str(kept)]
    assert rider_row['status'] == 'done'
    metadata = rider_row['metadata']
    assert (metadata['x_new'], metadata['x_stays'], metadata['done_provenance']) == (3, 2, PROVENANCE)
    assert 'x_gone' not in metadata
    assert (host_row['details'], host_row['metadata']['x_note'], host_row['status']) == ('New details', 'new', 'pending')


async def test_a_status_landing_on_pending_stamps_the_wait_anchor(store: Store) -> None:
    blocked = await store.add('blocked', status='blocked')
    assert 'pending_since' not in (await store.row(blocked))['metadata']

    await store.apply(RowPatch(blocked, status='pending'))

    row = await store.row(blocked)
    assert row['status'] == 'pending'
    assert row['metadata']['pending_since']


async def test_no_patches_write_nothing(store: Store) -> None:
    row = await store.row(await store.add('alone'))

    await store.apply()

    assert await store.row(row['id']) == row


async def _assert_refused(store: Store, refused: RowPatch, cause: type[Exception], *bystanders: int) -> None:
    """A batch ending in *refused* raises for that row and changes no row of the batch."""
    good = await store.add('good')
    before = await store.rows(good, *bystanders)

    with pytest.raises(RowPatchError) as raised:
        await store.apply(RowPatch(good, metadata={'x_note': 'written'}, details='written'), refused)

    assert raised.value.task_id == refused.task_id
    assert isinstance(raised.value.__cause__, cause)
    assert await store.rows(good, *bystanders) == before


async def test_an_unknown_task_refuses_the_batch(store: Store) -> None:
    await _assert_refused(store, RowPatch(MISSING, metadata={'x_note': 1}), TaskNotFoundError)


async def test_a_refused_status_edge_refuses_the_batch(store: Store) -> None:
    cancelled = await store.add('cancelled', status='cancelled')

    await _assert_refused(
        store, RowPatch(cancelled, metadata={'x_note': 1}, status='pending'), IllegalTransitionError, cancelled,
    )


async def test_a_store_refusal_refuses_the_batch(store: Store) -> None:
    rider = await store.add('rider')

    with store.fault(rider, REFUSE):
        await _assert_refused(store, RowPatch(rider, metadata={'x_note': 1}), sqlite3.IntegrityError, rider)


async def test_a_status_write_that_is_silently_lost_refuses_the_batch(store: Store) -> None:
    rider = await store.add('rider')

    with store.fault(rider, LOSE):
        await _assert_refused(store, RowPatch(rider, status='done'), Exception, rider)


@pytest.mark.parametrize(
    ('patch', 'named'),
    [
        ({'metadata': {'files': ['src/other.py']}}, 'files'),
        ({'clear_keys': frozenset({'files'})}, 'files'),
        ({'clear_keys': frozenset({'deferral'})}, 'deferral'),
        ({'clear_keys': frozenset({'cancel_reason'})}, 'cancel_reason'),
        ({'clear_keys': frozenset({'done_provenance'})}, 'done_provenance'),
        ({'clear_keys': frozenset({'defects'})}, 'defects'),
        ({'clear_keys': frozenset({'pending_since'})}, 'pending_since'),
    ],
    ids=['files-payload', 'files', 'deferral', 'cancel_reason', 'done_provenance', 'defects', 'pending_since'],
)
async def test_a_patch_of_a_key_it_does_not_own_is_refused(store: Store, patch: dict[str, Any], named: str) -> None:
    good, rider = await store.add('good'), await store.add('rider')
    before = await store.rows(good, rider)

    with pytest.raises(ValueError, match=named) as raised:
        await store.apply(RowPatch(good, metadata={'x_note': 1}), RowPatch(rider, **patch))

    assert str(rider) in str(raised.value)
    assert await store.rows(good, rider) == before


async def test_a_row_named_twice_is_refused(store: Store) -> None:
    rider = await store.add('rider')

    with pytest.raises(ValueError, match='twice'):
        await store.apply(RowPatch(rider, metadata={'x_note': 1}), RowPatch(rider, details='x'))


async def test_audit_fields_need_a_status_to_land_with() -> None:
    with pytest.raises(ValueError, match='lands no status'):
        RowPatch(7, audit_fields={'done_provenance': PROVENANCE})


async def test_a_payload_naming_a_status_owned_key_refuses_the_batch(store: Store) -> None:
    rider = await store.add('rider')

    await _assert_refused(
        store, RowPatch(rider, metadata={'cancel_reason': {'kind': 'x'}}), CancelReasonWriteAuthorityError, rider,
    )


async def test_a_status_write_lands_its_row_patches_with_it(store: Store) -> None:
    host = await store.add('host', {'x_items': ['a', 'b']}, details='Old details')
    rider = await store.add('rider', {'x_rider_of': host})

    result = await store.land(
        host,
        RowPatch(rider, clear_keys=frozenset({'x_rider_of'}), status='done', audit_fields={'done_provenance': PROVENANCE}),
        RowPatch(host, metadata={'x_items': ['a']}, details='New details'),
    )

    assert result['tasks'] == [{'taskId': str(host), 'oldStatus': 'pending', 'newStatus': 'done'}]
    host_row, rider_row = await store.rows(host, rider)
    assert (host_row['status'], host_row['details']) == ('done', 'New details')
    assert (host_row['metadata']['x_items'], host_row['metadata']['done_provenance']) == (['a'], PROVENANCE)
    assert rider_row['status'] == 'done'
    assert 'x_rider_of' not in rider_row['metadata']


async def test_a_refused_patch_leaves_the_host_where_it_was(store: Store) -> None:
    host, rider = await store.add('host'), await store.add('rider')
    before = await store.rows(host, rider)

    with store.fault(rider, REFUSE), pytest.raises(RowPatchError) as raised:
        await store.land(host, RowPatch(rider, metadata={'x_note': 1}))

    assert raised.value.task_id == rider
    assert await store.rows(host, rider) == before


async def test_a_lost_patch_is_not_answered_as_the_hosts_own_loss(store: Store) -> None:
    host, rider = await store.add('host'), await store.add('rider')

    with store.fault(rider, LOSE), pytest.raises(RowPatchError) as raised:
        await store.land(host, RowPatch(rider, status='done'))

    assert raised.value.task_id == rider
    assert (await store.row(host))['status'] == 'pending'


async def test_a_refused_host_write_leaves_every_patched_row(store: Store) -> None:
    host, rider = await store.add('host'), await store.add('rider')
    before = await store.rows(host, rider)

    with store.fault(host, REFUSE), pytest.raises(sqlite3.IntegrityError, match='refused'):
        await store.land(host, RowPatch(rider, status='done', audit_fields={'done_provenance': PROVENANCE}))

    assert await store.rows(host, rider) == before


async def test_a_lost_host_write_answers_as_before_and_leaves_every_patched_row(store: Store) -> None:
    host, rider = await store.add('host'), await store.add('rider')
    before = await store.rows(host, rider)

    with store.fault(host, LOSE):
        result = await store.land(host, RowPatch(rider, status='done', audit_fields={'done_provenance': PROVENANCE}))

    assert (result['success'], result['error'], result['task_id']) == (False, 'status_write_not_persisted', str(host))
    assert await store.rows(host, rider) == before


async def test_without_row_patches_a_status_write_is_what_it_was(store: Store) -> None:
    host = await store.add('host')

    result = await store.backend.set_status_and_stamp_audit(
        str(host), 'done', store.root, audit_fields={'done_provenance': PROVENANCE}, actor=ActorClass.HUMAN,
    )

    assert result == {
        'message': 'Successfully updated 1 task(s) to "done"',
        'tasks': [{'taskId': str(host), 'oldStatus': 'pending', 'newStatus': 'done'}],
    }
    assert (await store.row(host))['metadata']['done_provenance'] == PROVENANCE
