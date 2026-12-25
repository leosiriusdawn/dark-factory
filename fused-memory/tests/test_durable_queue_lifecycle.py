"""DurableWriteQueue's lifecycle: initialize() opens the store, start() runs it.

PRD S26 boundary rows 5, 5b and 7 at the queue layer.  Before start() the queue
only persists: enqueue, enqueue_batch and replay_dead return ids or counts and
leave their rows pending, and an in_flight row left by a dead process stays
in_flight.  start() is the one call that flips in_flight rows to pending and
starts workers.  "No worker" is observed through asyncio task names, and the
execute double never being awaited.

PRD ε row 17 (plans/fm-cross-process-identity-exclusion-prd.md): start() also
writes the served stamp, naming the process that serves the folder, which
served() reads back after initialize() alone.
"""

import asyncio
import contextlib
import os
import sqlite3
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _fm_helpers import durable_queue_worker_tasks, make_retry_budget_queue, seed_queue_store
from _fm_polling import poll_until, poll_until_stable
from _queued_write_fixtures import envelope, episode_write
from shared import process_identity

from fused_memory.services.durable_queue import DurableWriteQueue
from fused_memory.services.queue_served_stamp import ServedStamp, ServedStampMalformed

GROUP = 'lifecycle'


async def _counts(queue: DurableWriteQueue) -> dict[str, int]:
    return (await queue.get_stats())['counts']


async def _settled_counts(queue: DurableWriteQueue) -> dict[str, int]:
    return await poll_until_stable(lambda: _counts(queue), settle=0.3)


@pytest.fixture
def execute() -> AsyncMock:
    return AsyncMock(return_value=None)


@pytest_asyncio.fixture
async def opened(tmp_path, execute):
    await seed_queue_store(tmp_path / 'queue', pending=2, in_flight=1, dead=1, group_id=GROUP)
    queue = make_retry_budget_queue(tmp_path, execute)
    await queue.initialize()
    yield queue
    await queue.close()


@pytest.mark.asyncio
async def test_initialize_recovers_nothing_and_starts_no_worker(opened, execute):
    counts = await _settled_counts(opened)

    assert counts == {'pending': 2, 'in_flight': 1, 'dead': 1}
    assert execute.await_count == 0
    assert durable_queue_worker_tasks() == []
    assert opened.started is False


@pytest.mark.asyncio
async def test_writes_before_start_only_persist(opened, execute):
    item_id = await opened.enqueue(episode_write(envelope=envelope(group_id=GROUP)))
    batch_ids = await opened.enqueue_batch([
        (episode_write(envelope=envelope(group_id=GROUP), name='batch-a'), None),
        (episode_write(envelope=envelope(group_id='other'), name='batch-b'), None),
    ])
    replayed = await opened.replay_dead()

    assert isinstance(item_id, int)
    assert len(batch_ids) == 2
    assert replayed == 1
    assert await _settled_counts(opened) == {'pending': 6, 'in_flight': 1}
    assert (await opened.get_stats())['oldest_pending_age_seconds'] is not None
    assert execute.await_count == 0
    assert durable_queue_worker_tasks() == []


async def _completed(queue: DurableWriteQueue, rows: int) -> bool:
    return (await _counts(queue)).get('completed', 0) >= rows


def _executed_names(execute: AsyncMock) -> list[str]:
    return sorted(call.args[0].name for call in execute.await_args_list)


@pytest.mark.asyncio
async def test_start_recovers_in_flight_rows_and_drains(opened, execute):
    await opened.start()

    assert opened.started is True
    await poll_until(lambda: _completed(opened, 3))
    assert await _settled_counts(opened) == {'completed': 3, 'dead': 1}
    assert _executed_names(execute) == ['in_flight-0', 'pending-0', 'pending-1']


@pytest.mark.asyncio
async def test_start_is_idempotent(opened, execute):
    await opened.start()
    workers = set(durable_queue_worker_tasks())
    await opened.start()

    assert set(durable_queue_worker_tasks()) == workers
    await poll_until(lambda: _completed(opened, 3))
    assert await _settled_counts(opened) == {'completed': 3, 'dead': 1}
    assert _executed_names(execute) == ['in_flight-0', 'pending-0', 'pending-1']


@pytest.mark.asyncio
async def test_concurrent_starts_recover_and_run_each_row_once(opened, execute):
    await asyncio.gather(*(opened.start() for _ in range(5)))

    assert len(durable_queue_worker_tasks()) == 1
    await poll_until(lambda: _completed(opened, 3))
    assert await _settled_counts(opened) == {'completed': 3, 'dead': 1}
    assert _executed_names(execute) == ['in_flight-0', 'pending-0', 'pending-1']


@pytest.mark.asyncio
async def test_start_before_initialize_names_initialize(tmp_path):
    queue = make_retry_budget_queue(tmp_path, AsyncMock())

    with pytest.raises(RuntimeError, match=r'initialize\(\)'):
        await queue.start()


@pytest.mark.asyncio
async def test_start_after_close_names_close(tmp_path):
    queue = make_retry_budget_queue(tmp_path, AsyncMock())
    await queue.initialize()
    await queue.close()

    with pytest.raises(RuntimeError, match=r'close\(\)'):
        await queue.start()


# -- PRD ε row 17: the served stamp ------------------------------------------

#: The fixed instant the stamped queues' clock reads.
SERVED_AT_EPOCH = 1_765_800_000.0


@pytest.fixture
def linked_folder(tmp_path):
    """A queue folder reached through a symlink, so the stamp's realpath is observable."""
    real = tmp_path / 'queue-real'
    real.mkdir()
    link = tmp_path / 'queue-link'
    link.symlink_to(real, target_is_directory=True)
    return link


def _stamped_queue(tmp_path, folder) -> DurableWriteQueue:
    return make_retry_budget_queue(
        tmp_path, AsyncMock(return_value=None), data_dir=folder, clock=lambda: SERVED_AT_EPOCH,
    )


@pytest.mark.asyncio
async def test_a_folder_never_started_has_no_stamp(tmp_path, linked_folder):
    queue = _stamped_queue(tmp_path, linked_folder)
    await queue.initialize()
    try:
        assert await queue.served() is None
    finally:
        await queue.close()


@pytest.mark.asyncio
async def test_start_stamps_this_process_and_the_folders_realpath(tmp_path, linked_folder):
    queue = _stamped_queue(tmp_path, linked_folder)
    await queue.initialize()
    try:
        await queue.start()
        stamp = await queue.served()
    finally:
        await queue.close()

    assert isinstance(stamp, ServedStamp)
    assert stamp.process == process_identity.capture(os.getpid())
    assert stamp.data_dir == os.path.realpath(linked_folder)
    assert stamp.data_dir == str((tmp_path / 'queue-real').resolve())
    assert stamp.served_at == datetime.fromtimestamp(SERVED_AT_EPOCH, UTC)


@pytest.mark.asyncio
async def test_the_stamp_outlives_the_serving_queue(tmp_path, linked_folder):
    serving = _stamped_queue(tmp_path, linked_folder)
    await serving.initialize()
    await serving.start()
    stamped = await serving.served()
    await serving.close()

    reader = _stamped_queue(tmp_path, linked_folder)
    await reader.initialize()
    try:
        assert await reader.served() == stamped
        assert reader.started is False
    finally:
        await reader.close()


@pytest.mark.asyncio
async def test_a_malformed_stamp_is_refused_by_name(tmp_path, linked_folder):
    queue = _stamped_queue(tmp_path, linked_folder)
    await queue.initialize()
    await queue.close()
    with contextlib.closing(sqlite3.connect(linked_folder / 'write_queue.db')) as db, db:
        db.execute("INSERT INTO queue_meta (key, value) VALUES ('served_by', 'not json')")

    reopened = _stamped_queue(tmp_path, linked_folder)
    await reopened.initialize()
    try:
        with pytest.raises(ServedStampMalformed, match='served_by'):
            await reopened.served()
    finally:
        await reopened.close()
