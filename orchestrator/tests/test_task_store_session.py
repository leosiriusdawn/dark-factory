"""AppliedWritesTaskStoreSession's update_task holds fused-memory's passthrough-only write-authority floor."""

from __future__ import annotations

import copy
import json

import pytest
from _task_store_session import AppliedWritesTaskStoreSession
from _write_authority_floor import (
    DONE_PROVENANCE_KEY,
    PASSTHROUGH_ONLY_REFUSALS,
    metadata_with_write_authority_records,
)
from shared.defects import DEFECTS_METADATA_KEY

from orchestrator.task_write import metadata_write_failure

pytestmark = pytest.mark.asyncio

HELD_KEYS = (DEFECTS_METADATA_KEY, DONE_PROVENANCE_KEY)


def _session_holding(key: str) -> AppliedWritesTaskStoreSession:
    metadata = {'files': ['old.py'], **metadata_with_write_authority_records(held=(key,))}
    return AppliedWritesTaskStoreSession([{'id': '10', 'status': 'in-progress', 'metadata': metadata}])


async def _update(session: AppliedWritesTaskStoreSession, metadata: dict) -> dict:
    return await session.call_tool('update_task', {
        'id': '10', 'metadata': json.dumps(metadata), 'metadata_mode': 'merge',
    })


@pytest.mark.parametrize('key', HELD_KEYS)
async def test_a_merge_carrying_an_unchanged_record_is_refused_and_leaves_the_row(key: str) -> None:
    session = _session_holding(key)
    seeded = copy.deepcopy(session.row('10')['metadata'])

    body = await _update(session, {**seeded, 'files': ['new.py']})

    failure = metadata_write_failure('10', body)
    assert failure is not None
    assert failure.rejection is not None
    assert failure.rejection['error'] == PASSTHROUGH_ONLY_REFUSALS[key][0]
    assert session.row('10')['metadata'] == seeded


@pytest.mark.parametrize('key', HELD_KEYS)
async def test_a_files_only_merge_lands_and_keeps_the_record(key: str) -> None:
    session = _session_holding(key)
    record = copy.deepcopy(session.row('10')['metadata'][key])

    body = await _update(session, {'files': ['new.py']})

    assert metadata_write_failure('10', body) is None
    stored = session.row('10')['metadata']
    assert stored['files'] == ['new.py']
    assert stored[key] == record
