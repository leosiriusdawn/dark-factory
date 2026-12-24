"""FakeMetadataBackend's own contract: one write-mode resolver, then the backend's per-mode blob semantics."""

from __future__ import annotations

import json

import pytest
from _workflow_helpers import FakeMetadataBackend
from shared.task_metadata_wire import WriteModeError

_SEED = {
    'memory_hints': {'entities': ['Scheduler'], 'queries': ['locking']},
    'files': ['src/a.py'],
}


def _seeded() -> FakeMetadataBackend:
    return FakeMetadataBackend({
        'memory_hints': dict(_SEED['memory_hints']),
        'files': list(_SEED['files']),
    })


@pytest.mark.asyncio
class TestAModeOutsideTheVocabularyIsRefused:
    async def test_the_refusal_names_the_mode_and_lands_before_any_record_or_mutation(self):
        backend = _seeded()

        decoded_wire_call = json.loads('{"metadata_mode": "shallow"}')

        with pytest.raises(WriteModeError) as excinfo:
            await backend.update_task('1', {'k': 'v'}, **decoded_wire_call)

        assert excinfo.value.code == 'invalid_metadata_mode'
        assert excinfo.value.value == 'shallow'
        assert backend.blob == _SEED
        assert backend.update_task_calls == []


@pytest.mark.asyncio
class TestEachModesBlobSemantics:
    async def test_merge_overwrites_supplied_keys_wholesale_and_keeps_omitted_ones(self):
        backend = _seeded()

        assert await backend.update_task(
            '1', {'memory_hints': {'entities': ['stub']}}, metadata_mode='merge',
        )

        assert backend.blob == {
            'memory_hints': {'entities': ['stub']},
            'files': ['src/a.py'],
        }

    async def test_replace_replaces_the_whole_blob(self):
        backend = _seeded()

        assert await backend.update_task('1', {'files': ['src/b.py']}, metadata_mode='replace')

        assert backend.blob == {'files': ['src/b.py']}

    async def test_additive_unions_nested_lists_and_keeps_the_untouched_nested_key(self):
        backend = _seeded()

        assert await backend.update_task(
            '1', {'memory_hints': {'entities': ['ModuleLockTable']}}, metadata_mode='additive',
        )

        assert backend.blob == {
            'memory_hints': {
                'entities': ['Scheduler', 'ModuleLockTable'],
                'queries': ['locking'],
            },
            'files': ['src/a.py'],
        }


@pytest.mark.asyncio
async def test_a_landed_write_is_recorded_with_its_mode():
    backend = _seeded()

    await backend.update_task('1', {'k': 'v'}, metadata_mode='merge')

    assert backend.update_task_calls == [
        {'task_id': '1', 'metadata': {'k': 'v'}, 'metadata_mode': 'merge'},
    ]
