"""FakeMetadataBackend's own contract: one write-mode resolver, then the backend's per-mode blob semantics."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path

import pytest
from _workflow_helpers import FakeMetadataBackend
from _write_authority_floor import PASSTHROUGH_ONLY_REFUSALS, metadata_with_write_authority_records
from shared.defects import DEFECT_TEST_RETIREMENTS_METADATA_KEY, DEFECTS_METADATA_KEY
from shared.task_metadata_wire import WriteModeError

from orchestrator.task_write import MetadataWriteFailed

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

        with pytest.raises(WriteModeError) as excinfo:
            await backend.update_task('1', {'k': 'v'}, metadata_mode='shallow')

        assert excinfo.value.code == 'invalid_metadata_mode'
        assert excinfo.value.value == 'shallow'
        assert backend.blob == _SEED
        assert backend.update_task_calls == []


@pytest.mark.asyncio
class TestEachModesBlobSemantics:
    async def test_merge_overwrites_supplied_keys_wholesale_and_keeps_omitted_ones(self):
        backend = _seeded()

        await backend.update_task(
            '1', {'memory_hints': {'entities': ['stub']}}, metadata_mode='merge',
        )

        assert backend.blob == {
            'memory_hints': {'entities': ['stub']},
            'files': ['src/a.py'],
        }

    async def test_replace_replaces_the_whole_blob(self):
        backend = _seeded()

        await backend.update_task('1', {'files': ['src/b.py']}, metadata_mode='replace')

        assert backend.blob == {'files': ['src/b.py']}

    async def test_additive_unions_nested_lists_and_keeps_the_untouched_nested_key(self):
        backend = _seeded()

        await backend.update_task(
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



def _seeded_with_records() -> FakeMetadataBackend:
    return FakeMetadataBackend(metadata_with_write_authority_records())


def _without_defects(blob: dict) -> dict:
    return {key: value for key, value in blob.items() if key != DEFECTS_METADATA_KEY}


def _with_another_done_provenance_commit(blob: dict) -> dict:
    return {**blob, 'done_provenance': {**blob['done_provenance'], 'commit': '0' * 40}}


def _with_retirements_added(blob: dict) -> dict:
    return {**blob, DEFECT_TEST_RETIREMENTS_METADATA_KEY: []}


@pytest.mark.asyncio
class TestWriteAuthorityFloor:
    @pytest.mark.parametrize(('key', 'code'), [
        (DEFECTS_METADATA_KEY, 'defect_records_via_update_task'),
        ('done_provenance', 'done_provenance_via_update_task'),
    ])
    @pytest.mark.parametrize('mode', ['merge', 'additive'])
    async def test_an_unchanged_echo_of_a_stored_record_is_refused_outside_replace(
        self, key, code, mode,
    ):
        backend = _seeded_with_records()
        stored = copy.deepcopy(backend.blob)
        payload = {key: copy.deepcopy(stored[key])}

        with pytest.raises(MetadataWriteFailed) as excinfo:
            await backend.update_task('1', payload, metadata_mode=mode)

        assert code in excinfo.value.reason
        assert backend.blob == stored
        assert backend.update_task_calls == [
            {'task_id': '1', 'metadata': payload, 'metadata_mode': mode},
        ]

    @pytest.mark.parametrize('mode', ['merge', 'additive'])
    async def test_carrying_defect_test_retirements_is_refused_outside_replace(self, mode):
        backend = _seeded_with_records()
        stored = copy.deepcopy(backend.blob)

        with pytest.raises(MetadataWriteFailed) as excinfo:
            await backend.update_task(
                '1', {DEFECT_TEST_RETIREMENTS_METADATA_KEY: []}, metadata_mode=mode,
            )

        assert 'defect_records_via_update_task' in excinfo.value.reason
        assert backend.blob == stored
        assert len(backend.update_task_calls) == 1

    async def test_a_merge_omitting_the_records_lands_and_keeps_them(self):
        backend = _seeded_with_records()
        stored = copy.deepcopy(backend.blob)

        await backend.update_task('1', {'retry_ledger': {'n': 1}}, metadata_mode='merge')

        assert (await backend.get_task('1'))['metadata'] == {**stored, 'retry_ledger': {'n': 1}}

    async def test_a_replace_carrying_the_records_exactly_as_stored_lands(self):
        backend = _seeded_with_records()
        payload = {**copy.deepcopy(backend.blob), 'files': ['src/b.py']}

        await backend.update_task('1', json.dumps(payload), metadata_mode='replace')

        assert backend.blob == payload

    @pytest.mark.parametrize(('move', 'code'), [
        pytest.param(_without_defects, 'defect_records_via_update_task', id='drop'),
        pytest.param(
            _with_another_done_provenance_commit, 'done_provenance_via_update_task', id='change',
        ),
        pytest.param(_with_retirements_added, 'defect_records_via_update_task', id='add'),
    ])
    async def test_a_replace_that_moves_a_record_is_refused_with_its_code(self, move, code):
        backend = _seeded_with_records()
        stored = copy.deepcopy(backend.blob)

        with pytest.raises(MetadataWriteFailed) as excinfo:
            await backend.update_task('1', move(copy.deepcopy(stored)), metadata_mode='replace')

        assert code in excinfo.value.reason
        assert backend.blob == stored


def test_the_floor_mirrors_the_key_set_fused_memory_refuses():
    """The floor's key table is a hand copy of fused-memory's, so a key added there must fail here.

    The backend module is loaded by path from this worktree, as
    ``test_memory_recall.py::TestOriginTagKeyDriftGuard`` loads its stamper, so
    the comparison is this branch's table against this branch's copy.
    """
    backend_module = (
        Path(__file__).resolve().parents[2]
        / 'fused-memory' / 'src' / 'fused_memory' / 'backends' / 'sqlite_task_backend.py'
    )
    if not backend_module.exists():
        pytest.skip(f'fused-memory sibling package not present at {backend_module}')
    spec = importlib.util.spec_from_file_location('_fm_sqlite_task_backend', backend_module)
    assert spec is not None and spec.loader is not None
    loaded = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(loaded)
    except ImportError as exc:
        pytest.skip(f'fused-memory not importable in this environment: {exc}')

    refused = loaded.PASSTHROUGH_ONLY_METADATA_KEYS
    modelled = frozenset(PASSTHROUGH_ONLY_REFUSALS)
    assert refused == modelled, (
        'fused-memory refuses a different passthrough-only key set than '
        '_write_authority_floor.PASSTHROUGH_ONLY_REFUSALS models; add each missing key, '
        f'with its refusal code, to the floor. refused={sorted(refused)} modelled={sorted(modelled)}'
    )
