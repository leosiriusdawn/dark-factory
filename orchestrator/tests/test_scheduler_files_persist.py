"""The blast-radius metadata.files persist lands on the stored row, keeping every other key."""

from __future__ import annotations

import copy
from typing import Any, NamedTuple

import pytest
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _task_store_session import AppliedWritesTaskStoreSession
from _write_authority_floor import DONE_PROVENANCE_KEY, metadata_with_write_authority_records
from shared.defects import DEFECTS_METADATA_KEY

from orchestrator.config import OrchestratorConfig
from orchestrator.module_charter import derive_modules
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.asyncio

_LOCK_DEPTH = 2
_CURRENT = ['10/src.py']

held_records = pytest.mark.parametrize(
    'held', [(DEFECTS_METADATA_KEY,), (DONE_PROVENANCE_KEY,)], ids=['defects', 'done_provenance'],
)


class _Rig(NamedTuple):
    scheduler: Scheduler
    session: AppliedWritesTaskStoreSession
    seeded: dict[str, Any]

    async def refine(self, persist_files: list[str]) -> bool:
        result = await self.scheduler.handle_blast_radius_expansion(
            '10',
            current=derive_modules(_CURRENT, _LOCK_DEPTH),
            needed=derive_modules(persist_files, _LOCK_DEPTH),
            persist_files=persist_files,
        )
        return result.applied

    def stored(self) -> dict[str, Any]:
        return self.session.row('10')['metadata']

    def assert_siblings_survive(self) -> None:
        stored = self.stored()
        for key, value in self.seeded.items():
            if key != 'files':
                assert stored.get(key) == value, f'{key} must survive the files persist; stored {stored!r}'


def _rig(schedulers: Schedulers, held: tuple[str, ...]) -> _Rig:
    seeded = {
        'files': list(_CURRENT),
        'memory_hints': {'entities': ['E1'], 'queries': ['q1']},
        '_causation_id': 'C1',
        **metadata_with_write_authority_records(held=held),
    }
    session = AppliedWritesTaskStoreSession([{
        'id': '10', 'title': 'Task 10', 'status': 'in-progress', 'priority': 'medium',
        'dependencies': [], 'metadata': copy.deepcopy(seeded),
    }])
    config = OrchestratorConfig(max_per_module=1, lock_depth=_LOCK_DEPTH)
    scheduler = schedulers.own(Scheduler(config, mcp_session=session))
    scheduler.finish_startup()
    assert scheduler.lock_table.try_acquire('10', derive_modules(_CURRENT, _LOCK_DEPTH))
    return _Rig(scheduler, session, seeded)


@pytest.mark.defect('followup:15367:11b4433908bc08fa')
@held_records
async def test_a_granted_shift_persists_only_the_refined_files(
    schedulers: Schedulers, held: tuple[str, ...],
) -> None:
    rig = _rig(schedulers, held)

    assert await rig.refine(['lib/other.py']) is True

    assert rig.stored()['files'] == ['lib/other.py']
    rig.assert_siblings_survive()


@pytest.mark.defect('followup:15367:11b4433908bc08fa')
@held_records
async def test_a_granted_pure_widen_persists_the_widened_files(
    schedulers: Schedulers, held: tuple[str, ...],
) -> None:
    rig = _rig(schedulers, held)

    assert await rig.refine(['10/src.py', 'lib/new.py']) is True

    assert set(rig.stored()['files']) == {'10/src.py', 'lib/new.py'}
    rig.assert_siblings_survive()


@pytest.mark.defect('followup:15367:11b4433908bc08fa')
@held_records
async def test_a_refused_acquire_requeues_with_the_refined_files(
    schedulers: Schedulers, held: tuple[str, ...],
) -> None:
    rig = _rig(schedulers, held)
    assert rig.scheduler.lock_table.try_acquire('20', derive_modules(['lib/other.py'], _LOCK_DEPTH))

    assert await rig.refine(['lib/other.py']) is False

    assert rig.session.row('10')['status'] == 'pending'
    assert rig.stored()['files'] == ['lib/other.py']
    rig.assert_siblings_survive()
