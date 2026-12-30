"""The one admission sequence (units/admit.py): what a verify's complete session reports add to the
registry, citing the verify event that ran them (R2, R3, A8.8 row 9a)."""
from __future__ import annotations

from pathlib import Path

import pytest
from _verify_cache_test_units import NOW, PROGRAM, build, run, rust_unit
from _verify_cache_units_sessions import report, shared_path, unit_report

from orchestrator.verify_cache.units import admit
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import store as units

RUST, INFRA = docs.TestUnitClass.RUST, docs.TestUnitClass.INFRA
EVERY_CLASS = frozenset(docs.TestUnitClass)
_UNIT = rust_unit('beam::cantilever')
_OTHER = rust_unit('beam::plate')
_SCRIPT = 'scripts/check.sh'


@pytest.fixture
def store(tmp_path: Path) -> units.TestUnitStore:
    return units.TestUnitStore(tmp_path / 'verify_cache.db', clock=lambda: NOW)


async def _admit(
    store: units.TestUnitStore, *reports: docs.SessionReport, classes: frozenset[docs.TestUnitClass] = EVERY_CLASS,
) -> None:
    await admit.admit_reports(store, reports, evidence_event_id=42, run_id='verify-run-9', classes=classes)


async def _earlier(store: units.TestUnitStore, *runs: docs.RecordedRun) -> tuple[units.TestUnitRecording, ...]:
    return await store.record_runs(runs, host='runner-0', evidence_event_id=7, run_id='earlier')


@pytest.mark.asyncio
async def test_runs_and_builds_are_recorded_citing_the_event_and_run_with_each_reports_host(store):
    await _admit(
        store, report(host='ws-1', recordings=(run(_UNIT),), builds=(build(),)),
        report(host='ws-2', recordings=(run(_SCRIPT, unit_class=INFRA),)),
    )

    found = await store.recordings([_UNIT, _SCRIPT])
    assert [(recording.host, recording.evidence_event_id, recording.run_id) for recording in found[_UNIT]] == [
        ('ws-1', 42, 'verify-run-9'),
    ]
    assert [recording.host for recording in found[_SCRIPT]] == ['ws-2']
    [built] = (await store.build_recordings([PROGRAM]))[PROGRAM]
    assert (built.host, built.evidence_event_id, built.run_id) == ('ws-1', 42, 'verify-run-9')


@pytest.mark.asyncio
async def test_a_shared_path_divergence_evicts_its_unit_and_no_other(store):
    await _earlier(store, run(_UNIT), run(_OTHER))
    missed = docs.Divergence(docs.DivergenceKind.MISSED_INPUT, _OTHER, RUST, None, None)

    await _admit(store, report(divergences=(shared_path(_UNIT), missed)))

    assert set(await store.recordings([_UNIT, _OTHER])) == {_OTHER}


@pytest.mark.asyncio
async def test_a_void_reports_eviction_comes_before_the_recordings_it_brings(store):
    await _earlier(store, run(_UNIT, ran_at=NOW.replace(hour=1)))

    await _admit(store, report(divergences=(shared_path(_UNIT),), recordings=(run(_UNIT),)))

    [recording] = (await store.recordings([_UNIT]))[_UNIT]
    assert recording.evidence_event_id == 42


@pytest.mark.asyncio
async def test_the_citations_of_no_use_to_begin_are_marked(store):
    marked, _ = await _earlier(store, run(_UNIT), run(_OTHER))
    differed = unit_report(_UNIT, cites=marked.citation, of_no_use_to_begin=True)

    await _admit(store, report(units=(differed,)))

    found = await store.recordings([_UNIT, _OTHER])
    assert (found[_UNIT][0].of_no_use_to_begin, found[_OTHER][0].of_no_use_to_begin) == (True, False)


@pytest.mark.asyncio
async def test_runs_and_builds_of_a_class_not_given_are_skipped(store):
    await _admit(
        store, report(recordings=(run(_UNIT), run(_SCRIPT, unit_class=INFRA)), builds=(build(),)),
        classes=frozenset({INFRA}),
    )

    assert set(await store.recordings([_UNIT, _SCRIPT])) == {_SCRIPT}
    assert await store.build_recordings([PROGRAM]) == {}


@pytest.mark.asyncio
async def test_an_incomplete_report_admits_nothing(store):
    [earlier] = await _earlier(store, run(_UNIT))
    incomplete = report(
        recordings=(run(_OTHER),), builds=(build(),), divergences=(shared_path(_UNIT),),
        units=(unit_report(_UNIT, cites=earlier.citation, of_no_use_to_begin=True),), complete=False,
    )

    await _admit(store, incomplete)

    found = await store.recordings([_UNIT, _OTHER])
    assert set(found) == {_UNIT} and found[_UNIT][0].of_no_use_to_begin is False
    assert await store.build_recordings([PROGRAM]) == {}


@pytest.mark.asyncio
async def test_no_report_opens_no_store(store):
    await _admit(store)

    assert not store.path.exists()
