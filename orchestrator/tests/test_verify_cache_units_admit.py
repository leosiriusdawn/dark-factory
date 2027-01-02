"""The one admission sequence (units/admit.py): what a verify's complete session reports add to the
registry, citing the verify event that ran them (R2, R3, A8.8 row 9a)."""
from __future__ import annotations

from pathlib import Path

import pytest
from _verify_cache_test_units import NOW, PROGRAM, build, run, rust_unit
from _verify_cache_units_sessions import class_record, divergence, report, shared_path, unit_report

from orchestrator.verify_cache.units import admit, pins
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import store as units

RUST, INFRA = docs.TestUnitClass.RUST, docs.TestUnitClass.INFRA
K = docs.DivergenceKind
EVERY_CLASS = frozenset(docs.TestUnitClass)
_UNIT = rust_unit('beam::cantilever')
_OTHER = rust_unit('beam::plate')
_THIRD = rust_unit('beam::shell')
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
@pytest.mark.parametrize('state', list(docs.ClassState))
@pytest.mark.parametrize('kind', list(K))
async def test_every_divergence_evicts_and_pins_its_subject_in_log_and_in_on(
    store: units.TestUnitStore, kind: docs.DivergenceKind, state: docs.ClassState,
):
    await store.write_class_record(class_record(RUST, state))
    await _earlier(store, run(_UNIT), run(_OTHER))
    await store.record_builds((build(),), host='runner-0', evidence_event_id=7, run_id='earlier')
    subject = PROGRAM if kind is K.WRONG_BUILD else _UNIT

    await _admit(store, report(divergences=(divergence(kind, subject),)))

    left = {*await store.recordings([_UNIT, _OTHER]), *await store.build_recordings([PROGRAM])}
    assert left == {_UNIT, _OTHER, PROGRAM} - {subject}
    [pin] = await store.pins()
    assert (pin.subject, pin.divergence, pin.task) == (subject, kind, None)


@pytest.mark.asyncio
async def test_a_void_reports_eviction_comes_before_the_recordings_it_brings(store):
    await _earlier(store, run(_UNIT, ran_at=NOW.replace(hour=1)))

    await _admit(store, report(divergences=(shared_path(_UNIT),), recordings=(run(_UNIT),)))

    [recording] = (await store.recordings([_UNIT]))[_UNIT]
    assert recording.evidence_event_id == 42
    [pin] = await store.pins()
    assert pin.history == pins.PinHistory(diverged_at=NOW, recorded_at=NOW)


@pytest.mark.asyncio
async def test_a_pinned_unit_that_a_run_bore_out_is_noted_held_unless_any_report_says_it_diverged(
    store: units.TestUnitStore,
):
    cites = docs.Citation(1, 7)
    await store.record_divergences([divergence(K.MISSED_INPUT, unit) for unit in (_UNIT, _OTHER, _THIRD)])
    held = [
        unit_report(unit, reason=docs.DecisionReason.PINNED, cites=cites) for unit in (_UNIT, _OTHER)
    ]

    await _admit(
        store, report(units=(*held, unit_report(_THIRD, reason=docs.DecisionReason.PINNED))),
        report(host='ws-2', divergences=(divergence(K.UNSTABLE_OBSERVATIONS, _OTHER),)),
    )

    assert {pin.subject: pin.history.held_at for pin in await store.pins()} == {_UNIT: NOW, _OTHER: None, _THIRD: None}


@pytest.mark.asyncio
async def test_a_pinned_program_whose_build_held_is_noted_held_unless_any_report_calls_it_a_wrong_build(
    store: units.TestUnitStore,
):
    programs = tuple(f'fixture::{name}@debug' for name in ('held', 'wrong', 'unchecked'))
    await store.record_divergences([divergence(K.WRONG_BUILD, program) for program in programs])
    built = tuple(docs.ProgramTests(program, ()) for program in programs)

    await _admit(
        store, report(built=built, checked_builds=programs[:2]),
        report(host='ws-2', divergences=(divergence(K.WRONG_BUILD, programs[1]),)),
    )

    assert {pin.subject: pin.history.held_at for pin in await store.pins()} == dict(zip(programs, (NOW, None, None), strict=True))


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
async def test_an_incomplete_report_admits_evicts_and_pins_nothing(store):
    [earlier] = await _earlier(store, run(_UNIT))
    incomplete = report(
        recordings=(run(_OTHER),), builds=(build(),), divergences=(shared_path(_UNIT),),
        units=(unit_report(_UNIT, cites=earlier.citation, of_no_use_to_begin=True),), complete=False,
    )

    await _admit(store, incomplete)

    found = await store.recordings([_UNIT, _OTHER])
    assert set(found) == {_UNIT} and found[_UNIT][0].of_no_use_to_begin is False
    assert await store.build_recordings([PROGRAM]) == {}
    assert await store.pins() == ()


@pytest.mark.asyncio
async def test_no_report_opens_no_store(store):
    await _admit(store)

    assert not store.path.exists()
