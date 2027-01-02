"""The test-unit cache's tables in the verify-cache registry (plans/verify-result-cache-prd-a8-recorded-runs.md, leaf A, task 15444)."""

from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _verify_cache_test_units import NOW, OBSERVATIONS, PROGRAM, build, run, rust_unit
from _verify_cache_units_sessions import (
    class_record,
    divergence,
    report,
    reported,
    unit_report,
    verify_record,
)

from orchestrator.verify_cache import keys, registry
from orchestrator.verify_cache.recording import RECORDING_MAX_AGE
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import parts, pins, state
from orchestrator.verify_cache.units import store as units
from orchestrator.verify_cache.units.verify_record import LegSession, OffReason
from orchestrator.verify_evidence import Leg, UnitTier

RUST = docs.TestUnitClass.RUST
INFRA = docs.TestUnitClass.INFRA
MISSED_INPUT = docs.DivergenceKind.MISSED_INPUT
WRONG_BUILD = docs.DivergenceKind.WRONG_BUILD
OTHER_PROGRAM = 'reify-core::lib@debug'
_PAST_ONE_QUERYS_NAMES = 501


def _store(path: Path, now: datetime = NOW) -> units.TestUnitStore:
    return units.TestUnitStore(path, clock=lambda: now)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / 'verify_cache.db'


@pytest.fixture
def store(db_path: Path) -> units.TestUnitStore:
    return _store(db_path)


async def _record(store: units.TestUnitStore, *runs: docs.RecordedRun, event: int = 7) -> tuple[units.TestUnitRecording, ...]:
    return await store.record_runs(runs, host='runner-1', evidence_event_id=event, run_id='run-1')


async def _record_build(store: units.TestUnitStore, *builds: docs.RecordedBuild) -> tuple[units.BuildRecording, ...]:
    return await store.record_builds(builds, host='runner-1', evidence_event_id=7, run_id='run-1')


def _execute(db_path: Path, statement: str, parameters: tuple[object, ...] = ()) -> list[tuple[Any, ...]]:
    """*statement* on the registry file itself, as a hand edit or an inspection would run it."""
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            return conn.execute(statement, parameters).fetchall()
    finally:
        conn.close()


def _contents(db_path: Path) -> int:
    [(count,)] = _execute(db_path, 'SELECT COUNT(*) FROM test_unit_contents')
    return count


_PIN = pins.Pin(
    subject_kind=pins.PinSubject.TEST_UNIT, subject=rust_unit('beam::cantilever'), unit_class=RUST,
    divergence=docs.DivergenceKind.MISSED_INPUT, task=pins.TaskRef('dark_factory', 15451), pinned_at=NOW,
)


def _pin(**changes: object) -> pins.Pin:
    """The pin of one missed input, with *changes* applied in one construction."""
    return dataclasses.replace(_PIN, **changes)


class TestRecordings:
    @pytest.mark.asyncio
    async def test_a_recorded_run_round_trips_with_its_times_host_and_citation(self, store):
        [recorded] = await _record(store, run(cpu_seconds=0.75), event=42)

        found = await store.recordings([recorded.run.test_unit])

        assert found == {recorded.run.test_unit: (recorded,)}
        assert recorded.run == run(cpu_seconds=0.75)
        assert (recorded.run.cpu_seconds, recorded.run.wall_seconds) == (0.75, 1.5)
        assert (recorded.host, recorded.evidence_event_id, recorded.run_id) == ('runner-1', 42, 'run-1')
        assert recorded.recorded_at == NOW
        assert recorded.citation == docs.Citation(recorded.recording_id, 42)

    @pytest.mark.asyncio
    async def test_reads_return_only_the_asked_units_most_recent_run_first(self, store):
        unit, other = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        older, newer = run(unit, ran_at=NOW - timedelta(hours=2)), run(unit, ran_at=NOW - timedelta(hours=1))
        await _record(store, older, newer, run(other))

        found = await store.recordings([unit, rust_unit('beam::unrecorded')])

        assert list(found) == [unit]
        assert [recording.run for recording in found[unit]] == [newer, older]

    @pytest.mark.asyncio
    async def test_an_empty_batch_records_nothing_and_opens_no_store(self, store, db_path):
        assert await _record(store) == ()
        assert not db_path.exists()

    @pytest.mark.asyncio
    async def test_recordings_sharing_observations_survive_the_eviction_of_either(self, store):
        unit, other = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        await _record(store, run(unit), run(other))

        await store.record_divergences([divergence(MISSED_INPUT, unit)])

        assert [recording.run.observations for recording in (await store.recordings([other]))[other]] == [OBSERVATIONS]

    @pytest.mark.asyncio
    async def test_a_unit_asked_for_past_one_querys_names_comes_back_once(self, store):
        [recorded] = await _record(store, run())

        found = await store.recordings([recorded.run.test_unit] * _PAST_ONE_QUERYS_NAMES)

        assert found == {recorded.run.test_unit: (recorded,)}

    @pytest.mark.asyncio
    async def test_more_units_than_one_query_names_are_read_and_evicted(self, store):
        many = [rust_unit(f'case_{index}') for index in range(_PAST_ONE_QUERYS_NAMES)]
        await _record(store, *(run(unit) for unit in many))

        found = await store.recordings(many)
        await store.record_divergences(divergence(MISSED_INPUT, unit) for unit in many)

        assert list(found) == many
        assert await store.recordings(many) == {}

    @pytest.mark.asyncio
    async def test_a_recording_of_each_class_is_kept_apart(self, store):
        await _record(store, run(), run('scripts/check.sh', unit_class=INFRA))

        found = await store.recordings(['scripts/check.sh'])

        assert found['scripts/check.sh'][0].run.unit_class is INFRA


class TestExpiry:
    @pytest.mark.asyncio
    async def test_a_recording_older_than_the_max_age_is_not_read(self, store):
        unit = rust_unit('beam::cantilever')
        await _record(store, run(unit, ran_at=NOW - RECORDING_MAX_AGE - timedelta(seconds=1)))

        assert await store.recordings([unit]) == {}

    @pytest.mark.asyncio
    async def test_a_recording_exactly_the_max_age_old_is_read(self, store):
        unit = rust_unit('beam::cantilever')
        await _record(store, run(unit, ran_at=NOW - RECORDING_MAX_AGE))

        assert len((await store.recordings([unit]))[unit]) == 1

    @pytest.mark.asyncio
    async def test_an_admitting_write_deletes_expired_recordings(self, db_path):
        unit, later = rust_unit('beam::cantilever'), NOW + RECORDING_MAX_AGE + timedelta(days=1)
        await _record(_store(db_path), run(unit))

        await _record(_store(db_path, later), run(rust_unit('beam::plate'), ran_at=later))

        assert await _store(db_path).recordings([unit]) == {}

    @pytest.mark.asyncio
    async def test_an_admitting_write_deletes_expired_build_recordings(self, db_path):
        later = NOW + RECORDING_MAX_AGE + timedelta(days=1)
        await _store(db_path).record_builds([build()], host='runner-1', evidence_event_id=7, run_id='run-1')

        await _store(db_path, later).record_builds(
            [build(OTHER_PROGRAM, built_at=later)], host='runner-1', evidence_event_id=8, run_id='run-2',
        )

        assert await _store(db_path).build_recordings([PROGRAM]) == {}

    @pytest.mark.asyncio
    async def test_prune_deletes_and_counts_what_has_expired(self, db_path):
        await _record(_store(db_path), run(), run(rust_unit('beam::plate'), ran_at=NOW + timedelta(days=10)))
        await _store(db_path).record_builds([build()], host='runner-1', evidence_event_id=7, run_id='run-1')

        pruned = await _store(db_path, NOW + RECORDING_MAX_AGE + timedelta(days=1)).prune()

        assert pruned == units.PrunedTestUnits(recordings=1, builds=1)
        assert await _store(db_path).recordings([rust_unit('beam::cantilever')]) == {}
        assert await _store(db_path).recordings([rust_unit('beam::plate')]) != {}


class TestBuilds:
    @pytest.mark.asyncio
    async def test_a_build_recording_round_trips(self, store):
        [recorded] = await store.record_builds([build()], host='runner-1', evidence_event_id=9, run_id='run-1')

        found = await store.build_recordings([PROGRAM, OTHER_PROGRAM])

        assert found == {PROGRAM: (recorded,)}
        assert recorded.build == build()
        assert (recorded.host, recorded.evidence_event_id) == ('runner-1', 9)

    @pytest.mark.asyncio
    async def test_one_program_keeps_a_build_recording_per_selection(self, store):
        await store.record_builds(
            [build(selection='sel-1'), build(selection='sel-2')], host='runner-1', evidence_event_id=9, run_id='r',
        )

        found = await store.build_recordings([PROGRAM])

        assert sorted(recording.build.selection for recording in found[PROGRAM]) == ['sel-1', 'sel-2']

    @pytest.mark.asyncio
    async def test_evicting_a_program_removes_every_build_recording_of_it_and_no_other(self, store):
        await store.record_builds(
            [build(selection='sel-1'), build(selection='sel-2'), build(OTHER_PROGRAM)],
            host='runner-1', evidence_event_id=9, run_id='r',
        )

        await store.record_divergences([divergence(WRONG_BUILD, PROGRAM)])

        assert list(await store.build_recordings([PROGRAM, OTHER_PROGRAM])) == [OTHER_PROGRAM]

    @pytest.mark.asyncio
    async def test_a_program_asked_for_past_one_querys_names_comes_back_once(self, store):
        [recorded] = await _record_build(store, build())

        assert await store.build_recordings([PROGRAM] * _PAST_ONE_QUERYS_NAMES) == {PROGRAM: (recorded,)}


class TestEviction:
    @pytest.mark.asyncio
    async def test_evicting_a_unit_removes_all_its_recordings_and_no_other(self, store):
        unit, other = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        await _record(store, run(unit), run(unit, ran_at=NOW - timedelta(hours=1)), run(other))

        await store.record_divergences([divergence(MISSED_INPUT, unit)])

        assert list(await store.recordings([unit, other])) == [other]

    @pytest.mark.asyncio
    async def test_evicting_an_unrecorded_unit_removes_nothing(self, store):
        [recorded] = await _record(store, run())

        await store.record_divergences([divergence(MISSED_INPUT, 'scripts/never.sh', INFRA)])

        assert await store.recordings([recorded.run.test_unit]) == {recorded.run.test_unit: (recorded,)}

    @pytest.mark.asyncio
    @pytest.mark.parametrize('deletion', ['evict', 'prune'])
    async def test_no_content_outlives_the_last_row_that_refers_to_it(self, db_path, deletion):
        test_units = [rust_unit('beam::cantilever'), rust_unit('beam::plate')]
        await _record(_store(db_path), *(run(unit) for unit in test_units))
        await _record_build(_store(db_path), build())
        assert _contents(db_path) > 0

        if deletion == 'evict':
            await _store(db_path).record_divergences(
                [*(divergence(MISSED_INPUT, unit) for unit in test_units), divergence(WRONG_BUILD, PROGRAM)],
            )
        else:
            await _store(db_path, NOW + RECORDING_MAX_AGE + timedelta(days=1)).prune()

        assert _contents(db_path) == 0


class TestAdmission:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('kind', ['runs', 'builds'])
    @pytest.mark.parametrize(('provenance', 'named'), [
        ({'evidence_event_id': 0}, 'evidence_event_id'),
        ({'host': ''}, 'host'),
        ({'run_id': ''}, 'run_id'),
    ])
    async def test_an_admission_without_its_provenance_is_refused_before_the_store_opens(
        self, store, db_path, kind, provenance, named,
    ):
        arguments = {'host': 'runner-1', 'evidence_event_id': 7, 'run_id': 'run-1', **provenance}

        with pytest.raises(ValueError, match=named):
            if kind == 'runs':
                await store.record_runs([run()], **arguments)
            else:
                await store.record_builds([build()], **arguments)

        assert not db_path.exists()

    @pytest.mark.asyncio
    async def test_a_naive_clock_is_refused_before_the_store_opens(self, db_path):
        with pytest.raises(ValueError, match='recorded_at'):
            await _record(_store(db_path, NOW.replace(tzinfo=None)), run())

        assert not db_path.exists()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('column', 'value'), [('evidence_event_id', 0), ('host', ''), ('run_id', '')])
    async def test_a_recording_row_without_its_provenance_is_a_registry_error_naming_it(
        self, store, db_path, column, value,
    ):
        [recorded] = await _record(store, run())
        _execute(db_path, f'UPDATE test_unit_recordings SET {column} = ?', (value,))

        with pytest.raises(registry.RegistryError, match=column):
            await store.recordings([recorded.run.test_unit])

    @pytest.mark.asyncio
    async def test_a_build_row_with_a_variable_that_is_not_text_is_a_registry_error(self, store, db_path):
        await _record_build(store, build())
        _execute(db_path, 'UPDATE test_unit_builds SET input_env = ?', ('{"RUSTFLAGS": 5}',))

        with pytest.raises(registry.RegistryError, match='RUSTFLAGS'):
            await store.build_recordings([PROGRAM])

    @pytest.mark.asyncio
    @pytest.mark.parametrize('content', ['command', 'launch', 'observations'])
    async def test_a_recording_whose_content_row_is_gone_is_a_registry_error_naming_it(self, store, db_path, content):
        [recorded] = await _record(store, run())
        _execute(db_path, f'DELETE FROM test_unit_contents WHERE digest = (SELECT {content} FROM test_unit_recordings)')

        for read in (store.recordings([recorded.run.test_unit]), store.snapshot()):
            with pytest.raises(registry.RegistryError, match='test_unit_contents') as caught:
                await read
            assert f'recording {recorded.recording_id} ' in str(caught.value), str(caught.value)

    @pytest.mark.asyncio
    async def test_a_build_recording_whose_inputs_row_is_gone_is_a_registry_error_naming_it(self, store, db_path):
        [recorded] = await _record_build(store, build())
        _execute(db_path, 'DELETE FROM test_unit_contents WHERE digest = (SELECT inputs FROM test_unit_builds)')

        with pytest.raises(registry.RegistryError, match='test_unit_contents') as caught:
            await store.build_recordings([PROGRAM])
        assert f'build recording {recorded.build_id} ' in str(caught.value), str(caught.value)

    def test_a_recording_citing_no_verify_event_cannot_be_built(self):
        with pytest.raises(ValueError, match='evidence_event_id'):
            units.TestUnitRecording(1, run(), 'runner-1', 0, 'run-1', NOW)


class TestPins:
    @pytest.mark.asyncio
    async def test_a_pin_written_is_read_by_a_fresh_store(self, db_path):
        await _store(db_path).write_pin(_pin())

        assert await _store(db_path).pins() == (_pin(),)

    @pytest.mark.asyncio
    async def test_writing_a_pin_of_the_same_subject_replaces_it(self, store):
        await store.write_pin(_pin(task=None))
        await store.write_pin(_pin(task=pins.TaskRef('reify', 12999)))

        assert await store.pins() == (_pin(task=pins.TaskRef('reify', 12999)),)

    @pytest.mark.asyncio
    async def test_a_removed_pin_is_gone_and_others_stay(self, store):
        other = _pin(subject=OTHER_PROGRAM, subject_kind=pins.PinSubject.PROGRAM,
                     divergence=docs.DivergenceKind.WRONG_BUILD)
        await store.write_pin(_pin())
        await store.write_pin(other)

        assert await store.remove_pin(pins.PinSubject.TEST_UNIT, rust_unit('beam::cantilever'))
        assert not await store.remove_pin(pins.PinSubject.TEST_UNIT, rust_unit('beam::cantilever'))
        assert await store.pins() == (other,)

    def test_a_pin_knows_its_age(self):
        assert _pin().age(NOW + timedelta(days=2)) == timedelta(days=2)

    @pytest.mark.parametrize(('changes', 'named'), [
        ({'divergence': docs.DivergenceKind.WRONG_BUILD}, 'wrong_build'),
        ({'subject_kind': pins.PinSubject.PROGRAM}, 'program'),
        ({'pinned_at': datetime(2026, 12, 25)}, 'pinned_at'),
    ])
    def test_a_pin_breaking_its_rules_is_refused(self, changes, named):
        with pytest.raises(ValueError, match=named):
            _pin(**changes)


class TestTheCleanPeriod:
    """What a divergence does to its class's record, in the transaction that evicts and pins (A8.6)."""

    _COUNTED = dataclasses.replace(
        class_record(RUST, docs.ClassState.ON), period_start=NOW - timedelta(days=3), merge_verifies=12, checks=900,
        unit_checks={'panels/main.spec.ts': 2}, missed_inputs=(NOW - timedelta(days=8), NOW - timedelta(days=6)),
    )

    @pytest.mark.asyncio
    async def test_a_missed_input_and_a_wrong_build_start_it_again_and_are_remembered_for_a_week(self, store):
        await store.write_class_record(self._COUNTED)

        await store.record_divergences([
            divergence(MISSED_INPUT, rust_unit('beam::cantilever')), divergence(WRONG_BUILD, PROGRAM),
        ])

        assert await store.class_records() == {RUST: dataclasses.replace(
            self._COUNTED, period_start=NOW, merge_verifies=0, checks=0, unit_checks={},
            missed_inputs=(NOW - timedelta(days=6), NOW, NOW),
        )}

    @pytest.mark.asyncio
    async def test_a_class_with_no_record_starts_one_in_log(self, store):
        await store.record_divergences([divergence(MISSED_INPUT, 'scripts/check.sh', INFRA)])

        assert await store.class_records() == {
            INFRA: dataclasses.replace(state.ClassRecord.started(INFRA, NOW), missed_inputs=(NOW,))}

    @pytest.mark.asyncio
    @pytest.mark.parametrize('kind', [kind for kind in docs.DivergenceKind if kind not in (MISSED_INPUT, WRONG_BUILD)])
    async def test_no_other_divergence_touches_it(self, store, kind):
        other = [divergence(kind, rust_unit('beam::cantilever'))]
        await store.record_divergences(other)
        assert await store.class_records() == {}
        await store.write_class_record(self._COUNTED)

        await store.record_divergences(other)

        assert await store.class_records() == {RUST: self._COUNTED}

    @pytest.mark.asyncio
    async def test_a_record_that_cannot_be_written_leaves_the_recording_and_no_pin(self, store, db_path):
        [recorded] = await _record(store, run())
        _execute(db_path, 'DROP TABLE test_unit_classes')
        _execute(db_path, 'CREATE TABLE test_unit_classes (something_else TEXT)')

        with pytest.raises(registry.RegistryError):
            await store.record_divergences([divergence(MISSED_INPUT, recorded.run.test_unit)])

        assert await store.recordings([recorded.run.test_unit]) == {recorded.run.test_unit: (recorded,)}
        assert await store.pins() == ()


_FAILED = report(canary=docs.CanaryState.FAILED)
_PASSED = report(canary=docs.CanaryState.PASSED)
_HOUR, _DAY = timedelta(hours=1), timedelta(days=1)


async def _host(store: units.TestUnitStore, host: str = 'runner-1') -> state.HostRecord:
    return {record.host: record for record in await store.host_records()}[host]


async def _noticed(store: units.TestUnitStore) -> list[state.NoticeKind]:
    return [pending.notice.kind for pending in await store.pending_notices()]


class TestHosts:
    """What a verify's sessions say of the host they ran on, in one transaction (R1, A8.6 The canary)."""

    @pytest.mark.asyncio
    async def test_a_failed_canary_evicts_what_its_host_recorded_since_it_last_passed(self, db_path):
        for at, event in ((NOW - 2 * _DAY, 1), (NOW - _HOUR, 2)):
            for host in ('runner-1', 'runner-2'):
                unit = rust_unit(f'beam::{host}_{event}')
                await _store(db_path, at).record_runs([run(unit)], host=host, evidence_event_id=event, run_id='r')
                await _store(db_path, at).record_builds(
                    [build(f'{host}-{event}::lib@debug')], host=host, evidence_event_id=event, run_id='r')
        await _store(db_path, NOW - _DAY).note_hosts(verify_record(reported(_PASSED, started_at=NOW - _DAY)))

        await _store(db_path).note_hosts(verify_record(reported(_FAILED)))

        left = await _store(db_path).snapshot()
        assert {cited.run.test_unit for cited in left.runs} == {
            rust_unit(f'beam::{name}') for name in ('runner-1_1', 'runner-2_1', 'runner-2_2')}
        assert {cited.build.program for cited in left.builds} == {
            f'{name}::lib@debug' for name in ('runner-1-1', 'runner-2-1', 'runner-2-2')}
        host = await _host(_store(db_path))
        assert (host.canary_passed_at, host.canary_failing_since, host.canary_failed_at) == (NOW - _DAY, NOW, NOW)

    @pytest.mark.asyncio
    async def test_a_failed_canary_of_a_host_that_never_passed_evicts_all_it_recorded(self, db_path):
        await _record(_store(db_path, NOW - 9 * _DAY), run())
        await _record_build(_store(db_path, NOW - 9 * _DAY), build())

        await _store(db_path).note_hosts(verify_record(reported(_FAILED)))

        assert await _store(db_path).snapshot() == docs.SessionRecordings((), ())
        assert _contents(db_path) == 0

    @pytest.mark.asyncio
    async def test_a_pass_clears_the_failure_only_when_its_session_started_after_it(self, db_path):
        await _store(db_path, NOW - _HOUR).note_hosts(verify_record(reported(_FAILED)))
        await _store(db_path).note_hosts(verify_record(reported(_FAILED)))
        failing = await _host(_store(db_path))
        assert (failing.canary_failing_since, failing.canary_failed_at) == (NOW - _HOUR, NOW)

        later = _store(db_path, NOW + 2 * _HOUR)
        await later.note_hosts(verify_record(reported(_PASSED, started_at=NOW)))
        assert (await _host(later)).canary_failing_since == NOW - _HOUR
        assert (await _host(later)).canary_passed_at is None

        await later.note_hosts(verify_record(reported(_PASSED, started_at=NOW + _HOUR)))
        passing = await _host(later)
        assert (passing.canary_passed_at, passing.canary_failing_since, passing.canary_failed_at) == (NOW + _HOUR, None, NOW)
        assert passing.canary_recovered_at == NOW + 2 * _HOUR

    @pytest.mark.asyncio
    async def test_of_two_sessions_of_one_verify_the_failed_canary_counts(self, store):
        await store.note_hosts(verify_record(
            reported(_FAILED, started_at=NOW - _HOUR), reported(_PASSED, started_at=NOW - timedelta(minutes=1))))

        assert (await _host(store)).canary_failing_since == NOW

    @pytest.mark.asyncio
    async def test_a_canary_failing_for_a_day_is_told_once_until_it_passes_and_fails_again(self, db_path):
        async def fail(at: datetime) -> list[state.NoticeKind]:
            await _store(db_path, at).note_hosts(verify_record(reported(_FAILED, started_at=at)))
            return [kind for kind in await _noticed(_store(db_path)) if kind is state.NoticeKind.CANARY_FAILING]

        assert await fail(NOW) == await fail(NOW + 23 * _HOUR) == []
        assert len(await fail(NOW + _DAY)) == 1
        assert len(await fail(NOW + _DAY + _HOUR)) == 1
        [told] = [pending.notice for pending in await _store(db_path).pending_notices()
                  if pending.notice.kind is state.NoticeKind.CANARY_FAILING]
        assert told.subject == 'runner-1' and NOW.isoformat() in told.headline + told.text

        passed_at = NOW + 2 * _DAY
        await _store(db_path, passed_at).note_hosts(verify_record(reported(_PASSED, started_at=passed_at)))
        assert len(await fail(passed_at + _HOUR)) == 1
        assert len(await fail(passed_at + _HOUR + _DAY)) == 2

    @pytest.mark.asyncio
    async def test_three_verifies_in_a_row_that_could_not_use_the_cache_are_told_once(self, db_path):
        async def verify(*sessions: LegSession) -> tuple[int, int]:
            store = _store(db_path)
            await store.note_hosts(verify_record(*sessions))
            return (await _host(store)).unusable_streak, len(await _noticed(store))

        unusable = LegSession.off('alpha', Leg.TEST, OffReason.NO_CLIENT)
        assert [await verify(unusable) for _ in range(2)] == [(1, 0), (2, 0)]
        assert await verify(reported(report())) == (0, 0)
        assert [await verify(unusable) for _ in range(4)] == [(1, 0), (2, 0), (3, 1), (4, 1)]
        assert await _noticed(_store(db_path)) == [state.NoticeKind.CACHE_UNUSABLE]

    @pytest.mark.asyncio
    async def test_a_verify_that_asked_nothing_of_the_cache_creates_no_file(self, store, db_path):
        await store.note_hosts(verify_record(LegSession.off('alpha', Leg.TEST, OffReason.NO_CLASS_ALLOWED)))

        assert not db_path.exists()

    @pytest.mark.asyncio
    async def test_a_verify_that_asked_nothing_of_the_cache_leaves_the_host_as_it_was(self, store):
        record = state.HostRecord('runner-1', unusable_streak=2)
        await store.write_host_record(record)

        await store.note_hosts(verify_record(LegSession.off('alpha', Leg.TEST, OffReason.FORCED_OFF)))

        assert await store.host_records() == (record,)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('session', [
        reported(report()), LegSession.off('alpha', Leg.TEST, OffReason.NO_CLIENT),
    ], ids=['used', 'unusable'])
    async def test_it_keeps_when_a_verify_and_a_merge_verify_last_asked_the_cache(self, db_path, session):
        await _store(db_path, NOW - _HOUR).note_hosts(verify_record(session, role='merge'))
        await _store(db_path).note_hosts(verify_record(session, role='task'))

        host = await _host(_store(db_path))
        assert (host.verified_at, host.merge_verified_at) == (NOW, NOW - _HOUR)


_HELD = docs.TestUnitDecision.WOULD_REPLAY
_REPLAY = docs.TestUnitDecision.REPLAY
_CITED = docs.Citation(1, 1)


def _checked(test_unit: str, unit_class: docs.TestUnitClass = RUST) -> docs.TestUnitReport:
    """A unit whose recording held and that ran all the same."""
    return unit_report(test_unit, unit_class=unit_class, decision=_HELD, cites=_CITED)


def _replayed(test_unit: str, unit_class: docs.TestUnitClass = RUST) -> docs.TestUnitReport:
    return unit_report(test_unit, unit_class=unit_class, decision=_REPLAY, cites=_CITED)


class TestCounting:
    """What a verify adds to its classes' clean periods, and what was last seen of each on its host."""

    @pytest.mark.asyncio
    async def test_a_merge_verify_counts_once_for_each_class_it_allowed_and_a_task_verify_never(self, store):
        both = frozenset({RUST, INFRA})
        merge = verify_record(reported(report()), reported(report()), classes=both)

        await store.count_verify(merge, evidence_event_id=7)
        await store.count_verify(dataclasses.replace(merge, role='task'), evidence_event_id=8)

        assert {unit_class: record.merge_verifies for unit_class, record in (await store.class_records()).items()} == {
            RUST: 1, INFRA: 1}

    @pytest.mark.asyncio
    async def test_the_checked_units_of_every_report_count_for_their_class_and_for_gui_each_unit(self, store):
        gui = docs.TestUnitClass.GUI
        first = report(units=(
            _checked(rust_unit('beam::a')), _checked(rust_unit('beam::b')), _replayed(rust_unit('beam::c')),
            unit_report(rust_unit('beam::d')), _checked('a.spec.ts', gui), _checked('b.spec.ts', gui),
        ))
        second = report(units=(_checked('a.spec.ts', gui),))

        for event in (7, 8):
            await store.count_verify(
                verify_record(reported(first), reported(second), role='task', classes=frozenset({RUST, gui})),
                evidence_event_id=event,
            )

        records = await store.class_records()
        assert (records[RUST].checks, records[gui].checks) == (4, 6)
        assert (records[RUST].unit_checks, records[gui].unit_checks) == ({}, {'a.spec.ts': 4, 'b.spec.ts': 2})

    @pytest.mark.asyncio
    async def test_a_verify_with_no_report_counts_nothing_and_opens_no_store(self, store, db_path):
        await store.count_verify(
            verify_record(LegSession.off('alpha', Leg.TEST, OffReason.NO_CLIENT)), evidence_event_id=7)

        assert not db_path.exists()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('role', 'units_', 'left_out', 'seen'), [
        ('merge', (_checked(rust_unit('beam::a')),), (), {state.SightingKind.HELD}),
        ('merge', (_replayed(rust_unit('beam::a')),), (), {state.SightingKind.HELD, state.SightingKind.REPLAYED}),
        ('task', (_checked(rust_unit('beam::a')),), (), set()),
        ('task', (_replayed(rust_unit('beam::a')),), (), {state.SightingKind.REPLAYED}),
        ('task', (), (docs.LeftOutProgram(PROGRAM, ('beam::a',), docs.BuildCitation(1, 7)),), {state.SightingKind.LEFT_OUT}),
        ('merge', (unit_report(rust_unit('beam::a')),), (), set()),
    ], ids=['merge-held', 'merge-replayed', 'task-held', 'task-replayed', 'task-left-out', 'merge-ran'])
    async def test_what_a_verify_shows_is_remembered_for_its_class_and_host(self, store, role, units_, left_out, seen):
        await store.count_verify(
            verify_record(reported(report(units=units_, left_out=left_out)), role=role, host='ws-1'), evidence_event_id=7)

        assert set(await store.sightings()) == {state.Sighting(RUST, 'ws-1', kind, 7, NOW) for kind in seen}

    @pytest.mark.asyncio
    async def test_the_last_sighting_stands_until_a_later_one(self, db_path):
        held = verify_record(reported(report(units=(_checked('check.sh', INFRA),))), classes=frozenset({INFRA}))
        nothing = verify_record(reported(report()), classes=frozenset({INFRA}))

        for at, event, verify in ((NOW, 7, held), (NOW + _HOUR, 8, held), (NOW + 2 * _HOUR, 9, nothing)):
            await _store(db_path, at).count_verify(verify, evidence_event_id=event)

        assert await _store(db_path).sightings() == (
            state.Sighting(INFRA, 'runner-1', state.SightingKind.HELD, 8, NOW + _HOUR),)


class TestDeciding:
    """state.moved applied to the rows, in one transaction with the notice of the change."""

    @staticmethod
    async def _ready(store: units.TestUnitStore, *classes: docs.TestUnitClass) -> None:
        """Each of *classes* meets every condition at NOW."""
        for unit_class in classes:
            await store.write_class_record(dataclasses.replace(
                class_record(unit_class, docs.ClassState.LOG), period_start=NOW - _DAY, merge_verifies=10, checks=1000))
        await store.write_host_record(state.HostRecord('runner-1', canary_passed_at=NOW, verified_at=NOW))

    @pytest.mark.asyncio
    async def test_a_class_meeting_every_condition_turns_on_with_one_notice_and_no_other_moves(self, store):
        await self._ready(store, RUST, INFRA)

        await store.decide_states({RUST})
        await store.decide_states({RUST})

        records = await store.class_records()
        assert (records[RUST].state, records[RUST].state_since) == (docs.ClassState.ON, NOW)
        assert records[INFRA].state is docs.ClassState.LOG
        assert [(pending.notice.kind, pending.notice.subject) for pending in await store.pending_notices()] == [
            (state.NoticeKind.STATE_CHANGED, 'rust')]

    @pytest.mark.asyncio
    async def test_it_is_judged_by_its_own_pins_and_every_hosts_row(self, store):
        await self._ready(store, RUST)
        await store.write_pin(_pin(
            unit_class=INFRA, subject='check.sh', divergence=docs.DivergenceKind.UNCLASSIFIED))
        await store.write_host_record(state.HostRecord('runner-2', verified_at=NOW))

        await store.decide_states({RUST})
        assert (await store.class_records())[RUST].state is docs.ClassState.LOG

        await store.write_host_record(state.HostRecord('runner-2', canary_passed_at=NOW, verified_at=NOW))
        await store.decide_states({RUST})
        assert (await store.class_records())[RUST].state is docs.ClassState.ON

    @pytest.mark.asyncio
    async def test_gui_is_judged_by_its_units_with_a_live_recording(self, store):
        gui = docs.TestUnitClass.GUI
        await self._ready(store, gui)
        expired = NOW - RECORDING_MAX_AGE - _DAY
        await _record(store, run('a.spec.ts', unit_class=gui), run('old.spec.ts', unit_class=gui, ran_at=expired))
        await store.decide_states({gui})
        assert (await store.class_records())[gui].state is docs.ClassState.LOG

        await store.write_class_record(dataclasses.replace(
            (await store.class_records())[gui], unit_checks={'a.spec.ts': 10}))
        await store.decide_states({gui})

        assert (await store.class_records())[gui].state is docs.ClassState.ON

    @pytest.mark.asyncio
    async def test_a_notice_that_cannot_be_written_leaves_the_state_as_it_was(self, store, db_path):
        await self._ready(store, RUST)
        _execute(db_path, 'DROP TABLE test_unit_notices')
        _execute(db_path, 'CREATE TABLE test_unit_notices (something_else TEXT)')

        with pytest.raises(registry.RegistryError):
            await store.decide_states({RUST})

        assert (await store.class_records())[RUST].state is docs.ClassState.LOG


class TestNotices:
    @pytest.mark.asyncio
    async def test_pending_ones_are_read_in_order_until_each_is_filed(self, db_path):
        for host in ('runner-1', 'runner-2'):
            for _ in range(3):
                await _store(db_path).note_hosts(
                    verify_record(LegSession.off('alpha', Leg.TEST, OffReason.NO_CLIENT), host=host))
        first, second = await _store(db_path).pending_notices()
        assert [pending.notice.subject for pending in (first, second)] == ['runner-1', 'runner-2']

        await _store(db_path).notice_filed(first.notice_id)

        assert await _store(db_path).pending_notices() == (second,)


class TestRegistryFile:
    def test_the_store_of_a_project_is_its_registry_file(self, tmp_path):
        assert units.TestUnitStore.of(tmp_path).path == registry.registry_db_path(tmp_path)

    @pytest.mark.asyncio
    async def test_the_tables_share_the_registry_file_and_leave_its_greens_alone(self, db_path):
        greens = registry.Registry(db_path, clock=lambda: NOW)
        key = keys.UnitKey.of('module:alpha:test', UnitTier.MODULE, 's', (('spec', 's'), ('tree:alpha', 'a' * 40)))
        await greens.record_green(key, evidence_event_id=7, run_id='r1', sha='abc')
        before = await greens.summary()

        await _record(_store(db_path), run())
        await _store(db_path, NOW + RECORDING_MAX_AGE * 2).prune()

        assert await greens.summary() == before
        assert (await greens.view([key])).entries


class TestSummary:
    @pytest.mark.asyncio
    async def test_a_summary_of_a_missing_file_creates_nothing_and_says_nothing_was_written(self, store, db_path):
        summary = await store.summary()

        assert not summary.exists
        assert not summary.written
        assert [summary.classes[unit_class].written for unit_class in docs.TestUnitClass] == [False] * 3
        assert not db_path.exists()

    @pytest.mark.asyncio
    async def test_a_summary_of_a_registry_without_the_tables_reads_unwritten_and_adds_none(self, db_path):
        await registry.Registry(db_path).policy_state()

        summary = await _store(db_path).summary()

        assert summary.exists and not summary.written
        with sqlite3.connect(db_path) as conn:
            tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert not any(name.startswith('test_unit') for name in tables), tables

    @pytest.mark.asyncio
    async def test_a_summary_counts_live_recordings_builds_and_pins_per_class(self, store):
        await _record(store, run(), run(rust_unit('beam::plate')), run(rust_unit('beam::plate'), ran_at=NOW - timedelta(hours=1)),
                      run(rust_unit('beam::old'), ran_at=NOW - RECORDING_MAX_AGE - timedelta(days=1)),
                      run('scripts/check.sh', unit_class=INFRA))
        await store.record_builds([build()], host='runner-1', evidence_event_id=7, run_id='run-1')
        await store.write_pin(_pin())

        summary = await store.summary()

        rust = summary.classes[RUST]
        assert (rust.recordings, rust.units, rust.builds, len(rust.pins)) == (3, 2, 1, 1)
        assert rust.written and rust.state is docs.ClassState.LOG and rust.record is None
        assert (summary.classes[INFRA].recordings, summary.classes[INFRA].written) == (1, True)
        assert not summary.classes[docs.TestUnitClass.GUI].written

    @pytest.mark.asyncio
    async def test_a_class_with_a_record_and_no_rows_is_written_with_its_state(self, store):
        await store.write_class_record(class_record(RUST, docs.ClassState.ON))

        rust = (await store.summary()).classes[RUST]

        assert rust.written and rust.state is docs.ClassState.ON and rust.recordings == 0

    @pytest.mark.asyncio
    async def test_a_summary_lists_the_hosts(self, store):
        record = state.HostRecord('runner-1', canary_failing_since=NOW)
        await store.write_host_record(record)

        assert (await store.summary()).hosts == (record,)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('operation', ['summary', 'record'])
    async def test_a_damaged_file_is_a_registry_error_naming_it(self, db_path, operation):
        db_path.write_bytes(b'this is not a sqlite database' * 64)
        store = _store(db_path)

        with pytest.raises(registry.RegistryError) as caught:
            await (store.summary() if operation == 'summary' else _record(store, run()))

        assert caught.value.path == db_path


def _observed(answer: str) -> tuple[parts.Observation, ...]:
    return (parts.Observation(parts.ObservationKind.TRACKED, 'crates/reify-eval/data/beam.json', answer),)


class TestRecordingsPerUnit:
    @pytest.mark.asyncio
    async def test_a_fifth_recording_of_a_unit_deletes_its_oldest_and_no_other_units(self, store, db_path):
        unit, other = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        times = [NOW - timedelta(hours=hours) for hours in (5, 4, 3, 2)]
        await _record(store, run(other, ran_at=NOW - timedelta(hours=9)),
                      *(run(unit, ran_at=at, observations=_observed(f'blob:{index}')) for index, at in enumerate(times)))
        before = _contents(db_path)

        await _record(store, run(unit, ran_at=NOW - timedelta(hours=1), observations=_observed('blob:4')))

        kept = (await store.recordings([unit]))[unit]
        assert units.RECORDINGS_PER_UNIT == 4
        assert [recording.run.ran_at for recording in kept] == [NOW - timedelta(hours=hours) for hours in (1, 2, 3, 4)]
        assert len((await store.recordings([other]))[other]) == 1
        assert _contents(db_path) == before

    @pytest.mark.asyncio
    async def test_admitting_older_runs_than_the_kept_four_keeps_the_four_most_recent(self, store):
        unit = rust_unit('beam::cantilever')
        await _record(store, *(run(unit, ran_at=NOW - timedelta(hours=hours)) for hours in (1, 2, 3, 4)))

        await _record(store, run(unit, ran_at=NOW - timedelta(hours=8)))

        kept = (await store.recordings([unit]))[unit]
        assert [recording.run.ran_at for recording in kept] == [NOW - timedelta(hours=hours) for hours in (1, 2, 3, 4)]


class TestSnapshot:
    @pytest.mark.asyncio
    async def test_a_snapshot_holds_every_live_recording_and_build_with_its_citation(self, db_path):
        unit, expired = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        [recorded, _] = await _record(_store(db_path), run(unit), run(expired, ran_at=NOW - RECORDING_MAX_AGE),
                                      event=42)
        [built] = await _record_build(_store(db_path), build())

        snapshot = await _store(db_path, NOW + timedelta(seconds=1)).snapshot()

        assert snapshot.runs == (docs.CitedRun(docs.Citation(recorded.recording_id, 42), recorded.run),)
        assert snapshot.builds == (docs.CitedBuild(built.build_id, 7, built.build),)

    @pytest.mark.asyncio
    async def test_recordings_of_one_content_are_read_and_snapshotted_as_one_object(self, store):
        unit, other = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        await _record(store, run(unit), run(other))
        await _record_build(store, build(), build(OTHER_PROGRAM))

        read = await store.recordings([unit, other])
        built = await store.build_recordings([PROGRAM, OTHER_PROGRAM])
        snapshot = await store.snapshot()

        for first, second in (
            (read[unit][0].run, read[other][0].run), tuple(cited.run for cited in snapshot.runs),
        ):
            assert first.observations == OBSERVATIONS and first.observations is second.observations
            assert first.launch == run().launch and first.launch is second.launch
        for first, second in (
            (built[PROGRAM][0].build, built[OTHER_PROGRAM][0].build), tuple(cited.build for cited in snapshot.builds),
        ):
            assert first.inputs == build().inputs and first.inputs is second.inputs

    @pytest.mark.asyncio
    async def test_a_snapshot_of_a_missing_file_is_empty_and_creates_nothing(self, store, db_path):
        assert await store.snapshot() == docs.SessionRecordings((), ())
        assert not db_path.exists()

    @pytest.mark.asyncio
    async def test_a_snapshot_of_a_registry_without_the_tables_is_empty(self, db_path):
        await registry.Registry(db_path).policy_state()

        assert await _store(db_path).snapshot() == docs.SessionRecordings((), ())


def _marks(db_path: Path) -> int:
    [(count,)] = _execute(db_path, 'SELECT COUNT(*) FROM test_unit_of_no_use_to_begin')
    return count


class TestOfNoUseToBegin:
    @pytest.mark.asyncio
    async def test_a_marked_recording_is_read_and_snapshotted_marked_and_no_other(self, store):
        unit, other = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        first, second = await _record(store, run(unit), run(other))

        marked = await store.mark_of_no_use_to_begin([first.citation])

        assert marked == 1
        assert not first.of_no_use_to_begin and not second.of_no_use_to_begin
        snapshot = await store.snapshot()
        assert [(cited.run.test_unit, cited.of_no_use_to_begin) for cited in snapshot.runs] == [
            (unit, True), (other, False),
        ]
        assert (await store.recordings([unit]))[unit][0].of_no_use_to_begin
        assert not (await store.recordings([other]))[other][0].of_no_use_to_begin

    @pytest.mark.asyncio
    async def test_marking_again_or_marking_a_citation_of_no_recording_marks_nothing(self, store, db_path):
        [recorded] = await _record(store, run())

        assert await store.mark_of_no_use_to_begin([docs.Citation(999, 7)]) == 0
        assert _marks(db_path) == 0
        assert await store.mark_of_no_use_to_begin([recorded.citation]) == 1
        assert await store.mark_of_no_use_to_begin([recorded.citation]) == 0

    @pytest.mark.asyncio
    async def test_a_citation_of_the_recordings_id_under_another_verify_event_marks_nothing(self, store, db_path):
        [recorded] = await _record(store, run(), event=7)

        assert await store.mark_of_no_use_to_begin([docs.Citation(recorded.recording_id, 8)]) == 0
        assert _marks(db_path) == 0
        assert not (await store.snapshot()).runs[0].of_no_use_to_begin

    @pytest.mark.asyncio
    async def test_marking_no_citation_opens_no_store(self, store, db_path):
        assert await store.mark_of_no_use_to_begin([]) == 0
        assert not db_path.exists()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('deletion', ['evict', 'prune', 'a_fifth_recording'])
    async def test_no_mark_outlives_its_recording(self, db_path, deletion):
        unit = rust_unit('beam::cantilever')
        [oldest] = await _record(_store(db_path), run(unit, ran_at=NOW - timedelta(hours=5)))
        await _store(db_path).mark_of_no_use_to_begin([oldest.citation])
        assert _marks(db_path) == 1

        if deletion == 'evict':
            await _store(db_path).record_divergences([divergence(MISSED_INPUT, unit)])
        elif deletion == 'prune':
            await _store(db_path, NOW + RECORDING_MAX_AGE + timedelta(days=1)).prune()
        else:
            await _record(_store(db_path), *(run(unit, ran_at=NOW - timedelta(hours=hours)) for hours in (4, 3, 2, 1)))

        assert _marks(db_path) == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize('write', ['record_another_unit', 'record_a_build', 'evict_another_unit',
                                       'evict_a_program', 'prune'])
    async def test_a_mark_outlives_every_write_that_keeps_its_recording(self, db_path, write):
        unit, other = rust_unit('beam::cantilever'), rust_unit('beam::plate')
        [marked, _] = await _record(_store(db_path), run(unit), run(other, ran_at=NOW - RECORDING_MAX_AGE))
        await _record_build(_store(db_path), build())
        await _store(db_path).mark_of_no_use_to_begin([marked.citation])

        if write == 'record_another_unit':
            await _record(_store(db_path), run(other))
        elif write == 'record_a_build':
            await _record_build(_store(db_path), build())
        elif write == 'evict_another_unit':
            await _store(db_path).record_divergences([divergence(MISSED_INPUT, other)])
        elif write == 'evict_a_program':
            await _store(db_path).record_divergences([divergence(WRONG_BUILD, PROGRAM)])
        else:
            assert (await _store(db_path, NOW + timedelta(seconds=1)).prune()).recordings == 1

        assert _marks(db_path) == 1
        assert (await _store(db_path).recordings([unit]))[unit][0].of_no_use_to_begin
        assert [cited.of_no_use_to_begin for cited in (await _store(db_path).snapshot()).runs_of(unit)] == [True]


class TestBacked:
    @pytest.mark.asyncio
    async def test_only_a_citation_of_a_live_recording_with_its_own_event_is_backed(self, store):
        first, second = await _record(store, run(rust_unit('beam::a')), run(rust_unit('beam::b')))
        other_event = docs.Citation(first.recording_id, first.evidence_event_id + 1)
        no_recording = docs.Citation(second.recording_id + 100, second.evidence_event_id)

        backed = await store.backed([first.citation, second.citation, other_event, no_recording])

        assert backed == frozenset({first.citation, second.citation})

    @pytest.mark.asyncio
    async def test_a_build_citation_is_backed_by_a_live_build_recording_alone(self, store):
        [recorded] = await _record(store, run())
        made, gone = await _record_build(store, build(), build('reify-core::lib@debug'))
        await store.record_divergences([divergence(WRONG_BUILD, gone.build.program)])
        other_event = docs.BuildCitation(made.build_id, made.evidence_event_id + 1)
        no_build = docs.BuildCitation(made.build_id + 100, made.evidence_event_id)

        backed = await store.backed([recorded.citation, made.citation, gone.citation, other_event, no_build])

        assert backed == frozenset({recorded.citation, made.citation})

    @pytest.mark.asyncio
    async def test_a_unit_citation_is_not_backed_by_a_build_with_its_ids(self, store):
        [made] = await _record_build(store, build())

        assert await store.backed([docs.Citation(made.build_id, made.evidence_event_id), made.citation]) == {made.citation}

    @pytest.mark.asyncio
    async def test_an_evicted_recording_backs_nothing(self, store):
        [recorded] = await _record(store, run())
        await store.record_divergences([divergence(MISSED_INPUT, recorded.run.test_unit)])

        assert await store.backed([recorded.citation]) == frozenset()

    @pytest.mark.asyncio
    async def test_an_expired_recording_backs_nothing(self, db_path):
        [recorded] = await _record(_store(db_path), run())

        later = _store(db_path, NOW + RECORDING_MAX_AGE + timedelta(seconds=1))

        assert await later.backed([recorded.citation]) == frozenset()
        assert await _store(db_path, NOW + RECORDING_MAX_AGE).backed([recorded.citation]) == {recorded.citation}

    @pytest.mark.asyncio
    async def test_a_missing_file_backs_nothing_and_is_not_created(self, store, db_path):
        assert await store.backed([docs.Citation(1, 7)]) == frozenset()
        assert not db_path.exists()

    @pytest.mark.asyncio
    async def test_a_registry_without_the_tables_backs_nothing(self, db_path):
        await registry.Registry(db_path).policy_state()

        assert await _store(db_path).backed([docs.Citation(1, 7)]) == frozenset()

    @pytest.mark.asyncio
    async def test_no_citation_is_answered_without_opening_the_store(self, store, db_path):
        assert await store.backed([]) == frozenset()
        assert not db_path.exists()

    @pytest.mark.asyncio
    async def test_citations_past_one_querys_names_are_answered_in_one_call(self, store):
        recorded = await _record(store, *(run(rust_unit(f'case_{index}')) for index in range(_PAST_ONE_QUERYS_NAMES)))
        citations = [recording.citation for recording in recorded]

        assert await store.backed([*citations, docs.Citation(10_000, 7)]) == frozenset(citations)


class TestOneAdmissionAtATime:
    """Two stores over one file stand for two processes: a flock excludes two open files of one process
    as it does those of two."""

    @pytest.mark.asyncio
    async def test_a_second_store_is_refused_at_once_without_a_wait_and_enters_once_the_first_left(self, db_path):
        first, second = (units.TestUnitStore(db_path, clock=lambda: NOW, admission_wait_seconds=0) for _ in range(2))

        async with first.admitting():
            with pytest.raises(units.AdmissionBusy, match='verify_cache.db.admitting'):
                async with second.admitting():
                    pytest.fail('two admissions ran at once')
        async with second.admitting():
            pass

        assert db_path.with_name('verify_cache.db.admitting').is_file()

    @pytest.mark.medium
    @pytest.mark.asyncio
    async def test_a_second_store_that_waits_enters_when_the_first_leaves(self, db_path):
        first, second = _store(db_path), _store(db_path)
        entered: list[str] = []

        async def admit_second() -> None:
            async with second.admitting():
                entered.append('second')

        async with first.admitting():
            waiting = asyncio.create_task(admit_second())
            await asyncio.sleep(0)
            entered.append('first')
        await waiting

        assert entered == ['first', 'second']

    @pytest.mark.asyncio
    async def test_a_store_whose_directory_does_not_exist_yet_can_be_entered(self, tmp_path):
        async with _store(tmp_path / 'data' / 'orchestrator' / 'verify_cache.db').admitting():
            pass
