"""The dispatcher's side of the test-unit cache for a local verify (units/dispatch.py): whether a
verify's test and lint commands are handed sessions, and what each session.json says (A8.4 The
session, A8.6 switches, R5, R9)."""
from __future__ import annotations

import dataclasses
import fcntl
import logging
import os
import stat
import threading
from collections.abc import Callable, Mapping
from datetime import timedelta
from pathlib import Path
from typing import TypedDict, Unpack

import pytest
from _verify_cache_test_units import NOW, PROGRAM, build, run, rust_unit
from _verify_cache_units_sessions import (
    CLIENT,
    DEPLOYED,
    ClientBuilds,
    class_record,
    divergence,
    ended,
    entered,
    first_use,
    leave,
    replayed,
    report,
    shared_path,
    unit_report,
    units_access,
)

from orchestrator.config import VerifyCacheConfig
from orchestrator.flake_ledger import DebtRow
from orchestrator.verify_cache.modes import TestUnitSwitch, VerifyRole
from orchestrator.verify_cache.registry import PolicyState, Registry
from orchestrator.verify_cache.units import collector, dispatch, journal, pins
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import store as units
from orchestrator.verify_cache.units.verify_record import (
    LegSession,
    NoVerdict,
    OffReason,
    SessionUse,
    TestUnitsRecord,
    UnreportedReason,
)
from orchestrator.verify_evidence import Leg

pytestmark = pytest.mark.medium

RUST, INFRA = docs.TestUnitClass.RUST, docs.TestUnitClass.INFRA
RUST_AUTO = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO)
_VARIABLES = frozenset({docs.CLIENT_VARIABLE, docs.SESSION_VARIABLE, docs.ON_VARIABLE})
_UNIT = rust_unit('beam::cantilever')
_WORKTREE = Path('/work/tree')
_TIMEOUT = 900.0


class _Handing(TypedDict, total=False):
    """How a helper below prepares its verify and which leg command it hands a session to."""

    role: VerifyRole
    worktree: Path
    dispatch_reason: str | None
    retry: bool
    environ: Mapping[str, str]
    leg: Leg
    first_of_leg: bool
    leg_env: Mapping[str, str]


async def _handed_with_session(
    access: dispatch.TestUnitsAccess, config: VerifyCacheConfig = RUST_AUTO, **kw: Unpack[_Handing],
) -> tuple[dispatch.VerifySessions, Mapping[str, str], docs.Session | None]:
    """What one leg command of a verify prepared as *kw* says is handed, and the session.json it
    names, read while the verify lasts."""
    prepared = access.prepare_verify(
        config, role=kw.get('role', 'task'), worktree=kw.get('worktree', _WORKTREE),
        dispatch_reason=kw.get('dispatch_reason'), retry=kw.get('retry', False), environ=kw.get('environ', {}),
    )
    async with prepared as sessions, sessions.session(
        'alpha', kw.get('leg', Leg.TEST), leg_env=kw.get('leg_env', {}), first_of_leg=kw.get('first_of_leg', True),
        timeout=_TIMEOUT,
    ) as handed:
        named = handed.exports.get(docs.SESSION_VARIABLE)
        session = None if named is None else docs.load_session((Path(named) / 'session.json').read_bytes())
        return sessions, dict(handed.exports), session


async def _handed(
    access: dispatch.TestUnitsAccess, config: VerifyCacheConfig = RUST_AUTO, **kw: Unpack[_Handing],
) -> tuple[dispatch.VerifySessions, Mapping[str, str]]:
    sessions, exports, _ = await _handed_with_session(access, config, **kw)
    return sessions, exports


async def _session(
    access: dispatch.TestUnitsAccess, config: VerifyCacheConfig = RUST_AUTO, **kw: Unpack[_Handing],
) -> docs.Session:
    _, _, session = await _handed_with_session(access, config, **kw)
    assert session is not None, 'the verify was handed no session'
    return session


class _UnreadableRegistry(Registry):
    async def policy_state(self) -> PolicyState:
        raise OSError('disk I/O error')


class _UnreadableStore(units.TestUnitStore):
    async def snapshot(self) -> docs.SessionRecordings:
        raise OSError('database is locked')


def _debt(*test_ids: str) -> list[DebtRow]:
    return [
        DebtRow(
            test_id=test_id, project_id='p', opened_at='2026-12-20T00:00:00+00:00', resolved_at=None,
            owner_task_id=None, open_count=1, prior_resolved_at=None, prior_resolving_commit=None,
            last_occurrence_at='2026-12-24T00:00:00+00:00',
        )
        for test_id in test_ids
    ]


class TestAVerifyIsHandedNoSessionWhen:
    @pytest.mark.asyncio
    async def test_every_class_switch_is_off_the_default(self, tmp_path):
        sessions, exports = await _handed(units_access(tmp_path), VerifyCacheConfig())

        assert sessions.off == dispatch.Off(OffReason.NO_CLASS_ALLOWED)
        assert exports == {}

    @pytest.mark.asyncio
    async def test_the_dispatcher_env_forces_the_cache_off(self, tmp_path):
        sessions, exports = await _handed(units_access(tmp_path), environ={'DF_VERIFY_CACHE': 'off'})

        assert sessions.off == dispatch.Off(OffReason.FORCED_OFF)
        assert exports == {}

    @pytest.mark.asyncio
    async def test_the_kill_switch_is_disabled_until_the_future(self, tmp_path):
        access = units_access(tmp_path)
        await access.registry.write_policy_state(PolicyState(
            disabled_until=NOW + timedelta(hours=1), reason='two leaks', streak=2, leaks=('l1', 'l2'),
        ))

        sessions, exports = await _handed(access)

        assert sessions.off is not None and sessions.off.reason is OffReason.KILL_SWITCH
        assert exports == {}

    @pytest.mark.asyncio
    async def test_a_kill_switch_that_lapsed_hands_sessions(self, tmp_path):
        access = units_access(tmp_path)
        await access.registry.write_policy_state(PolicyState(
            disabled_until=NOW - timedelta(hours=1), reason='two leaks', streak=2, leaks=('l1', 'l2'),
        ))

        sessions, exports = await _handed(access)

        assert sessions.off is None
        assert set(exports) == _VARIABLES

    @pytest.mark.asyncio
    async def test_the_kill_switch_cannot_be_read(self, tmp_path):
        access = units_access(tmp_path, registry=_UnreadableRegistry(tmp_path / 'verify_cache.db'))

        sessions, exports = await _handed(access)

        assert sessions.off is not None and sessions.off.reason is OffReason.KILL_SWITCH_UNREADABLE
        assert exports == {}

    @pytest.mark.asyncio
    async def test_the_client_cannot_be_built_keeping_the_builds_reason(self, tmp_path):
        access = units_access(tmp_path, build_client=ClientBuilds(dispatch.NoClient('no C compiler (cc or gcc)')))

        sessions, exports = await _handed(access)

        assert sessions.off == dispatch.Off(OffReason.NO_CLIENT, 'no C compiler (cc or gcc)')
        assert exports == {}

    @pytest.mark.asyncio
    async def test_the_store_cannot_be_read(self, tmp_path):
        access = units_access(tmp_path, store=_UnreadableStore(tmp_path / 'verify_cache.db', clock=lambda: NOW))

        sessions, exports = await _handed(access)

        assert sessions.off is not None and sessions.off.reason is OffReason.NOT_PREPARED
        assert exports == {}

    @pytest.mark.asyncio
    async def test_the_leg_env_forces_the_cache_off(self, tmp_path):
        sessions, exports = await _handed(units_access(tmp_path), leg_env={'DF_VERIFY_CACHE': 'off'})

        assert sessions.off is None
        assert exports == {}

    @pytest.mark.asyncio
    async def test_the_verify_was_given_no_access(self):
        sessions = dispatch.VerifySessions.off_for(OffReason.NO_ACCESS, deployed=None)

        async with sessions.session('alpha', Leg.LINT, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed:
            assert handed.exports == {}
            assert handed.export_into({'PATH': '/usr/bin'}) == {'PATH': '/usr/bin'}


class TestEachLegCommandOfAnAllowedVerify:
    @pytest.mark.asyncio
    async def test_is_handed_exactly_the_client_its_own_private_directory_and_the_classes_on(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.write_class_record(class_record(RUST, docs.ClassState.ON))

        async with (
            access.prepare_verify(
                VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO, units_infra=TestUnitSwitch.AUTO),
                role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
            ) as sessions,
            sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as test,
            sessions.session('alpha', Leg.LINT, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as lint,
        ):
            directories = [Path(handed.exports[docs.SESSION_VARIABLE]) for handed in (test, lint)]
            assert set(test.exports) == set(lint.exports) == _VARIABLES
            assert test.exports[docs.CLIENT_VARIABLE] == str(CLIENT)
            assert test.exports[docs.ON_VARIABLE] == 'rust'
            assert directories[0] != directories[1]
            for directory in directories:
                assert directory.is_absolute() and directory.is_dir()
                assert stat.S_IMODE(directory.stat().st_mode) & 0o077 == 0
            assert test.export_into({'PATH': '/usr/bin'}) == {'PATH': '/usr/bin', **test.exports}

    @pytest.mark.asyncio
    async def test_its_session_names_the_role_and_outlasts_the_leg_timeout(self, tmp_path):
        session = await _session(units_access(tmp_path), role='merge')

        assert session.role == 'merge'
        assert session.stop_at == NOW + timedelta(seconds=_TIMEOUT + docs.STOP_MARGIN_SECONDS)

    @pytest.mark.asyncio
    async def test_a_session_that_cannot_be_written_is_off_and_leaves_no_directory(self, tmp_path, monkeypatch):
        def full_disk(*_args: object, **_kwargs: object) -> None:
            raise OSError('No space left on device')

        access = units_access(tmp_path)
        async with access.prepare_verify(
            RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions:
            before = set(access.sessions_root.glob('verify-*/*'))
            monkeypatch.setattr(dispatch, 'atomic_write_text', full_disk)
            async with sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed:
                outcome = await handed.ended(timed_out=False)
                assert handed.exports == {}
                assert set(access.sessions_root.glob('verify-*/*')) == before

        assert (outcome.use, outcome.reason) == (SessionUse.OFF, OffReason.NOT_PREPARED)

    @pytest.mark.asyncio
    async def test_its_classes_are_the_allowed_ones_in_their_registry_states(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.write_class_record(class_record(INFRA, docs.ClassState.ON))
        both = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO, units_infra=TestUnitSwitch.AUTO)

        assert (await _session(access, RUST_AUTO)).classes == {RUST: docs.ClassState.LOG}
        assert (await _session(access, both)).classes == {RUST: docs.ClassState.LOG, INFRA: docs.ClassState.ON}
        _, exports = await _handed(access, both)
        assert exports[docs.ON_VARIABLE] == 'infra'

    @pytest.mark.asyncio
    async def test_the_classes_the_offline_lane_records_are_unobserved_when_allowed(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.write_class_record(class_record(INFRA, docs.ClassState.ON))
        both = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO, units_infra=TestUnitSwitch.AUTO)
        offline = both.model_copy(update={'units_offline_recording': (INFRA, docs.TestUnitClass.GUI)})

        listed, unlisted = await _session(access, offline), await _session(access, both)

        assert listed.unobserved_classes == {INFRA}
        assert unlisted.unobserved_classes == frozenset()
        assert listed.classes == unlisted.classes == {RUST: docs.ClassState.LOG, INFRA: docs.ClassState.ON}

    @pytest.mark.asyncio
    async def test_a_retry_verify_hands_every_leg_command_a_retry_session(self, tmp_path):
        access = units_access(tmp_path)

        assert (await _session(access, retry=True)).retry is True
        assert (await _session(access, retry=True, leg=Leg.LINT)).retry is True

    @pytest.mark.asyncio
    async def test_only_a_legs_first_command_is_not_a_retry(self, tmp_path):
        access = units_access(tmp_path)

        assert (await _session(access, first_of_leg=True)).retry is False
        assert (await _session(access, first_of_leg=False)).retry is True

    @pytest.mark.asyncio
    async def test_its_session_names_the_variables_the_dispatcher_gives_that_command_alone(self, tmp_path):
        async with (
            units_access(tmp_path).prepare_verify(
                RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
            ) as sessions,
            sessions.session(
                'alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT,
                dispatcher_variables=frozenset({'REIFY_VERIFY_EVENT_LOG'}),
            ) as named,
            sessions.session('alpha', Leg.LINT, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as unnamed,
        ):
            written = [
                docs.load_session((Path(handed.exports[docs.SESSION_VARIABLE]) / 'session.json').read_bytes())
                for handed in (named, unnamed)
            ]

        assert [session.dispatcher_variables for session in written] == [
            frozenset({'REIFY_VERIFY_EVENT_LOG'}), frozenset(),
        ]

    @pytest.mark.asyncio
    async def test_a_persistent_lane_and_a_drift_check_start_from_a_warm_base(self, tmp_path):
        asked: list[Path] = []

        def persistent(worktree: Path) -> bool:
            asked.append(worktree)
            return worktree == Path('/lanes/persistent')

        access = units_access(tmp_path, persistent_lane=persistent)

        assert (await _session(access, worktree=Path('/lanes/persistent'))).warm_base is True
        assert (await _session(access, dispatch_reason='drift_check')).warm_base is True
        assert (await _session(access, dispatch_reason='remote_busy')).warm_base is False
        assert Path('/lanes/persistent') in asked and _WORKTREE in asked

    @pytest.mark.asyncio
    async def test_the_stores_pins_are_pinned(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.write_pin(pins.Pin(
            pins.PinSubject.TEST_UNIT, _UNIT, RUST, docs.DivergenceKind.MISSED_INPUT, None, NOW,
        ))
        await access.store.write_pin(pins.Pin(
            pins.PinSubject.PROGRAM, PROGRAM, RUST, docs.DivergenceKind.WRONG_BUILD, None, NOW,
        ))

        session = await _session(access)

        assert session.pinned_units == {_UNIT}
        assert session.pinned_programs == {PROGRAM}

    @pytest.mark.asyncio
    async def test_flake_debt_is_matched_over_the_recorded_units(self, tmp_path):
        access = units_access(tmp_path, read_flake_debt=lambda: _debt('harness_modal::beam::cantilever', 'x::y'))
        await access.store.record_runs([run(_UNIT)], host='ws-1', evidence_event_id=7, run_id='r0')

        assert (await _session(access)).flake_debt == docs.FlakeDebt(True, frozenset({_UNIT}))

    @pytest.mark.asyncio
    async def test_flake_debt_is_matched_off_the_event_loop(self, tmp_path):
        threads: list[int] = []

        class _Watched(list[DebtRow]):
            def __iter__(self):
                threads.append(threading.get_ident())
                return super().__iter__()

        await _session(units_access(tmp_path, read_flake_debt=lambda: _Watched(_debt('x::y'))))

        assert threads and threading.get_ident() not in threads

    @pytest.mark.asyncio
    async def test_an_unreadable_ledger_is_unreadable_debt(self, tmp_path):
        session = await _session(units_access(tmp_path, read_flake_debt=lambda: None))

        assert session.flake_debt == docs.FlakeDebt(False, frozenset())

    @pytest.mark.asyncio
    async def test_the_spot_check_takes_its_share_from_config(self, tmp_path):
        config = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO, units_spot_check_share=0.25)

        assert (await _session(units_access(tmp_path), config)).spot_check.share == 0.25

    @pytest.mark.asyncio
    async def test_the_spot_check_seed_is_the_session_directorys_name(self, tmp_path):
        access = units_access(tmp_path)

        async with (
            access.prepare_verify(
                RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
            ) as sessions,
            sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as test,
        ):
            directory = Path(test.exports[docs.SESSION_VARIABLE])
            session = docs.load_session((directory / 'session.json').read_bytes())

        assert session.spot_check.seed == directory.name

    @pytest.mark.asyncio
    async def test_every_leg_reads_the_one_snapshot_the_verify_wrote(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.record_runs([run(_UNIT)], host='ws-1', evidence_event_id=7, run_id='r0')

        async with access.prepare_verify(
            RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions:
            read: list[docs.Session] = []
            for leg in (Leg.TEST, Leg.LINT):
                async with sessions.session('alpha', leg, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed:
                    directory = Path(handed.exports[docs.SESSION_VARIABLE])
                    read.append(docs.load_session((directory / 'session.json').read_bytes()))
            recordings = Path(read[0].recordings)
            assert read[1].recordings == read[0].recordings
            assert recordings.is_absolute()
            assert [cited.run.test_unit for cited in docs.load_recordings(recordings.read_bytes()).runs] == [_UNIT]

    @pytest.mark.asyncio
    async def test_the_type_leg_gets_no_session(self, tmp_path):
        async with units_access(tmp_path).prepare_verify(
            RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions:
            with pytest.raises(ValueError, match='type'):
                async with sessions.session('alpha', Leg.TYPE, leg_env={}, first_of_leg=True, timeout=_TIMEOUT):
                    pass


_RECORDED_OFFLINE = VerifyCacheConfig(
    units_rust=TestUnitSwitch.AUTO, units_infra=TestUnitSwitch.AUTO, units_offline_recording=(INFRA,),
    units_spot_check_share=0.25)


async def _recording_handed(
    access: dispatch.TestUnitsAccess, config: VerifyCacheConfig = _RECORDED_OFFLINE, *, environ: Mapping[str, str] | None = None,
) -> tuple[dispatch.VerifySessions, Mapping[str, str], docs.Session | None]:
    """What the command of an offline recording of infra is handed, and the session.json it names."""
    async with (
        access.prepare_recording(config, unit_class=INFRA, worktree=_WORKTREE, environ=environ or {}) as sessions,
        sessions.session(None, Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed,
    ):
        named = handed.exports.get(docs.SESSION_VARIABLE)
        session = None if named is None else docs.load_session((Path(named) / 'session.json').read_bytes())
        return sessions, dict(handed.exports), session


class TestTheSessionOfAnOfflineRecording:
    @pytest.mark.asyncio
    async def test_lists_its_class_alone_as_on_and_observes_it_whatever_the_registry_says(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.write_class_record(class_record(INFRA, docs.ClassState.LOG))

        _, exports, session = await _recording_handed(access)

        assert session is not None
        assert session.classes == {INFRA: docs.ClassState.ON}
        assert session.unobserved_classes == frozenset()
        assert (session.role, session.retry, session.spot_check.share) == ('background', False, 0)
        assert exports[docs.ON_VARIABLE] == 'infra'
        assert (await access.store.class_records())[INFRA].state is docs.ClassState.LOG

    @pytest.mark.asyncio
    async def test_carries_what_a_verifys_does(self, tmp_path):
        script = 'scripts/check.sh'
        access = units_access(
            tmp_path, read_flake_debt=lambda: _debt('check.sh'), persistent_lane=lambda worktree: worktree == _WORKTREE)
        await access.store.record_runs([run(script, unit_class=INFRA)], host='ws-1', evidence_event_id=7, run_id='r0')
        await access.store.write_pin(pins.Pin(
            pins.PinSubject.TEST_UNIT, script, INFRA, docs.DivergenceKind.MISSED_INPUT, None, NOW))

        _, _, recording = await _recording_handed(access)
        verify = await _session(access, _RECORDED_OFFLINE)

        assert recording is not None
        assert recording.pinned_units == verify.pinned_units == {script}
        assert recording.flake_debt == verify.flake_debt == docs.FlakeDebt(True, frozenset({script}))
        assert recording.canary is verify.canary is docs.CanaryState.DUE
        assert recording.warm_base is verify.warm_base is True

    @pytest.mark.asyncio
    async def test_reads_the_stores_recordings(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.record_runs(
            [run('scripts/check.sh', unit_class=INFRA)], host='ws-1', evidence_event_id=7, run_id='r0')

        async with (
            access.prepare_recording(_RECORDED_OFFLINE, unit_class=INFRA, worktree=_WORKTREE, environ={}) as sessions,
            sessions.session(None, Leg.TEST, leg_env={}, first_of_leg=True, timeout=None) as handed,
        ):
            assert isinstance(handed.session, Path)
            session = docs.load_session((handed.session / 'session.json').read_bytes())
            recordings = docs.load_recordings(Path(session.recordings).read_bytes())

        assert [cited.run.test_unit for cited in recordings.runs] == ['scripts/check.sh']

    @pytest.mark.asyncio
    async def test_is_none_when_its_class_is_not_allowed(self, tmp_path):
        config = _RECORDED_OFFLINE.model_copy(update={'units_infra': TestUnitSwitch.OFF})

        sessions, exports, _ = await _recording_handed(units_access(tmp_path), config)

        assert sessions.off == dispatch.Off(OffReason.NO_CLASS_ALLOWED)
        assert exports == {}

    @pytest.mark.asyncio
    async def test_is_none_when_the_environment_forces_the_cache_off(self, tmp_path):
        sessions, _, _ = await _recording_handed(units_access(tmp_path), environ={'DF_VERIFY_CACHE': 'off'})

        assert sessions.off == dispatch.Off(OffReason.FORCED_OFF)

    @pytest.mark.asyncio
    async def test_is_none_while_the_kill_switch_is_live(self, tmp_path):
        access = units_access(tmp_path)
        await access.registry.write_policy_state(PolicyState(
            disabled_until=NOW + timedelta(hours=1), reason='two leaks', streak=2, leaks=('l1', 'l2')))

        sessions, _, _ = await _recording_handed(access)

        assert sessions.off == dispatch.Off(OffReason.KILL_SWITCH, 'two leaks')

    @pytest.mark.asyncio
    async def test_is_none_when_the_client_cannot_be_built(self, tmp_path):
        access = units_access(tmp_path, build_client=ClientBuilds(dispatch.NoClient('no cc')))

        sessions, _, _ = await _recording_handed(access)

        assert sessions.off == dispatch.Off(OffReason.NO_CLIENT, 'no cc')

    @pytest.mark.asyncio
    async def test_its_record_says_it_is_no_verify_and_names_its_class(self, tmp_path):
        sessions, _, _ = await _recording_handed(units_access(tmp_path, host='ws-1'))

        record = sessions.record([])

        assert record.offline_recording
        assert (record.host, record.classes, record.unobserved) == ('ws-1', {INFRA}, frozenset())

    @pytest.mark.asyncio
    async def test_no_verifys_record_says_so_whatever_its_role(self, tmp_path):
        async with units_access(tmp_path).prepare_verify(
            _RECORDED_OFFLINE, role='background', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions:
            record = sessions.record([])

        assert (record.role, record.offline_recording) == ('background', False)


class TestAcrossVerifies:
    @pytest.mark.asyncio
    async def test_config_is_read_at_each_prepare(self, tmp_path):
        access = units_access(tmp_path)

        first, _ = await _handed(access, RUST_AUTO)
        second, exports = await _handed(access, VerifyCacheConfig())

        assert first.off is None
        assert second.off == dispatch.Off(OffReason.NO_CLASS_ALLOWED)
        assert exports == {}

    @pytest.mark.asyncio
    async def test_the_client_is_built_once_per_access(self, tmp_path):
        client = tmp_path / 'client'
        client.touch()
        builds = ClientBuilds(client)
        access = units_access(tmp_path, build_client=builds)

        await _handed(access)
        await _handed(access)

        assert builds.calls == 1

    @pytest.mark.asyncio
    async def test_a_client_that_is_gone_is_built_again_at_the_next_verify(self, tmp_path):
        client = tmp_path / 'client'
        client.touch()
        builds = ClientBuilds(client, dispatch.NoClient('no cc'))
        access = units_access(tmp_path, build_client=builds)

        await _handed(access)
        client.unlink()
        gone, _ = await _handed(access)

        assert gone.off == dispatch.Off(OffReason.NO_CLIENT, 'no cc')

    @pytest.mark.asyncio
    async def test_a_failed_build_is_tried_again_at_the_next_verify(self, tmp_path):
        builds = ClientBuilds(dispatch.NoClient('cc exited 1'), CLIENT)
        access = units_access(tmp_path, build_client=builds)

        failed, _ = await _handed(access)
        built, exports = await _handed(access)

        assert failed.off == dispatch.Off(OffReason.NO_CLIENT, 'cc exited 1')
        assert built.off is None and exports[docs.CLIENT_VARIABLE] == str(CLIENT)
        assert builds.calls == 2

    @pytest.mark.asyncio
    async def test_leaving_the_verify_removes_its_directory(self, tmp_path):
        _, exports = await _handed(units_access(tmp_path))
        session_dir = Path(exports[docs.SESSION_VARIABLE])

        assert not session_dir.exists()
        assert not session_dir.parent.exists()

    @pytest.mark.asyncio
    async def test_the_verify_carries_the_deployed_sha(self, tmp_path):
        on, _ = await _handed(units_access(tmp_path))
        off, _ = await _handed(units_access(tmp_path), VerifyCacheConfig())

        assert on.deployed == off.deployed == DEPLOYED
        assert on.second_run().off == dispatch.Off(OffReason.SECOND_RUN)
        assert on.second_run().deployed == DEPLOYED


class TestTheRealClientBuild:
    def test_runs_the_checkouts_own_entry_and_takes_the_path_it_prints(self, tmp_path):
        checkout = tmp_path / 'checkout'
        checkout.mkdir()
        (checkout / 'df_verify_units.py').write_text(
            'import sys\nassert sys.argv[1] == "--build"\nprint(sys.argv[2] + "/client-1")\n',
        )

        assert dispatch.build_client_in(checkout, tmp_path / 'bin') == tmp_path / 'bin' / 'client-1'

    def test_a_failed_build_gives_its_first_stderr_line(self, tmp_path):
        checkout = tmp_path / 'checkout'
        checkout.mkdir()
        (checkout / 'df_verify_units.py').write_text(
            'import sys\nprint("", file=sys.stderr)\nprint("no C compiler", file=sys.stderr)\nsys.exit(1)\n',
        )

        assert dispatch.build_client_in(checkout, tmp_path / 'bin') == dispatch.NoClient('no C compiler')

    def test_no_checkout_or_no_entry_builds_nothing(self, tmp_path):
        assert isinstance(dispatch.build_client_in(None, tmp_path / 'bin'), dispatch.NoClient)
        assert isinstance(dispatch.build_client_in(tmp_path, tmp_path / 'bin'), dispatch.NoClient)


async def _outcome(
    access: dispatch.TestUnitsAccess, left: Callable[[Path], None], *, timed_out: bool = False,
    config: VerifyCacheConfig = RUST_AUTO,
) -> tuple[LegSession, Path]:
    """How one test command ended that left *left* in its session directory, and that directory."""
    async with (
        access.prepare_verify(config, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={})
        as sessions,
        sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed,
    ):
        directory = Path(handed.exports[docs.SESSION_VARIABLE])
        left(directory)
        return await handed.ended(timed_out=timed_out), directory


_CLEAN = report(units=(unit_report(_UNIT),))
#: What a journal append cut short leaves, as on a full disk; the next append continues its line.
_PARTIAL_LINE = b'{"record":"fault","test_un'


class TestHowALegCommandsSessionEnded:
    @pytest.mark.asyncio
    async def test_a_session_never_used_is_unused(self, tmp_path):
        outcome, _ = await _outcome(units_access(tmp_path), lambda directory: None)

        assert (outcome.module, outcome.leg, outcome.use, outcome.report) == ('alpha', Leg.TEST, SessionUse.UNUSED, None)

    @pytest.mark.asyncio
    async def test_a_complete_report_is_reported(self, tmp_path):
        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), report=_CLEAN))

        assert outcome.use is SessionUse.REPORTED
        assert outcome.report == _CLEAN
        assert outcome.reason is None

    @pytest.mark.asyncio
    async def test_a_complete_report_with_a_shared_path_divergence_is_void(self, tmp_path):
        voided = report(divergences=(shared_path(_UNIT),))

        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), report=voided))

        assert outcome.use is SessionUse.VOID
        assert outcome.report == voided

    @pytest.mark.defect('review:15449:b2675054aa4b')
    @pytest.mark.parametrize(('left', 'reason', 'faults'), [
        pytest.param(None, UnreportedReason.NO_REPORT, 0, id='no-report'),
        pytest.param(report(complete=False), UnreportedReason.INCOMPLETE_REPORT, 0, id='incomplete'),
        pytest.param('{"schema": "df.verify-report/1"', UnreportedReason.REPORT_NOT_LOADED, 1, id='does-not-load'),
    ])
    @pytest.mark.asyncio
    async def test_a_used_session_without_a_complete_report_is_unreported_and_says_which_case(
        self, tmp_path, left, reason, faults,
    ):
        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), report=left))

        assert (outcome.use, outcome.reason) == (SessionUse.UNREPORTED, reason)
        assert len(outcome.faults) == faults
        assert outcome.report is None

    @pytest.mark.asyncio
    async def test_a_directory_that_cannot_be_read_is_unreported(self, tmp_path):
        access = units_access(tmp_path)

        async with (
            access.prepare_verify(RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False,
                                  environ={}) as sessions,
            sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed,
        ):
            directory = Path(handed.exports[docs.SESSION_VARIABLE])
            leave(directory, first_use(), report=_CLEAN)
            directory.chmod(0)
            try:
                outcome = await handed.ended(timed_out=False)
            finally:
                directory.chmod(0o700)

        assert (outcome.use, outcome.reason) == (SessionUse.UNREPORTED, UnreportedReason.SESSION_UNREADABLE)
        assert outcome.faults
        assert all('PermissionError' in fault for fault in outcome.faults)

    @pytest.mark.defect('review:15449:b2675054aa4b')
    @pytest.mark.asyncio
    async def test_the_distinct_faults_it_journalled_are_kept_and_logged_once(self, tmp_path, caplog):
        def refused(directory: Path) -> None:
            leave(directory, journal.Fault(None, 'the policy is refused'), journal.Fault('unit-1', 'prepare failed'),
                  journal.Fault('unit-2', 'prepare failed'))

        with caplog.at_level(logging.WARNING, logger=dispatch.__name__):
            outcome, _ = await _outcome(units_access(tmp_path), refused)

        assert (outcome.use, outcome.reason) == (SessionUse.UNUSED, None)
        assert outcome.faults == ('the policy is refused', 'prepare failed')
        [warning] = caplog.messages
        assert 'the policy is refused' in warning and 'prepare failed' in warning

    @pytest.mark.asyncio
    async def test_a_canary_no_call_of_it_ended_is_its_one_fault_and_logged(self, tmp_path, caplog):
        canary_due = report(canary=docs.CanaryState.DUE)

        with caplog.at_level(logging.WARNING, logger=dispatch.__name__):
            outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), report=canary_due))

        assert (outcome.use, outcome.report) == (SessionUse.REPORTED, canary_due)
        [fault] = outcome.faults
        assert 'canary' in fault
        [warning] = caplog.messages
        assert fault in warning

    @pytest.mark.asyncio
    async def test_a_canary_no_call_of_it_ended_is_named_however_many_faults_it_journalled(self, tmp_path):
        many = [journal.Fault(None, f'fault {number}') for number in range(dispatch.MAX_FAULTS)]
        canary_due = report(canary=docs.CanaryState.DUE)

        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), *many, report=canary_due))

        assert len(outcome.faults) == dispatch.MAX_FAULTS
        assert any('canary' in fault for fault in outcome.faults)

    @pytest.mark.defect('review:15453:a4109290f6f1')
    @pytest.mark.asyncio
    async def test_units_no_call_decided_are_named_however_many_faults_it_journalled(self, tmp_path):
        many = [journal.Fault(None, f'fault {number}') for number in range(dispatch.MAX_FAULTS)]
        first, second = rust_unit('beam::a'), rust_unit('beam::b')
        undecided = report(units=(unit_report(_UNIT), *(
            unit_report(unit, reason=docs.DecisionReason.UNDECIDED) for unit in (first, second))))

        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), *many, report=undecided))

        assert len(outcome.faults) == dispatch.MAX_FAULTS
        assert [fault for fault in outcome.faults if f'2 of its units, {first} ' in fault]

    @pytest.mark.asyncio
    async def test_units_run_because_the_flake_debt_cannot_be_read_are_a_fault(self, tmp_path):
        unreadable = report(units=(unit_report(_UNIT, reason=docs.DecisionReason.FLAKE_DEBT_UNREADABLE),))

        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), report=unreadable))

        assert [fault for fault in outcome.faults if 'flake debt' in fault and '1 of its units' in fault]

    @pytest.mark.defect('review:15453:bf283015ceee')
    @pytest.mark.asyncio
    async def test_units_that_fell_back_are_named_however_many_faults_it_journalled(self, tmp_path):
        many = [journal.Fault(None, f'fault {number}') for number in range(dispatch.MAX_FAULTS)]
        fell_back = (rust_unit('beam::a'), rust_unit('beam::b'))
        faults = [journal.Fault(unit, 'prepare failed') for unit in fell_back]

        outcome, _ = await _outcome(
            units_access(tmp_path), lambda d: leave(d, first_use(), *many, *faults, report=report()))

        assert (outcome.use, outcome.fell_back) == (SessionUse.REPORTED, fell_back)
        assert len(outcome.faults) == dispatch.MAX_FAULTS
        assert [fault for fault in outcome.faults if f'2 of its units, {fell_back[0]} ' in fault]

    @pytest.mark.parametrize('canary', [docs.CanaryState.NOT_DUE, docs.CanaryState.PASSED])
    @pytest.mark.asyncio
    async def test_a_canary_not_due_or_passed_is_no_fault(self, tmp_path, canary):
        outcome, _ = await _outcome(
            units_access(tmp_path), lambda d: leave(d, first_use(), report=report(canary=canary)))

        assert (outcome.use, outcome.faults) == (SessionUse.REPORTED, ())

    @pytest.mark.asyncio
    async def test_a_journal_line_that_cannot_be_read_is_a_fault(self, tmp_path):
        def torn(directory: Path) -> None:
            leave(directory, first_use(), report=_CLEAN)
            with open(directory / journal.JOURNAL, 'ab') as handle:
                handle.write(b'not a record\n')

        outcome, _ = await _outcome(units_access(tmp_path), torn)

        assert outcome.use is SessionUse.REPORTED
        assert len(outcome.faults) == 1

    @pytest.mark.asyncio
    async def test_a_partial_line_its_first_use_merged_with_leaves_it_used(self, tmp_path):
        replaying = report(units=(unit_report(_UNIT, decision=docs.TestUnitDecision.REPLAY, cites=docs.Citation(1, 7)),))

        def merged(directory: Path) -> None:
            (directory / journal.JOURNAL).write_bytes(_PARTIAL_LINE)
            leave(directory, first_use(), replayed(), report=replaying)

        outcome, _ = await _outcome(units_access(tmp_path), merged)

        assert (outcome.use, outcome.report) == (SessionUse.REPORTED, replaying)
        assert outcome.replayed is True
        assert len(outcome.faults) == 1

    @pytest.mark.asyncio
    async def test_a_journal_ending_in_a_partial_line_leaves_it_used(self, tmp_path):
        def cut_short(directory: Path) -> None:
            leave(directory, journal.Fault(None, 'no space left on device'))
            with open(directory / journal.JOURNAL, 'ab') as handle:
                handle.write(_PARTIAL_LINE)

        outcome, _ = await _outcome(units_access(tmp_path), cut_short)

        assert (outcome.use, outcome.reason) == (SessionUse.UNREPORTED, UnreportedReason.NO_REPORT)
        assert outcome.faults[0] == 'no space left on device'
        assert len(outcome.faults) == 2

    @pytest.mark.asyncio
    async def test_its_faults_are_bounded_in_number_and_length(self, tmp_path):
        many = [journal.Fault(None, f'{number} ' + 'x' * 5000) for number in range(100)]

        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, *many))

        assert len(outcome.faults) == dispatch.MAX_FAULTS
        assert all(len(fault) <= dispatch.MAX_FAULT_LENGTH for fault in outcome.faults)
        assert outcome.faults[0].startswith('0 ')

    @pytest.mark.parametrize(('end', 'failed'), [
        pytest.param(ended(exit_code=0), False, id='passed'),
        pytest.param(ended(exit_code=101), True, id='exit-code'),
        pytest.param(ended(signal=9), True, id='signal'),
    ])
    @pytest.mark.asyncio
    async def test_a_unit_ended_by_a_nonzero_exit_or_a_signal_is_a_failed_unit(self, tmp_path, end, failed):
        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use(), entered(), end))

        assert outcome.failed_units is failed
        assert outcome.unended is False

    @pytest.mark.asyncio
    async def test_a_unit_entered_and_never_ended_is_unended(self, tmp_path):
        outcome, _ = await _outcome(
            units_access(tmp_path), lambda d: leave(d, first_use(), entered('u-1'), entered('u-2'), ended('u-1')),
        )

        assert outcome.unended is True
        assert outcome.failed_units is False

    @pytest.mark.parametrize(('first', 'use'), [
        pytest.param((), SessionUse.UNUSED, id='before-its-first-use'),
        pytest.param((first_use(),), SessionUse.REPORTED, id='in-its-canary'),
    ])
    @pytest.mark.asyncio
    async def test_a_run_given_up_while_it_waited_for_the_first_call_left_its_unit_unended(self, tmp_path, first, use):
        outcome, _ = await _outcome(
            units_access(tmp_path), lambda d: leave(d, journal.Preparing('scripts/a.sh'), *first, report=report()))

        assert outcome.use is use
        assert (outcome.failed_units, outcome.unended) == (False, True)
        assert TestUnitsRecord.of(None, [outcome]).no_verdict_for(False) is NoVerdict.UNENDED

    @pytest.mark.parametrize('timed_out', [False, True])
    @pytest.mark.asyncio
    async def test_the_dispatcher_stopped_it_when_the_leg_timed_out(self, tmp_path, timed_out):
        outcome, _ = await _outcome(units_access(tmp_path), lambda d: leave(d, first_use()), timed_out=timed_out)

        assert outcome.stopped_by_dispatcher is timed_out

    @pytest.mark.asyncio
    async def test_it_names_the_classes_its_session_had_on(self, tmp_path):
        access = units_access(tmp_path)
        await access.store.write_class_record(class_record(RUST, docs.ClassState.ON))
        both = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO, units_infra=TestUnitSwitch.AUTO)

        outcome, _ = await _outcome(access, lambda d: leave(d, first_use()), config=both)

        assert outcome.classes_on == frozenset({RUST})

    @pytest.mark.asyncio
    async def test_a_collector_still_holding_its_lock_is_stopped_and_the_directory_removed(self, tmp_path):
        held: dict[str, int] = {}

        def release(_seconds: float) -> None:
            descriptor = held.pop('lock', None)
            if descriptor is not None:
                os.close(descriptor)

        def hold(directory: Path) -> None:
            leave(directory, first_use(), report=_CLEAN)
            descriptor = os.open(directory / journal.COLLECTOR_LOCK, os.O_RDWR | os.O_CREAT, 0o644)
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            held['lock'] = descriptor

        access = units_access(tmp_path, collector_seams=collector.Seams(pause=release))
        outcome, directory = await _outcome(access, hold)

        assert 'lock' not in held
        assert outcome.use is SessionUse.REPORTED
        assert not directory.exists()

    @pytest.mark.parametrize('raised', [RuntimeError('the parser broke'), OSError('disk I/O error')])
    @pytest.mark.asyncio
    async def test_a_session_that_cannot_be_ended_is_unreadable_and_keeps_what_its_journal_says(self, tmp_path, raised):
        unit_temp = tmp_path / f'{journal.UNIT_TEMP_PREFIX}failed'
        unit_temp.mkdir()
        held: dict[str, int] = {}

        def break_down(_seconds: float) -> None:
            os.close(held.pop('lock'))
            raise raised

        def hold(directory: Path) -> None:
            leave(directory, first_use(), entered('u-1', unit_temp=str(unit_temp)), ended('u-1', exit_code=101),
                  entered('u-2'), report=_CLEAN)
            held['lock'] = os.open(directory / journal.COLLECTOR_LOCK, os.O_RDWR | os.O_CREAT, 0o644)
            fcntl.flock(held['lock'], fcntl.LOCK_EX | fcntl.LOCK_NB)

        access = units_access(tmp_path, collector_seams=collector.Seams(pause=break_down))
        outcome, directory = await _outcome(access, hold)

        assert (outcome.use, outcome.reason) == (SessionUse.UNREPORTED, UnreportedReason.SESSION_UNREADABLE)
        assert (outcome.failed_units, outcome.unended) == (True, True)
        assert outcome.faults == (f'{type(raised).__name__}: {raised}',)
        assert not directory.exists()
        assert not unit_temp.exists()

    @pytest.mark.asyncio
    async def test_a_report_whose_reading_fails_is_not_loaded_and_keeps_what_its_journal_says(self, tmp_path, monkeypatch):
        def exhausted(_text: bytes) -> docs.SessionReport:
            raise MemoryError('the report is too large')

        monkeypatch.setattr(dispatch, 'load_report', exhausted)

        outcome, _ = await _outcome(
            units_access(tmp_path), lambda d: leave(d, first_use(), entered(), ended(exit_code=1), report=_CLEAN),
        )

        assert (outcome.use, outcome.reason) == (SessionUse.UNREPORTED, UnreportedReason.REPORT_NOT_LOADED)
        assert outcome.failed_units is True
        assert outcome.faults == ('MemoryError: the report is too large',)

    @pytest.mark.asyncio
    async def test_a_journal_nested_too_deep_to_parse_is_unreadable(self, tmp_path):
        def nested(directory: Path) -> None:
            leave(directory, first_use(), report=_CLEAN)
            with open(directory / journal.JOURNAL, 'ab') as handle:
                handle.write(b'[' * 200_000 + b'\n')

        outcome, directory = await _outcome(units_access(tmp_path), nested)

        assert (outcome.use, outcome.reason) == (SessionUse.UNREPORTED, UnreportedReason.SESSION_UNREADABLE)
        assert outcome.faults and all('RecursionError' in fault for fault in outcome.faults)
        assert not directory.exists()

    @pytest.mark.asyncio
    async def test_a_command_killed_with_its_collector_leaves_no_unit_temporary_directory(self, tmp_path):
        unit_temp = tmp_path / f'{journal.UNIT_TEMP_PREFIX}killed'
        unit_temp.mkdir()
        (unit_temp / 'scratch').write_text('left by the unit the kill stopped')

        outcome, _ = await _outcome(
            units_access(tmp_path), lambda d: leave(d, first_use(), entered(unit_temp=str(unit_temp))), timed_out=True,
        )

        assert (outcome.unended, outcome.stopped_by_dispatcher) == (True, True)
        assert not unit_temp.exists()

    @pytest.mark.asyncio
    async def test_the_session_directory_is_gone_once_the_command_is_done_with(self, tmp_path):
        access = units_access(tmp_path)

        async with access.prepare_verify(
            RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions:
            async with sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed:
                directory = Path(handed.exports[docs.SESSION_VARIABLE])
                leave(directory, first_use(), report=_CLEAN)
            assert not directory.exists()

    @pytest.mark.asyncio
    async def test_a_command_handed_no_session_ended_off_for_its_reason(self, tmp_path):
        outcome, _ = await _off_outcome(units_access(tmp_path), VerifyCacheConfig())

        assert (outcome.use, outcome.reason) == (SessionUse.OFF, OffReason.NO_CLASS_ALLOWED)


async def _off_outcome(access: dispatch.TestUnitsAccess, config: VerifyCacheConfig) -> tuple[LegSession, None]:
    async with (
        access.prepare_verify(config, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={})
        as sessions,
        sessions.session('alpha', Leg.LINT, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed,
    ):
        return await handed.ended(timed_out=False), None


class TestTheRecordOfAVerifysSessions:
    @pytest.mark.asyncio
    async def test_carries_its_role_its_host_and_when_each_session_was_handed_over(self, tmp_path):
        clock = [NOW]
        access = units_access(tmp_path, clock=lambda: clock[0], host='ws-1')

        async with access.prepare_verify(
            RUST_AUTO, role='merge', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions:
            clock[0] = NOW + timedelta(minutes=5)
            async with sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed:
                clock[0] = NOW + timedelta(minutes=9)
                ended = await handed.ended(timed_out=False)
            record = sessions.record([ended])

        assert (record.role, record.host) == ('merge', 'ws-1')
        assert [session.started_at for session in record.sessions] == [NOW + timedelta(minutes=5)]

    @pytest.mark.asyncio
    async def test_of_a_verify_handed_none_still_names_its_role_and_host(self, tmp_path):
        access = units_access(tmp_path, build_client=ClientBuilds(dispatch.NoClient('no cc')), host='ws-1')

        async with access.prepare_verify(
            RUST_AUTO, role='task', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions, sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=_TIMEOUT) as handed:
            record = sessions.record([await handed.ended(timed_out=False)])
            again = sessions.second_run().record([])

        assert (record.role, record.host) == (again.role, again.host) == ('task', 'ws-1')
        assert [session.started_at for session in record.sessions] == [None]

    @pytest.mark.asyncio
    async def test_carries_the_classes_whose_units_ran_unobserved(self, tmp_path):
        config = VerifyCacheConfig(
            units_rust=TestUnitSwitch.AUTO, units_infra=TestUnitSwitch.AUTO, units_offline_recording=(INFRA,))

        async with units_access(tmp_path).prepare_verify(
            config, role='merge', worktree=_WORKTREE, dispatch_reason=None, retry=False, environ={},
        ) as sessions:
            record = sessions.record([])

        assert (record.classes, record.unobserved) == ({RUST, INFRA}, {INFRA})

    def test_of_a_verify_given_no_access_names_neither(self):
        record = dispatch.VerifySessions.off_for(OffReason.NO_ACCESS, deployed=None).record([])

        assert (record.role, record.host) == (None, None)


class TestSettlingAVerifysRecord:
    """R1 decided from the sessions alone, then R2: every replay's citation backed by the store, in one read."""

    @pytest.mark.asyncio
    async def test_a_replay_citing_a_live_recording_keeps_the_verdict(self, tmp_path):
        access = units_access(tmp_path)
        [recording] = await access.store.record_runs([run(_UNIT)], host='ws-1', evidence_event_id=7, run_id='r0')
        record = _record(_replaying(recording.citation))

        settled = await access.settle(record, passed=True)

        assert settled.no_verdict is None
        assert settled.unbacked == ()

    @pytest.mark.asyncio
    async def test_a_replay_citing_no_live_recording_is_no_verdict_unbacked(self, tmp_path):
        access = units_access(tmp_path)
        [recording] = await access.store.record_runs([run(_UNIT)], host='ws-1', evidence_event_id=7, run_id='r0')
        stray = docs.Citation(recording.recording_id, 99)
        record = _record(_replaying(recording.citation), _replaying(stray, rust_unit('beam::plate')))

        settled = await access.settle(record, passed=True)

        assert settled.no_verdict is NoVerdict.UNBACKED
        assert settled.unbacked == (stray,)

    @pytest.mark.parametrize('evicted', [True, False])
    @pytest.mark.asyncio
    async def test_a_pass_that_left_a_program_out_on_a_build_a_wrong_build_evicted_is_no_verdict(self, tmp_path, evicted):
        access = units_access(tmp_path)
        [recording] = await access.store.record_runs([run(_UNIT)], host='ws-1', evidence_event_id=7, run_id='r0')
        [made] = await access.store.record_builds([build()], host='ws-1', evidence_event_id=7, run_id='r0')
        if evicted:
            await access.store.record_divergences([divergence(docs.DivergenceKind.WRONG_BUILD, PROGRAM)])
        left_out = docs.LeftOutProgram(PROGRAM, made.build.tests, made.citation)
        session = _replaying(recording.citation)
        assert session.report is not None
        session = dataclasses.replace(session, report=dataclasses.replace(session.report, left_out=(left_out,)))

        settled = await access.settle(_record(session), passed=True)

        assert (settled.no_verdict, settled.unbacked) == (
            (NoVerdict.UNBACKED, (made.citation,)) if evicted else (None, ()))

    @pytest.mark.asyncio
    async def test_the_citations_are_backed_in_one_read(self, tmp_path):
        calls: list[int] = []

        class _Counting(units.TestUnitStore):
            async def backed(self, citations):
                cited = tuple(citations)
                calls.append(len(cited))
                return frozenset(cited)

        access = units_access(tmp_path, store=_Counting(tmp_path / 'verify_cache.db', clock=lambda: NOW))
        record = _record(
            _replaying(docs.Citation(1, 7)), _replaying(docs.Citation(2, 7), rust_unit('beam::plate')),
        )

        assert (await access.settle(record, passed=True)).no_verdict is None
        assert calls == [2]

    @pytest.mark.asyncio
    async def test_an_r1_no_verdict_is_settled_without_reading_the_store(self, tmp_path):
        access = units_access(tmp_path, store=_UnreadableStore(tmp_path / 'verify_cache.db', clock=lambda: NOW))
        voided = LegSession(
            'alpha', Leg.TEST, SessionUse.VOID, None, report(divergences=(shared_path(_UNIT),)), False, False, False,
            frozenset(),
        )

        settled = await access.settle(_record(voided), passed=True)

        assert settled.no_verdict is NoVerdict.VOID


def _replaying(cites: docs.Citation, test_unit: str = _UNIT) -> LegSession:
    replayed = unit_report(test_unit, decision=docs.TestUnitDecision.REPLAY, cites=cites)
    return LegSession(
        'alpha', Leg.TEST, SessionUse.REPORTED, None, report(units=(replayed,)), False, False, False,
        frozenset({RUST}),
    )


def _record(*sessions: LegSession) -> TestUnitsRecord:
    return TestUnitsRecord.of(DEPLOYED, sessions)
