"""The test-unit cache's entry (``df_verify_units``): ``session --store`` preparing a session on a
private store with its recordings, ``close [--show]`` writing the session's report, printing each
unit's line from it and admitting it into a private store, and ``prepare``, ``collect`` and ``run``
handing over to the units modules and the built client
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaves B and C2).

Medium: the store is sqlite on tmp_path, and main(argv) runs in-process. The tracer probe, the
collector spawn, the clocks, the report's asks and the exec are injected through main's seams, so
nothing is spawned.
"""
from __future__ import annotations

import asyncio
import json
import shlex
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NoReturn

import pytest
from orchestrator.verify_cache.units import (
    canary,
    client_setup,
    collector,
    decide,
    journal,
    later_runs,
    parts,
)
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import session as session_report
from orchestrator.verify_cache.units.observations import (
    Asked,
    Live,
    LiveCause,
    NotAskable,
    UnitWrite,
)
from orchestrator.verify_cache.units.pins import Pin, PinSubject
from orchestrator.verify_cache.units.store import TestUnitStore

import df_verify_units
from df_child_trace import Tracer

pytestmark = pytest.mark.medium

NOW = datetime(2026, 12, 25, 19, 0, tzinfo=UTC)
R = docs.NotRecordedReason
POLICY = 'schema = "df.verify-policy/1"\n'


#: What the report's asks answer now, by path; a path not here answers as it was stored.
ANSWERS_NOW: dict[str, str] = {}
STORED_ANSWERS = {'data.txt': 'blob:abc', 'out/shared.txt': 'sha256:before'}


def _ask_now(_kind: parts.ObservationKind, path: str) -> Asked | NotAskable:
    return Asked(ANSWERS_NOW.get(path, STORED_ANSWERS.get(path, 'answer')), 0)


REPORT_SEAMS = session_report.Seams(ask=lambda _session_dir, _key: _ask_now, host=lambda: 'h1')


def _seams(**changes: object) -> df_verify_units.Seams:
    return replace(df_verify_units.Seams(clock=lambda: NOW, host=lambda: 'h1', report=REPORT_SEAMS), **changes)


def _exports(out: str) -> dict[str, str]:
    """Each printed `export NAME=value` line, read back as a shell would."""
    exported: dict[str, str] = {}
    for line in out.splitlines():
        verb, assignment = shlex.split(line)
        assert verb == 'export'
        name, _, value = assignment.partition('=')
        exported[name] = value
    return exported


def _only_session(store: Path) -> Path:
    [session_dir] = (store / df_verify_units.SESSIONS_DIR).iterdir()
    return session_dir


def _load(session_dir: Path) -> docs.Session:
    return docs.load_session((session_dir / journal.SESSION_FILE).read_bytes())


def _session_dir(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Path:
    store = tmp_path / 'store'
    assert df_verify_units.main(['session', '--store', str(store), '--client', '/opt/c'], seams=_seams()) == 0
    capsys.readouterr()
    return _only_session(store)


class TestSession:
    def test_session_store_prepares_a_session_and_prints_its_exports(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        store = tmp_path / 'store'
        db = TestUnitStore(store / 'verify_cache.db')
        asyncio.run(db.write_pin(Pin(
            PinSubject.TEST_UNIT, 'scripts/a.sh', docs.TestUnitClass.INFRA, docs.DivergenceKind.MISSED_INPUT, None, NOW,
        )))
        asyncio.run(db.write_pin(Pin(
            PinSubject.PROGRAM, 'beam@test', docs.TestUnitClass.RUST, docs.DivergenceKind.WRONG_BUILD, None, NOW,
        )))
        client = '/opt/verify units/client'

        status = df_verify_units.main(
            ['session', '--store', str(store), '--on', 'rust', '--client', client], seams=_seams(),
        )

        assert status == 0
        session_dir = _only_session(store)
        session = _load(session_dir)
        assert dict(session.classes) == {
            docs.TestUnitClass.RUST: docs.ClassState.ON, docs.TestUnitClass.INFRA: docs.ClassState.LOG,
            docs.TestUnitClass.GUI: docs.ClassState.LOG,
        }
        assert session.pinned_units == {'scripts/a.sh'}
        assert session.pinned_programs == {'beam@test'}
        assert session.flake_debt == docs.FlakeDebt(True, frozenset())
        assert session.spot_check.share == 0
        assert session.canary is docs.CanaryState.NOT_DUE
        assert session.retry is False
        assert session.role == 'task'
        assert session.stop_at == NOW + timedelta(hours=24)
        assert session.recordings == str(session_dir / 'recordings')
        assert _exports(capsys.readouterr().out) == {
            'DF_VERIFY_UNITS': client, 'DF_VERIFY_UNITS_SESSION': str(session_dir), 'DF_VERIFY_UNITS_ON': 'rust',
        }

    def test_without_on_every_class_is_in_log_and_the_role_is_the_one_given(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        store = tmp_path / 'store'

        status = df_verify_units.main(
            ['session', '--store', str(store), '--client', '/opt/c', '--role', 'merge'], seams=_seams(),
        )

        assert status == 0
        session = _load(_only_session(store))
        assert set(session.classes.values()) == {docs.ClassState.LOG}
        assert set(session.classes) == set(docs.TestUnitClass)
        assert session.role == 'merge'
        assert _exports(capsys.readouterr().out)['DF_VERIFY_UNITS_ON'] == ''

    def test_each_session_gets_a_directory_of_its_own(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        store = tmp_path / 'store'
        for _ in range(2):
            assert df_verify_units.main(['session', '--store', str(store), '--client', '/opt/c'], seams=_seams()) == 0

        assert len(list((store / df_verify_units.SESSIONS_DIR).iterdir())) == 2

    def test_the_session_holds_the_private_stores_recordings_and_names_the_store(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        store = tmp_path / 'store'
        db = TestUnitStore(store / 'verify_cache.db', clock=lambda: NOW)
        asyncio.run(db.record_runs([_recording('scripts/reads.sh')], host='h1', evidence_event_id=1, run_id='s0'))

        assert df_verify_units.main(['session', '--store', str(store), '--client', '/opt/c'], seams=_seams()) == 0

        session_dir = _only_session(store)
        recordings = Path(_load(session_dir).recordings).read_text()
        assert recordings == docs.dump_recordings(asyncio.run(db.snapshot()))
        [cited] = docs.load_recordings(recordings).runs_of('scripts/reads.sh')
        assert cited.run == _recording('scripts/reads.sh')
        unit_slice = Path(f'{_load(session_dir).recordings}{decide.SLICES_SUFFIX}') / decide.decision_key('scripts/reads.sh')
        assert docs.load_recordings(unit_slice.read_bytes()).runs_of('scripts/reads.sh') == (cited,)
        assert (session_dir / journal.PRIVATE_STORE).read_text() == str(store.absolute())

    def test_an_empty_store_gives_a_session_no_recordings(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        session_dir = _session_dir(tmp_path, capsys)

        recordings = docs.load_recordings(Path(_load(session_dir).recordings).read_bytes())

        assert (recordings.runs, recordings.builds) == ((), ())

    def test_an_unknown_on_class_exits_2_naming_it(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        store = tmp_path / 'store'

        with pytest.raises(SystemExit) as raised:
            df_verify_units.main(['session', '--store', str(store), '--on', 'cobol', '--client', 'c'], seams=_seams())

        assert raised.value.code == 2
        assert 'cobol' in capsys.readouterr().err
        assert not (store / df_verify_units.SESSIONS_DIR).exists()


START = parts.ProcessStart(env={'PATH': '/usr/bin'}, cpus=2, affinity=(0, 1), limits={})


def _command(test_unit: str) -> parts.TestUnitCommand:
    return parts.TestUnitCommand(('sh', test_unit), '@DF_CHECKOUT@', START)


_DATA_READ = parts.Observation(parts.ObservationKind.TRACKED, 'data.txt', 'blob:abc')


def _recording(test_unit: str, *observations: parts.Observation) -> docs.RecordedRun:
    return docs.RecordedRun(
        test_unit=test_unit, unit_class=docs.TestUnitClass.INFRA, code=(), command=_command(test_unit),
        launch=parts.RecordedLaunch(START, files={}, facts={}),
        observations=parts.ObservationSet(observations or (_DATA_READ,)),
        outputs=(), cpu_seconds=0.75, wall_seconds=1.0, ran_at=NOW - timedelta(hours=1),
    )


def _collected(unit_dir: str, test_unit: str, **changes: object) -> collector.CollectedUnit:
    unit = collector.CollectedUnit(
        test_unit=test_unit, unit_class=docs.TestUnitClass.INFRA, unit_dir=unit_dir, attempt=1,
        ended=docs.TestUnitEnding.PASSED, exit_code=0, signal=None, started_at=NOW, wall_seconds=1.25,
        cpu_seconds=0.5, tracer_cpu_seconds=0.03, command=_command(test_unit), outputs=(),
        observations=parts.ObservationSet((_DATA_READ,)), writes=(), live=(),
        reasons=frozenset(), fault=None,
    )
    return replace(unit, **changes)


RECORDED = _collected('u-000001', 'scripts/reads.sh')
NOT_RECORDED = _collected(
    'u-000002', 'scripts/writes.sh', ended=docs.TestUnitEnding.FAILED, exit_code=1, cpu_seconds=0.25,
    tracer_cpu_seconds=None,
    observations=parts.ObservationSet((
        parts.Observation(parts.ObservationKind.ABSENT, 'missing.txt', '{"absent":true}'),
    )),
    writes=(UnitWrite('rename', 'out.txt'),), live=(Live(LiveCause.CONNECTION, '10.0.0.1:443'),),
    reasons=frozenset({R.FAILED, R.WROTE_OUTSIDE, R.LIVE}),
)


POLICY_KEY = 'cd' * 8


def _with_collected(session_dir: Path, *units: collector.CollectedUnit, command_matched: bool | None = None) -> None:
    """Each of *units* entered, ended and collected, in order."""
    for index, unit in enumerate(units):
        journal.unit_directory(session_dir, unit.unit_dir).mkdir(parents=True)
        journal.append(session_dir, journal.Entered(
            test_unit=unit.test_unit, unit_class=unit.unit_class, attempt=unit.attempt, limit_seconds=None,
            unit_dir=unit.unit_dir, policy_key=POLICY_KEY, untraced_reason=None, started_ns=1_000 + index, pid=1,
            cwd='/w', unit_temp=f'/scratch/units/df-unit-{unit.unit_dir}', command_matched=command_matched,
        ))
        journal.append(session_dir, journal.Ended(unit.unit_dir, unit.exit_code, None, False, unit.cpu_seconds, 0.5))
        collector.dump_collected(session_dir, unit)


def _hold(session_dir: Path, cited: docs.CitedRun) -> docs.CitedRun:
    """*cited*, put among the session's recordings, where a decision that holds it finds it."""
    path = Path(_load(session_dir).recordings)
    others = [run for run in docs.load_recordings(path.read_bytes()).runs if run.cites != cited.cites]
    decide.write_recordings(path, docs.SessionRecordings((*others, cited), ()))
    return cited


FAILED = _collected('u-000009', 'scripts/size.sh', ended=docs.TestUnitEnding.FAILED, exit_code=7, reasons=frozenset({R.FAILED}))


def _failed_though_held(session_dir: Path) -> None:
    """FAILED entered, ended and collected, having held a recording whose run took a second and whose
    command was its own."""
    cited = _hold(session_dir, docs.CitedRun(docs.Citation(1, 1), _recording(FAILED.test_unit)))
    decide.write_decision(session_dir, decide.Decided(
        FAILED.test_unit, FAILED.unit_class, docs.TestUnitDecision.WOULD_REPLAY, docs.DecisionReason.HELD, cited,
    ))
    _with_collected(session_dir, FAILED, command_matched=True)


def _later_run_ended(session_dir: Path, number: int, exit_code: int) -> None:
    """What the grant and the client leave of FAILED's later run *number*, its test having started."""
    journal.append(session_dir, journal.LaterRunGranted(FAILED.unit_dir, number, 20.0, '/scratch/units/df-unit-later'))
    directory = journal.later_run_directory(session_dir, FAILED.unit_dir, number)
    directory.mkdir()
    (directory / journal.TRACE).write_text('200 execve("/usr/bin/sh", ["sh"], 0x7ffd2427ab60 /* 9 vars */) = 0\n')
    journal.append(session_dir, journal.LaterRunEnded(FAILED.unit_dir, number, exit_code, None, False, 1.0))


def _limit_file(session_dir: Path, number: int) -> Path:
    return journal.later_run_directory(session_dir, FAILED.unit_dir, number) / journal.LATER_LIMIT


class TestLaterRun:
    def _asked(self, session_dir: Path, number: int, *more: str) -> int:
        return df_verify_units.main([
            'later-run', '--session', str(session_dir), '--unit', FAILED.test_unit, '--unit-dir', FAILED.unit_dir,
            '--unit-temp', '/scratch/units/df-unit-later', '--number', str(number), '--first-seconds', '1.25',
            '--elapsed', '1.5', *more,
        ], seams=_seams())

    def test_a_granted_run_leaves_its_limit_for_the_client(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _failed_though_held(session_dir)

        assert self._asked(session_dir, 1) == 0

        assert float(_limit_file(session_dir, 1).read_text()) == pytest.approx(later_runs.cap(1.25))
        assert capsys.readouterr() == ('', '')

    def test_with_too_little_time_it_exits_0_leaves_no_limit_and_says_why(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _failed_though_held(session_dir)

        assert self._asked(session_dir, 1, '--limit', '3') == 0

        assert not _limit_file(session_dir, 1).exists()
        said = capsys.readouterr().err
        assert FAILED.test_unit in said and '1.5s are left of --limit' in said, said

    def test_once_two_agree_it_exits_0_and_says_nothing(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _failed_though_held(session_dir)
        for number in (1, 2):
            _later_run_ended(session_dir, number, 7)

        assert self._asked(session_dir, 3) == 0

        assert not _limit_file(session_dir, 3).exists()
        assert capsys.readouterr() == ('', '')

    @pytest.mark.parametrize('damaged', ['decision', 'session'])
    def test_a_decision_or_a_session_that_cannot_be_read_exits_1_naming_the_unit(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], damaged: str,
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _failed_though_held(session_dir)
        decided = session_dir / journal.DECIDED_DIR / decide.decision_key(FAILED.test_unit) / journal.DECISION
        (decided if damaged == 'decision' else session_dir / journal.SESSION_FILE).write_text('{}')

        assert self._asked(session_dir, 1) == 1

        assert FAILED.test_unit in capsys.readouterr().err
        assert not _limit_file(session_dir, 1).exists()


def _replayed(session_dir: Path, recording: docs.RecordedRun) -> None:
    """*recording*'s unit decided to replay from it, and replayed."""
    cited = _hold(session_dir, docs.CitedRun(docs.Citation(1, 1), recording))
    decide.write_decision(session_dir, decide.Decided(
        recording.test_unit, recording.unit_class, docs.TestUnitDecision.REPLAY, docs.DecisionReason.HELD, cited,
    ))
    journal.append(session_dir, journal.Replayed(
        test_unit=recording.test_unit, unit_class=recording.unit_class, attempt=1, started_ns=999, pid=1,
        policy_key=POLICY_KEY,
    ))


def _store(session_dir: Path) -> TestUnitStore:
    return TestUnitStore(session_dir.parent.parent / 'verify_cache.db', clock=lambda: NOW)


@pytest.fixture(autouse=True)
def _answers_as_stored() -> None:
    ANSWERS_NOW.clear()


class TestClose:
    def test_close_prints_one_line_per_unit_with_its_verdict(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, RECORDED, NOT_RECORDED)

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 0
        assert capsys.readouterr().out.splitlines() == [
            'scripts/reads.sh run undecided, passed, cpu 0.500s, tracer cpu 0.030s, recorded',
            'scripts/writes.sh run undecided, failed (exit 1), cpu 0.250s, tracer cpu -, '
            'not recorded: failed, live, wrote_outside',
        ]

    def test_close_prints_a_replayed_unit_and_a_held_one_that_ran_from_the_report(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _replayed(session_dir, _recording('scripts/replays.sh'))
        decide.write_decision(session_dir, decide.Decided(
            'scripts/reads.sh', docs.TestUnitClass.INFRA, docs.TestUnitDecision.WOULD_REPLAY, docs.DecisionReason.HELD,
            _hold(session_dir, docs.CitedRun(docs.Citation(2, 1), _recording('scripts/reads.sh'))),
        ))
        _with_collected(session_dir, RECORDED, command_matched=True)

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 0
        assert capsys.readouterr().out.splitlines() == [
            'scripts/replays.sh replay held, replayed, cpu -, tracer cpu -',
            'scripts/reads.sh would_replay held, passed, cpu 0.500s, tracer cpu 0.030s, recorded',
        ]

    def test_close_names_what_no_longer_answered_for_a_unit_whose_recording_no_longer_held(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        decide.write_decision(session_dir, decide.Decided(
            'scripts/reads.sh', docs.TestUnitClass.INFRA, docs.TestUnitDecision.RUN, docs.DecisionReason.NOT_HELD, None,
            docs.Unheld(parts.ObservationKind.TRACKED, 'crates/reify-eval/data/beam.json'),
        ))
        decide.write_decision(session_dir, decide.Decided(
            'scripts/writes.sh', docs.TestUnitClass.INFRA, docs.TestUnitDecision.RUN, docs.DecisionReason.NO_RECORDING,
            None,
        ))
        _with_collected(session_dir, RECORDED, NOT_RECORDED)

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        not_held, no_recording = capsys.readouterr().out.splitlines()
        assert not_held == (
            'scripts/reads.sh run not_held, passed, cpu 0.500s, tracer cpu 0.030s, '
            'no longer answers: tracked crates/reify-eval/data/beam.json, recorded'
        )
        assert no_recording.startswith('scripts/writes.sh run no_recording, ') and 'no longer' not in no_recording

    def test_close_deletes_the_temporary_directory_of_a_unit_that_never_ended_and_reports_it_unended(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        unit_temp = tmp_path / f'{journal.UNIT_TEMP_PREFIX}killed'
        (unit_temp / 'left').mkdir(parents=True)
        journal.unit_directory(session_dir, 'u-killed').mkdir(parents=True)
        journal.append(session_dir, journal.Entered(
            test_unit='scripts/killed.sh', unit_class=docs.TestUnitClass.INFRA, attempt=1, limit_seconds=None,
            unit_dir='u-killed', policy_key=POLICY_KEY, untraced_reason=None, started_ns=1_000, pid=1, cwd='/w',
            unit_temp=str(unit_temp),
        ))

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        assert not unit_temp.exists()
        [line] = capsys.readouterr().out.splitlines()
        assert line.startswith('scripts/killed.sh run undecided, unended, '), line

    def test_a_unit_only_the_reports_checks_refuse_is_printed_not_recorded_at_close(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        shared = parts.Observation(parts.ObservationKind.FILE, 'out/shared.txt', 'sha256:before')
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, _collected(
            'u-000003', 'scripts/shared.sh', observations=parts.ObservationSet((shared,)),
        ))
        ANSWERS_NOW['out/shared.txt'] = 'sha256:after'

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        assert capsys.readouterr().out.splitlines() == [
            'scripts/shared.sh run undecided, passed, cpu 0.500s, tracer cpu 0.030s, not recorded at close',
        ]
        assert docs.load_report((session_dir / journal.REPORT).read_bytes()).not_recorded[R.SHARED_PATH] == 1

    def test_close_writes_the_sessions_report(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, RECORDED, NOT_RECORDED)

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        report = docs.load_report((session_dir / journal.REPORT).read_bytes())
        assert report == session_report.build_report(session_dir, REPORT_SEAMS)
        assert report.complete and report.host == 'h1'
        assert [unit.test_unit for unit in report.units] == ['scripts/reads.sh', 'scripts/writes.sh']
        assert [run.test_unit for run in report.recordings] == ['scripts/reads.sh']
        assert report.not_recorded[R.FAILED] == 1

    def test_close_admits_the_reports_recordings_into_the_private_store(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, RECORDED, NOT_RECORDED)

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        admitted = asyncio.run(_store(session_dir).recordings(['scripts/reads.sh', 'scripts/writes.sh']))
        [recording] = admitted['scripts/reads.sh']
        assert 'scripts/writes.sh' not in admitted
        assert (recording.host, recording.run_id) == ('h1', session_dir.name)
        assert recording.evidence_event_id == df_verify_units.PRIVATE_STORE_EVENT_ID == 1
        report = docs.load_report((session_dir / journal.REPORT).read_bytes())
        assert (recording.run,) == report.recordings

    def test_a_session_without_the_private_store_mark_admits_nothing(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        (session_dir / journal.PRIVATE_STORE).unlink()
        _with_collected(session_dir, RECORDED)

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        assert (session_dir / journal.REPORT).exists()
        assert asyncio.run(_store(session_dir).recordings(['scripts/reads.sh'])) == {}

    def test_a_replay_voided_by_a_shared_path_is_evicted_from_the_private_store(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        shared = parts.Observation(parts.ObservationKind.FILE, 'out/shared.txt', 'sha256:before')
        voided, kept = _recording('scripts/voided.sh', shared), _recording('scripts/kept.sh')
        session_dir = _session_dir(tmp_path, capsys)
        asyncio.run(_store(session_dir).record_runs([voided, kept], host='h1', evidence_event_id=1, run_id='s0'))
        _replayed(session_dir, voided)
        ANSWERS_NOW['out/shared.txt'] = 'sha256:after'

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        report = docs.load_report((session_dir / journal.REPORT).read_bytes())
        assert report.void
        assert [(divergence.kind, divergence.subject) for divergence in report.divergences] == [
            (docs.DivergenceKind.SHARED_PATH, 'scripts/voided.sh'),
        ]
        assert set(asyncio.run(_store(session_dir).recordings(['scripts/voided.sh', 'scripts/kept.sh']))) == {
            'scripts/kept.sh',
        }

    def test_close_prints_each_divergence_evicts_and_pins_its_unit_and_the_next_session_pins_it(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        asyncio.run(_store(session_dir).record_runs([_recording(FAILED.test_unit)], host='h1', evidence_event_id=1, run_id='s0'))
        _failed_though_held(session_dir)
        for number, exit_code in enumerate((7, 0, 7), start=1):
            _later_run_ended(session_dir, number, exit_code)

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        assert capsys.readouterr().out.splitlines()[-1] == (
            f'divergence missed_input {FAILED.test_unit}, later runs: failed passed failed')
        assert asyncio.run(_store(session_dir).recordings([FAILED.test_unit])) == {}
        [pin] = asyncio.run(_store(session_dir).pins())
        assert (pin.subject, pin.divergence, pin.task) == (FAILED.test_unit, docs.DivergenceKind.MISSED_INPUT, None)
        following = df_verify_units.new_session(
            session_dir.parent.parent, '/opt/c', on=frozenset(), role='task', seams=_seams())
        assert _load(following.directory).pinned_units == {FAILED.test_unit}

    def test_close_marks_in_the_private_store_a_recording_whose_command_differed_under_its_launch(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        program, program_path = 'fixture::units@debug', '/w/target/debug/deps/units-0123'
        unit = docs.rust_unit_id(program, 'tests::one')
        launch = parts.RecordedLaunch(START, files={}, facts={'nextest': '1'})
        held = replace(_recording(unit), unit_class=docs.TestUnitClass.RUST, code=('identity-1',), launch=launch)
        session_dir = _session_dir(tmp_path, capsys)
        [admitted] = asyncio.run(_store(session_dir).record_runs([held], host='h1', evidence_event_id=1, run_id='s0'))
        saved = docs.SavedPass(docs.TestUnitClass.RUST, launch, (
            docs.SavedProgram(program, program_path, 'identity-1', ('tests::one',), None),
        ))
        (session_dir / journal.PASSES_DIR).mkdir()
        (session_dir / journal.PASSES_DIR / 'pass-1').write_text(docs.dump_pass(saved))
        journal.append(session_dir, journal.Opened(NOW, 'pass-1', (program_path,)))
        decide.write_decision(session_dir, decide.Decided(
            unit, docs.TestUnitClass.RUST, docs.TestUnitDecision.WOULD_REPLAY, docs.DecisionReason.HELD,
            _hold(session_dir, docs.CitedRun(admitted.citation, held)),
        ))
        differing = replace(_command(unit), start=replace(START, env={**START.env, 'DF_NEW': 'x'}))
        _with_collected(session_dir, RECORDED)
        _with_collected(session_dir, _collected(
            'u-000004', unit, unit_class=docs.TestUnitClass.RUST, ended=docs.TestUnitEnding.FAILED, exit_code=1,
            command=differing, reasons=frozenset({R.FAILED}),
        ), command_matched=False)

        assert df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams()) == 0

        report = docs.load_report((session_dir / journal.REPORT).read_bytes())
        [reported] = [reported for reported in report.units if reported.test_unit == unit]
        assert (reported.reason, reported.of_no_use_to_begin) == (docs.DecisionReason.COMMAND_DIFFERS, True)
        assert [run.test_unit for run in report.recordings] == [RECORDED.test_unit]
        snapshot = asyncio.run(_store(session_dir).snapshot())
        [cited] = snapshot.runs_of(unit)
        assert (cited.cites, cited.run, cited.of_no_use_to_begin) == (admitted.citation, held, True)
        assert [cited.of_no_use_to_begin for cited in snapshot.runs_of(RECORDED.test_unit)] == [False]

    def test_a_report_close_cannot_build_exits_1_naming_why(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        journal.append(session_dir, journal.Replayed(
            test_unit='scripts/undecided.sh', unit_class=docs.TestUnitClass.INFRA, attempt=1, started_ns=1, pid=1,
            policy_key=POLICY_KEY,
        ))

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 1
        assert 'scripts/undecided.sh' in capsys.readouterr().err
        assert not (session_dir / journal.REPORT).exists()

    def test_a_decision_that_cannot_be_typed_is_no_report_yet_close_still_names_the_faults(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _replayed(session_dir, _recording('scripts/replays.sh'))
        decision = session_dir / journal.DECIDED_DIR / decide.decision_key('scripts/replays.sh') / journal.DECISION
        decision.write_text(json.dumps({**json.loads(decision.read_text()), 'class': 3}))
        journal.append(session_dir, journal.Fault('scripts/env.sh', 'prepare wrote no conf for the policy'))

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 1
        err = capsys.readouterr().err
        assert f'close: no report for {session_dir}' in err
        assert 'scripts/env.sh: prepare wrote no conf for the policy' in err
        assert not (session_dir / journal.REPORT).exists()

    def test_close_show_also_prints_each_observation_write_and_live_item(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, RECORDED, NOT_RECORDED)

        status = df_verify_units.main(['close', '--session', str(session_dir), '--show'], seams=_seams())

        assert status == 0
        lines = capsys.readouterr().out.splitlines()
        assert lines[0].startswith('scripts/reads.sh')
        assert '  observation tracked data.txt blob:abc' in lines
        assert '  observation absent missing.txt {"absent":true}' in lines
        assert '  write rename out.txt' in lines
        assert '  live connection 10.0.0.1:443' in lines
        assert lines.index('  write rename out.txt') > lines.index(next(line for line in lines if 'writes.sh' in line))

    def test_close_reads_the_session_from_the_environment_and_stops_the_collector(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, RECORDED)
        monkeypatch.setenv('DF_VERIFY_UNITS_SESSION', str(session_dir))

        status = df_verify_units.main(['close'], seams=_seams())

        assert status == 0
        assert (session_dir / journal.COLLECTOR_STOP).exists()
        assert 'scripts/reads.sh' in capsys.readouterr().out

    def test_close_names_a_journal_line_that_is_no_record_and_exits_1_after_printing_every_unit(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, RECORDED)
        with (session_dir / journal.JOURNAL).open('a') as lines:
            lines.write('{"record":"exploded"}\n')

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 1
        printed = capsys.readouterr()
        assert 'scripts/reads.sh' in printed.out
        assert 'byte ' in printed.err and 'exploded' in printed.err

    def test_close_names_each_journalled_fault(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        journal.append(session_dir, journal.Fault('scripts/env.sh', 'prepare wrote no conf for the policy'))
        journal.append(session_dir, journal.Fault(None, 'the policy is refused'))

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 0
        err = capsys.readouterr().err
        assert 'scripts/env.sh: prepare wrote no conf for the policy' in err
        assert 'the session: the policy is refused' in err

    def test_close_without_a_session_exits_2(
        self, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv('DF_VERIFY_UNITS_SESSION', raising=False)

        assert df_verify_units.main(['close'], seams=_seams()) == 2
        assert 'DF_VERIFY_UNITS_SESSION' in capsys.readouterr().err


class _Spawns:
    def __init__(self) -> None:
        self.sessions: list[Path] = []

    def __call__(self, session_dir: Path) -> None:
        self.sessions.append(session_dir)


class TestHandOver:
    def test_prepare_writes_the_client_conf_through_client_setup(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        policy = tmp_path / 'w' / 'policy.toml'
        policy.parent.mkdir()
        policy.write_text(POLICY)
        spawns = _Spawns()
        seams = _seams(
            probe=lambda shim: Tracer(tmp_path / 'strace', shim), spawn_collector=spawns,
            top_level=lambda directory: directory,
        )

        status = df_verify_units.main(
            ['prepare', '--session', str(session_dir), '--policy', str(policy), '--shim', str(tmp_path / 'shim.so')],
            seams=seams,
        )

        assert status == 0
        conf = client_setup.read_client_conf(
            session_dir / journal.CLIENT_DIR / client_setup.policy_key(str(policy)),
        )
        assert conf.policy == POLICY.encode()
        assert conf.root == str(policy.parent)
        assert spawns.sessions == [session_dir]

    @pytest.mark.parametrize('call', ['prepare', 'begin', 'open'])
    def test_the_first_call_of_a_session_it_is_due_in_runs_the_entrys_canary(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], call: str,
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        due = replace(_load(session_dir), canary=docs.CanaryState.DUE)
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(due))
        policy, programs, shim = tmp_path / 'policy.toml', tmp_path / 'programs.json', tmp_path / 'shim.so'
        policy.write_text(POLICY)
        programs.write_text(json.dumps({
            'schema': docs.PROGRAMS_SCHEMA, 'class': 'rust', 'launch': {'files': [], 'facts': {}}, 'programs': []}))
        ran: list[tuple[Path, Path]] = []

        def failing(directory: Path, its_shim: Path) -> canary.CanaryRun:
            ran.append((directory, its_shim))
            return canary.CanaryRun(docs.CanaryState.FAILED, 'broken here')

        df_verify_units.main(
            [call, '--session', str(session_dir), '--policy', str(policy), '--shim', str(shim),
             *([] if call == 'prepare' else ['--programs', str(programs)])],
            seams=_seams(
                probe=lambda shim: Tracer(tmp_path / 'strace', shim), spawn_collector=_Spawns(),
                top_level=lambda directory: directory, canary=failing,
                collector=collector.Seams(clock=iter(range(0, 10**6, 1000)).__next__, pause=lambda seconds: None),
            ),
        )

        assert ran == [(session_dir / journal.CANARY_DIR, shim)]
        assert _load(session_dir).canary is docs.CanaryState.FAILED

    def test_prepare_refuses_an_invalid_policy_with_status_1(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        policy = tmp_path / 'policy.toml'
        policy.write_text('schema = "df.verify-policy/0"\n')

        status = df_verify_units.main(
            ['prepare', '--session', str(session_dir), '--policy', str(policy), '--shim', str(tmp_path / 'shim.so')],
            seams=_seams(probe=lambda shim: Tracer(tmp_path / 'strace', shim), spawn_collector=_Spawns(),
                         top_level=lambda directory: directory),
        )

        assert status == 1
        assert 'df.verify-policy' in capsys.readouterr().err
        assert not (session_dir / journal.CLIENT_DIR / client_setup.policy_key(str(policy))).exists()

    def test_collect_serves_the_session_until_it_ends(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        past_stop = collector.Seams(now=lambda: NOW + timedelta(hours=25), pause=lambda seconds: None)

        status = df_verify_units.main(['collect', '--session', str(session_dir)], seams=_seams(collector=past_stop))

        assert status == 0
        assert collector.read_ending(session_dir) is docs.SessionEnding.ABANDONED

    def test_run_execs_the_built_client_with_every_argument(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls: list[tuple[str, list[str]]] = []

        def recorded_exec(path: str, argv: list[str]) -> NoReturn:
            calls.append((path, argv))
            raise SystemExit(0)

        monkeypatch.setenv('DF_VERIFY_UNITS', '/opt/c')
        arguments = ['run', '--class', 'infra', '--unit', 'x.sh', '--attempt', '1', '--policy', 'p.toml', '--', 'sh', 'x.sh']

        with pytest.raises(SystemExit):
            df_verify_units.main(arguments, seams=_seams(execv=recorded_exec))

        assert calls == [('/opt/c', ['/opt/c', *arguments])]

    def test_run_without_a_built_client_exits_2(
        self, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv('DF_VERIFY_UNITS', raising=False)

        assert df_verify_units.main(['run', '--', 'true'], seams=_seams()) == 2
        assert 'DF_VERIFY_UNITS' in capsys.readouterr().err
