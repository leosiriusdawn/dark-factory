"""The test-unit cache's entry (``df_verify_units``): ``session --store`` preparing a session on a
private store, ``close [--show]`` printing what the collector made of each unit, and ``prepare``,
``collect`` and ``run`` handing over to the units modules and the built client
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B).

Medium: the store is sqlite on tmp_path, and main(argv) runs in-process. The tracer probe, the
collector spawn, the clocks and the exec are injected through main's seams, so nothing is spawned.
"""
from __future__ import annotations

import asyncio
import shlex
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NoReturn

import pytest
from orchestrator.verify_cache.units import client_setup, collector, journal
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.observations import Live, LiveCause, UnitWrite
from orchestrator.verify_cache.units.store import Pin, PinSubject, TestUnitStore

import df_verify_units
from df_child_trace import Tracer

pytestmark = pytest.mark.medium

NOW = datetime(2026, 12, 25, 19, 0, tzinfo=UTC)
R = docs.NotRecordedReason
POLICY = 'schema = "df.verify-policy/1"\n'


def _seams(**changes: object) -> df_verify_units.Seams:
    return replace(df_verify_units.Seams(clock=lambda: NOW, host=lambda: 'h1'), **changes)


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
        assert session.canary_due is False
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

    def test_an_unknown_on_class_exits_2_naming_it(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        store = tmp_path / 'store'

        with pytest.raises(SystemExit) as raised:
            df_verify_units.main(['session', '--store', str(store), '--on', 'cobol', '--client', 'c'], seams=_seams())

        assert raised.value.code == 2
        assert 'cobol' in capsys.readouterr().err
        assert not (store / df_verify_units.SESSIONS_DIR).exists()


def _collected(unit_dir: str, test_unit: str, **changes: object) -> collector.CollectedUnit:
    unit = collector.CollectedUnit(
        test_unit=test_unit, unit_class=docs.TestUnitClass.INFRA, unit_dir=unit_dir, attempt=1,
        ended=docs.TestUnitEnding.PASSED, exit_code=0, signal=None, started_at=NOW, wall_seconds=1.25,
        cpu_seconds=0.5, tracer_cpu_seconds=0.03, command=None, outputs=(),
        observations=(docs.Observation(docs.ObservationKind.TRACKED, 'data.txt', 'blob:abc'),), writes=(), live=(),
        reasons=frozenset(), fault=None,
    )
    return replace(unit, **changes)


RECORDED = _collected('u-000001', 'scripts/reads.sh')
NOT_RECORDED = _collected(
    'u-000002', 'scripts/writes.sh', ended=docs.TestUnitEnding.FAILED, exit_code=1, cpu_seconds=0.25,
    tracer_cpu_seconds=None,
    observations=(docs.Observation(docs.ObservationKind.ABSENT, 'missing.txt', '{"absent":true}'),),
    writes=(UnitWrite('rename', 'out.txt'),), live=(Live(LiveCause.CONNECTION, '10.0.0.1:443'),),
    reasons=frozenset({R.FAILED, R.WROTE_OUTSIDE, R.LIVE}),
)


def _with_collected(session_dir: Path, *units: collector.CollectedUnit) -> None:
    for unit in units:
        journal.unit_directory(session_dir, unit.unit_dir).mkdir(parents=True)
        collector.dump_collected(session_dir, unit)


class TestClose:
    def test_close_prints_one_line_per_unit_with_its_verdict(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        session_dir = _session_dir(tmp_path, capsys)
        _with_collected(session_dir, RECORDED, NOT_RECORDED)

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 0
        recorded, not_recorded = capsys.readouterr().out.splitlines()
        assert 'scripts/reads.sh' in recorded and 'passed' in recorded
        assert 'cpu 0.500s' in recorded and 'tracer cpu 0.030s' in recorded
        assert recorded.endswith('recorded') and 'not recorded' not in recorded
        assert 'scripts/writes.sh' in not_recorded and 'failed' in not_recorded
        assert 'cpu 0.250s' in not_recorded and 'tracer cpu -' in not_recorded
        assert not_recorded.endswith('not recorded: failed, live, wrote_outside')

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
        (session_dir / journal.JOURNAL).write_text('{"record":"exploded"}\n')

        status = df_verify_units.main(['close', '--session', str(session_dir)], seams=_seams())

        assert status == 1
        printed = capsys.readouterr()
        assert 'scripts/reads.sh' in printed.out
        assert 'byte 0' in printed.err and 'exploded' in printed.err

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
