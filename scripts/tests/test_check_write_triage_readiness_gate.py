"""Tests for scripts/check_write_triage_readiness_gate.py — the flip-readiness gate predicate.

Assertions are on exit codes and on the two trailing JSON lines (full verdict,
then compact verdict), never on the human lines. Fixtures are stdlib-only JSON
files written per test; a sub-check is shlex-tokenized argv, never shell=True.
The "not yet" cases drive main(argv) in-process with tiny executable sh programs
written to tmp_path and named by a short relative command.
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import check_write_triage_readiness_gate as gate
import pytest
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT = Path(__file__).resolve().parents[1] / 'check_write_triage_readiness_gate.py'
NOTE_CAP = 400


def trailing_verdicts(stdout: str) -> tuple[dict, dict]:
    lines = stdout.strip().splitlines()
    compact, verdict = json.loads(lines[-1]), json.loads(lines[-2])
    assert compact['verdict'] == verdict['verdict'] and compact['gate'] == verdict['gate']
    assert len(lines[-1]) <= NOTE_CAP
    return verdict, compact


def run(tmp_path: Path, *args: str) -> tuple[int, dict, dict]:
    proc = subprocess.run([sys.executable, str(SCRIPT), *args], capture_output=True, text=True, cwd=tmp_path)
    assert proc.stdout.strip(), proc.stderr
    return proc.returncode, *trailing_verdicts(proc.stdout)


def run_main(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, dict, dict]:
    rc = gate.main(list(args))
    return rc, *trailing_verdicts(capsys.readouterr().out)


def exiting(tmp_path: Path, code: int) -> str:
    program = tmp_path / f'exit_{code}'
    program.write_text(f'#!/bin/sh\nexit {code}\n')
    program.chmod(0o755)
    return f'./{program.name}'


def write(tmp_path: Path, name: str, doc: dict) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(doc))
    return str(path)


REPORT = {
    'provenance': {'slate_mode': 'retrieved', 'flag': True},
    'production_shape': {'duplicate_attach': {'n': 75, 'strict_rate': 0.16}, 'text': '0.9'},
    'recall_at_k': {'per_k': [{'k': 5, 'recall': 0.38}, {'k': 20, 'recall': 0.7857}]},
}


def expiry(hours: float) -> str:
    return (datetime.now(UTC) + timedelta(hours=hours)).isoformat()


HOLDING = ('--require', 'j', 'production_shape.duplicate_attach.strict_rate', '>=', '0.1')


def test_every_requirement_holding_exits_zero_with_on_pass_actions(tmp_path):
    p = write(tmp_path, 'r.json', REPORT)
    rc, v, c = run(tmp_path, '--gate', 'G', '--report', 'j', p,
                   '--require', 'j', 'production_shape.duplicate_attach.strict_rate', '>=', '0.1',
                   '--require', 'j', 'recall_at_k.per_k[k=20].recall', '>=', '0.7',
                   '--require', 'j', 'recall_at_k.per_k[1].k', '==', '20',
                   '--equals', 'j', 'provenance.slate_mode', 'retrieved',
                   '--on-pass', 'dispatch rho2', '--on-fail', 'cancel rho2')
    assert rc == 0 and v['verdict'] == 'pass' and v['actions'] == 'dispatch rho2'
    assert len(v['checks']) == 4 and all(x['ok'] for x in v['checks']) and c['failed'] == []


def test_one_failing_threshold_exits_one_with_on_fail_actions(tmp_path):
    p = write(tmp_path, 'r.json', REPORT)
    rc, v, c = run(tmp_path, '--gate', 'G', '--report', 'j', p,
                   '--require', 'j', 'production_shape.duplicate_attach.strict_rate', '>=', '0.5',
                   '--equals', 'j', 'provenance.slate_mode', 'retrieved',
                   '--on-pass', 'x', '--on-fail', 'remove the mu<-rho2 edge, cancel rho2')
    assert rc == 1 and v['actions'] == 'remove the mu<-rho2 edge, cancel rho2'
    failed = [x for x in v['checks'] if not x['ok']]
    assert len(failed) == 1 and failed[0]['actual'] == 0.16 and c['failed'] == [failed[0]['check']]


def test_an_equals_mismatch_fails_closed(tmp_path):
    p = write(tmp_path, 'r.json', {**REPORT, 'provenance': {'slate_mode': 'seeded'}})
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p, '--equals', 'j', 'provenance.slate_mode', 'retrieved')
    assert rc == 1 and v['checks'][0]['actual'] == 'seeded' and not v['checks'][0]['ok']


def test_missing_key_and_missing_selector_fail_closed_and_name_the_gap(tmp_path):
    p = write(tmp_path, 'r.json', REPORT)
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p,
                   '--require', 'j', 'production_shape.wrong_record_attach.rate_of_attaches', '<=', '0.25',
                   '--require', 'j', 'recall_at_k.per_k[k=50].recall', '>=', '0',
                   '--require', 'j', 'recall_at_k.per_k[7].recall', '>=', '0',
                   '--require', 'j', 'provenance.slate_mode[0]', '>=', '0')
    assert rc == 1 and not any(x['ok'] for x in v['checks'])
    notes = [x['note'] for x in v['checks']]
    assert 'wrong_record_attach' in notes[0] and 'k=50' in notes[1] and 'out of range' in notes[2] and 'not a list' in notes[3]


def test_bool_string_bad_operator_and_bad_value_never_satisfy_a_numeric_requirement(tmp_path):
    p = write(tmp_path, 'r.json', REPORT)
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p,
                   '--require', 'j', 'provenance.flag', '>=', '0',
                   '--require', 'j', 'production_shape.text', '>=', '0',
                   '--require', 'j', 'production_shape.duplicate_attach.n', '=>', '0',
                   '--require', 'j', 'production_shape.duplicate_attach.n', '>=', 'seventy')
    assert rc == 1 and not any(x['ok'] for x in v['checks'])
    assert v['checks'][0]['note'] == 'bool is not a number' and v['checks'][1]['note'] == 'not a number'
    assert 'operator' in v['checks'][2]['note'] and 'seventy' in v['checks'][3]['note']


def test_an_unreadable_report_and_an_empty_check_list_fail_closed(tmp_path):
    rc, v, c = run(tmp_path, '--gate', 'G', '--report', 'j', str(tmp_path / 'absent.json'),
                   '--require', 'j', 'a', '>=', '0', '--on-fail', 'fix the artifact')
    assert rc == 1 and 'unreadable' in v['error'] and c['error'] == v['error'] and v['actions'] == 'fix the artifact'
    p = write(tmp_path, 'r.json', REPORT)
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p)
    assert rc == 1 and v['error'] == 'no checks given'


def test_a_subcheck_is_argv_and_its_exit_code_is_a_requirement(tmp_path):
    p = write(tmp_path, 'r.json', REPORT)
    rc, _, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p, '--subcheck', f'{sys.executable} -c pass')
    assert rc == 0
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p,
                   '--subcheck', f'{sys.executable} -c "print(\'boom\'); raise SystemExit(3)"')
    assert rc == 1 and v['checks'][0]['actual'] == 3 and 'boom' in v['checks'][0]['note']
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p, '--subcheck', str(tmp_path / 'no-such-program'))
    assert rc == 1 and v['checks'][0]['actual'] == 'unrunnable'
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p, '--subcheck', 'echo "unterminated')
    assert rc == 1 and v['checks'][0]['actual'] == 'unrunnable'


def test_the_compact_line_stays_under_the_note_cap_however_many_checks_fail(tmp_path):
    p = write(tmp_path, 'r.json', {**REPORT, 'expires_at': expiry(-1)})
    args = ['--gate', 'Gamma-3', '--report', 'j', p, '--on-fail', 'y' * 500]
    for i in range(8):
        args += ['--require', 'j', f'production_shape.some_very_long_metric_name_number_{i}.rate_of_attaches', '<=', '0.25']
    args += ['--subcheck', f'{sys.executable} -c "raise SystemExit(1)"']
    rc, v, c = run(tmp_path, *args)
    assert rc == 1 and len(v['checks']) == 10 and len(c['actions']) == 160
    assert c['failed'][0] == 'j:expires_at' and c['failed'][-1] == '…' and c['gate'] == 'Gamma-3'


def test_an_unexpired_report_passes_and_shows_its_expiry(tmp_path):
    expires_at = expiry(1)
    p = write(tmp_path, 'r.json', {**REPORT, 'expires_at': expires_at})
    rc, v, c = run(tmp_path, '--gate', 'G', '--report', 'j', p, *HOLDING)
    assert rc == 0 and v['verdict'] == 'pass' and c['failed'] == []
    first = v['checks'][0]
    assert first['check'] == 'j:expires_at' and first['ok'] is True and first['actual'] == expires_at


def test_an_expired_report_fails_closed_and_still_reports_its_values(tmp_path):
    p = write(tmp_path, 'r.json', {**REPORT, 'expires_at': expiry(-1)})
    rc, v, c = run(tmp_path, '--gate', 'G', '--report', 'j', p, *HOLDING)
    assert rc == 1 and v['verdict'] == 'fail' and c['failed'][0] == 'j:expires_at'
    first, requested = v['checks']
    assert first['check'] == 'j:expires_at' and first['ok'] is False and first['note'] == 'expired'
    assert requested['ok'] is True and requested['actual'] == 0.16


@pytest.mark.parametrize(('expires_at', 'reason'), [
    (123, 'not an ISO-8601 string'),
    ('tomorrow', 'not an ISO-8601 timestamp'),
    ('2099-01-01T00:00:00', 'no UTC offset'),
])
def test_a_malformed_expiry_fails_closed_and_names_why(tmp_path, expires_at, reason):
    p = write(tmp_path, 'r.json', {**REPORT, 'expires_at': expires_at})
    rc, v, c = run(tmp_path, '--gate', 'G', '--report', 'j', p, *HOLDING)
    assert rc == 1 and c['failed'] == ['j:expires_at']
    first = v['checks'][0]
    assert first['check'] == 'j:expires_at' and first['ok'] is False and first['note'] == reason


def test_an_expiry_alone_is_not_a_check_given(tmp_path):
    p = write(tmp_path, 'r.json', {**REPORT, 'expires_at': expiry(1)})
    rc, v, _ = run(tmp_path, '--gate', 'G', '--report', 'j', p)
    assert rc == 1 and v['error'] == 'no checks given'


def test_a_malformed_command_line_exits_the_predicate_error_not_argparse_2():
    with pytest.raises(SystemExit) as exited:
        gate.main(['--gate', 'g', '--require', 'j', 'a', '>='])
    assert exited.value.code == EXIT_ERROR


STRICT_RATE = 'production_shape.duplicate_attach.strict_rate'
UNMET = ('--require', 'j', STRICT_RATE, '>=', '0.5')
UNMET_LABEL = f'j:{STRICT_RATE} >= 0.5'
WAITING = f'subcheck ./exit_{EXIT_NOT_YET}'


@pytest.mark.parametrize(('report', 'requirement', 'codes', 'rc', 'verdict', 'failed', 'actions'), [
    pytest.param(REPORT, HOLDING, (EXIT_NOT_YET,), EXIT_NOT_YET, 'not_yet', [], '', id='only-a-not-yet'),
    pytest.param(REPORT, UNMET, (EXIT_NOT_YET,), EXIT_ERROR, 'fail', [UNMET_LABEL], 'F',
                 id='not-yet-beside-an-unmet-requirement'),
    pytest.param(REPORT, (), (1, EXIT_NOT_YET), EXIT_ERROR, 'fail', ['subcheck ./exit_1'], 'F',
                 id='not-yet-beside-a-failing-subcheck'),
    pytest.param(REPORT, (), (0, EXIT_NOT_YET), EXIT_NOT_YET, 'not_yet', [], '', id='not-yet-beside-a-passing-subcheck'),
    pytest.param({**REPORT, 'expires_at': expiry(-1)}, HOLDING, (EXIT_NOT_YET,), EXIT_ERROR, 'fail', ['j:expires_at'], 'F',
                 id='not-yet-beside-an-expired-report'),
])
def test_a_subcheck_not_yet_waits_unless_something_fails_for_real(
        tmp_path, monkeypatch, capsys, report, requirement, codes, rc, verdict, failed, actions):
    monkeypatch.chdir(tmp_path)
    p = write(tmp_path, 'r.json', report)
    subchecks = [arg for code in codes for arg in ('--subcheck', exiting(tmp_path, code))]
    got, v, c = run_main(capsys, '--gate', 'G', '--report', 'j', p, *requirement, *subchecks,
                         '--on-pass', 'P', '--on-fail', 'F')
    assert (got, c['verdict'], c['failed'], c['not_yet'], c['actions']) == (rc, verdict, failed, [WAITING], actions)
    entries = {x['check']: x for x in v['checks'] if x['check'].startswith('subcheck ')}
    assert entries[WAITING]['actual'] == EXIT_NOT_YET and entries[WAITING]['not_yet'] is True
    assert all(x['not_yet'] is False for label, x in entries.items() if label != WAITING)


def test_the_cli_exits_75_on_a_not_yet_and_1_when_something_beside_it_fails(tmp_path):
    waiting, failing = exiting(tmp_path, EXIT_NOT_YET), exiting(tmp_path, 1)
    rc, _, c = run(tmp_path, '--gate', 'g', '--subcheck', waiting)
    assert (rc, c['verdict']) == (EXIT_NOT_YET, 'not_yet')
    rc, _, c = run(tmp_path, '--gate', 'g', '--subcheck', waiting, '--subcheck', failing)
    assert (rc, c['verdict']) == (EXIT_ERROR, 'fail')


def test_the_runner_loads_by_path_into_a_process_without_scripts_on_its_path(tmp_path):
    load = ('import importlib.util, sys; spec = importlib.util.spec_from_file_location("gate", sys.argv[1]); '
            'spec.loader.exec_module(importlib.util.module_from_spec(spec))')
    proc = subprocess.run([sys.executable, '-I', '-c', load, str(SCRIPT)], capture_output=True, text=True, cwd=tmp_path)
    assert proc.returncode == 0, proc.stderr


MANY = 30


def test_many_waiting_subchecks_are_elided_to_fit_the_note_cap(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    p = write(tmp_path, 'r.json', REPORT)
    waiting = ('--subcheck', exiting(tmp_path, EXIT_NOT_YET)) * MANY
    rc, v, c = run_main(capsys, '--gate', 'G', '--report', 'j', p, *HOLDING, *waiting)
    assert rc == EXIT_NOT_YET and len(v['checks']) == MANY + 1
    assert c['not_yet'][0] == WAITING and c['not_yet'][-1] == '…'


def test_a_real_failure_outlives_the_elided_waiting_list(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    p = write(tmp_path, 'r.json', REPORT)
    waiting = ('--subcheck', exiting(tmp_path, EXIT_NOT_YET)) * MANY
    rc, _, c = run_main(capsys, '--gate', 'G', '--report', 'j', p, *UNMET, *waiting)
    assert rc == EXIT_ERROR and c['failed'] == [UNMET_LABEL] and c['not_yet'][-1] == '…'


def test_elision_ends_even_when_the_gate_name_alone_overflows_the_note_cap(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    rc = gate.main(['--gate', 'g' * 500, '--subcheck', exiting(tmp_path, 1)])
    compact = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert rc == EXIT_ERROR and compact['failed'] == ['…']
