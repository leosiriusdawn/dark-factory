"""scripts/check_overtaken_claims_backlog.py: due once the backlog drains or the deadline passes."""
from __future__ import annotations

import json

import pytest
from check_overtaken_claims_backlog import main

DEADLINE = '2027-01-31T00:00:00+00:00'
BEFORE = '2027-01-10T06:00:00+00:00'
AFTER = '2027-01-31T06:00:00+00:00'


def _report(tmp_path, task_link, file_marker, **overrides):
    report = {
        'complete': True, 'dry_run': False, 'finished_at': '2027-01-10T03:00:00+00:00',
        'backlog': {'task_link': task_link, 'file_marker': file_marker}, **overrides,
    }
    path = tmp_path / 'overtaken_claims_report.json'
    path.write_text(json.dumps(report))
    return path


def _run(path, now, capsys):
    code = main(['--report', str(path), '--below', '200', '--deadline', DEADLINE, '--now', now])
    out = capsys.readouterr().out.strip().splitlines()
    return code, json.loads(out[-1]) if out else None


@pytest.mark.parametrize(('task_link', 'file_marker', 'expected'), [
    (199, 0, 0), (185, 2135, 75), (200, 10, 75), (0, 200, 75),
])
def test_due_only_when_every_kind_is_below_the_threshold(tmp_path, capsys, task_link, file_marker, expected):
    code, line = _run(_report(tmp_path, task_link, file_marker), BEFORE, capsys)

    assert code == expected
    assert line['backlog'] == {'task_link': task_link, 'file_marker': file_marker}


@pytest.mark.parametrize('overrides', [{'dry_run': True}, {'complete': False}])
def test_a_dry_or_incomplete_run_is_not_a_drained_reading(tmp_path, capsys, overrides):
    code, _ = _run(_report(tmp_path, 0, 0, **overrides), BEFORE, capsys)

    assert code == 75


def test_the_deadline_makes_it_due_whatever_the_backlog(tmp_path, capsys):
    code, line = _run(_report(tmp_path, 185, 2135), AFTER, capsys)

    assert code == 0
    assert line['reason'].startswith('deadline passed')


def test_an_unreadable_report_fails_before_the_deadline_and_is_due_after_it(tmp_path, capsys):
    missing = tmp_path / 'absent.json'

    assert _run(missing, BEFORE, capsys)[0] == 1
    assert _run(missing, AFTER, capsys)[0] == 0


def test_a_naive_timestamp_is_a_usage_error(tmp_path, capsys):
    path = _report(tmp_path, 0, 0)

    with pytest.raises(SystemExit) as excinfo:
        main(['--report', str(path), '--below', '200', '--deadline', '2027-01-31T00:00:00'])

    assert excinfo.value.code == 1
