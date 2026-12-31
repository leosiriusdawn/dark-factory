"""scripts/check_main_probe_reread.py: is the re-read of the skipped main probe due (task 15697)?

Each case runs the shipped script as the gate does, a subprocess, over a
synthetic runs.db whose payloads the guard's own record renders.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import check_main_probe_reread as reread
import pytest
from orchestrator.main_probe_record import (
    MainProbeEvent,
    MainProbeRecord,
    ProbeCallContext,
    ProbeDecision,
    ProbedFailure,
    ProbePath,
    ProbeReason,
    ProbeVerdict,
)
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.medium

SINCE = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
MAIN_SHA = 'f' * 40
NOT_YET, REREAD_DUE, ERROR = 75, 3, 1
_CHILD_BUDGET_S = 60.0  # own time; the child needs about a second

SKIPPED = ProbeDecision(ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.BASELINE_ATTRIBUTED)
PROBE_PASSED = ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED)
PROBE_FAILED_ALIKE = ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH)
MERGE_INHERITED = ProbeDecision(ProbePath.BASELINE_HIT, ProbeVerdict.INHERITED, ProbeReason.ID_DIFF_PREEXISTING)
NO_WORKTREE = ProbeDecision(ProbePath.WORKTREE_ERROR, ProbeVerdict.FAILSAFE)


def row(
    decision: ProbeDecision, *, minutes: int = 1, task_id: str = '7', role: str = 'task', audited: bool = False,
) -> dict[str, Any]:
    """One main_probe row stamped *minutes* after SINCE, as the guard's sink writes it."""
    context = ProbeCallContext.task(task_id, 1, 'local') if role == 'task' else ProbeCallContext.merge(task_id, 1, True)
    record = MainProbeRecord(
        ProbedFailure.of('test_failure', 'boom', None, ['A/tests/test_a.py::test_x']), decision,
        main_sha=MAIN_SHA, audited=audited,
    )
    return {
        'event_type': 'main_probe', 'task_id': task_id, 'role': role, 'phase': 'verify',
        'timestamp': (SINCE + timedelta(minutes=minutes)).isoformat(),
        'data': MainProbeEvent(context, record).event_data(),
    }


def written_before_audits(event: dict[str, Any]) -> dict[str, Any]:
    return {**event, 'data': {key: value for key, value in event['data'].items() if key != 'audit'}}


def run(*args: str) -> subprocess.CompletedProcess[str]:
    return run_on_own_time([sys.executable, reread.__file__, *args], budget=_CHILD_BUDGET_S)


def check(db: Path) -> tuple[int, dict[str, Any]]:
    """The exit status and the JSON object on the last stdout line."""
    completed = run('--runs-db', str(db), '--since', SINCE.isoformat())
    assert completed.returncode in (NOT_YET, REREAD_DUE), completed.stderr
    return completed.returncode, json.loads(completed.stdout.splitlines()[-1])


def test_no_inherited_row_is_not_yet(make_runs_db):
    db = make_runs_db([
        row(SKIPPED), row(SKIPPED), row(PROBE_PASSED, audited=True), row(NO_WORKTREE, audited=True),
        written_before_audits(row(PROBE_PASSED)),
    ])

    status, verdict = check(db)

    assert status == NOT_YET
    assert verdict == {
        'verdict': 'not_yet', 'since': SINCE.isoformat(), 'skipped': 2,
        'audited': {'agreed': 1, 'disagreed': 0, 'inconclusive': 1},
        'inherited': 0, 'legacy_probes': 2, 'first_triggers': [],
    }


def test_an_empty_store_is_not_yet(make_runs_db):
    status, verdict = check(make_runs_db())

    assert (status, verdict['skipped'], verdict['inherited']) == (NOT_YET, 0, 0)


@pytest.mark.parametrize(('decision', 'role', 'audited', 'audit'), [
    pytest.param(PROBE_FAILED_ALIKE, 'task', False, None, id='task-role'),
    pytest.param(MERGE_INHERITED, 'merge', False, None, id='merge-role'),
    pytest.param(PROBE_FAILED_ALIKE, 'task', True, 'disagreed', id='an-audit-that-disagreed'),
])
def test_one_inherited_row_makes_the_reread_due(make_runs_db, decision, role, audited, audit):
    inherited = row(decision, minutes=2, task_id='8', role=role, audited=audited)

    status, verdict = check(make_runs_db([row(SKIPPED), inherited]))

    assert (status, verdict['verdict'], verdict['inherited']) == (REREAD_DUE, 'reread_due', 1)
    assert verdict['audited']['disagreed'] == int(audited)
    assert verdict['first_triggers'] == [{
        'event_id': 2, 'timestamp': (SINCE + timedelta(minutes=2)).isoformat(), 'task_id': '8', 'role': role,
        'path': decision.path.value, 'reason': decision.reason.value, 'audit': audit, 'main_sha': MAIN_SHA,
    }]


def test_an_inherited_row_written_before_audits_counts(make_runs_db):
    status, verdict = check(make_runs_db([written_before_audits(row(PROBE_FAILED_ALIKE))]))

    assert (status, verdict['first_triggers'][0]['audit']) == (REREAD_DUE, None)


def test_only_the_first_five_triggers_are_listed_oldest_first(make_runs_db):
    db = make_runs_db([row(PROBE_FAILED_ALIKE, minutes=n, task_id=str(n)) for n in range(1, 8)])

    _, verdict = check(db)

    assert verdict['inherited'] == 7
    assert [trigger['task_id'] for trigger in verdict['first_triggers']] == ['1', '2', '3', '4', '5']


def test_an_inherited_row_before_since_is_not_read(make_runs_db):
    status, verdict = check(make_runs_db([row(PROBE_FAILED_ALIKE, minutes=-1)]))

    assert (status, verdict['inherited']) == (NOT_YET, 0)


def test_since_is_read_in_its_own_offset(make_runs_db):
    db = make_runs_db([row(PROBE_FAILED_ALIKE, minutes=-1)])

    completed = run('--runs-db', str(db), '--since', '2027-01-01T14:58:00+03:00')

    assert completed.returncode == REREAD_DUE, completed.stderr


class TestAnErrorIsNeverAVerdict:
    def _assert_error(self, *args: str, naming: str) -> None:
        completed = run(*args)

        assert completed.returncode == ERROR, completed.stdout
        assert naming in completed.stderr
        assert completed.stdout == ''

    def test_a_missing_db(self, tmp_path):
        self._assert_error('--runs-db', str(tmp_path / 'gone.db'), '--since', SINCE.isoformat(), naming='gone.db')
        assert not (tmp_path / 'gone.db').exists()

    def test_an_unreadable_db(self, tmp_path):
        (tmp_path / 'runs.db').write_text('this is no sqlite file, and it is long enough to be told apart from one')

        self._assert_error('--runs-db', str(tmp_path / 'runs.db'), '--since', SINCE.isoformat(), naming='runs.db')

    @pytest.mark.parametrize('data', [
        pytest.param('{not json', id='not-json'),
        pytest.param({'path': 'legacy_probe'}, id='no-verdict'),
        pytest.param({'verdict': 'perhaps', 'path': 'legacy_probe'}, id='unknown-verdict'),
        pytest.param({'verdict': 'task_own', 'path': 'legacy_probe', 'audit': 'maybe'}, id='unknown-audit'),
    ])
    def test_a_malformed_row(self, make_runs_db, data):
        db = make_runs_db([row(SKIPPED), {**row(SKIPPED), 'data': data}])

        self._assert_error('--runs-db', str(db), '--since', SINCE.isoformat(), naming='events row 2')

    @pytest.mark.parametrize('since', ['2027-01-01T12:00:00', 'yesterday'])
    def test_a_since_without_an_offset(self, make_runs_db, since):
        self._assert_error('--runs-db', str(make_runs_db()), '--since', since, naming='--since')

    def test_an_unknown_flag(self, make_runs_db):
        self._assert_error(
            '--runs-db', str(make_runs_db()), '--since', SINCE.isoformat(), '--window-days', '7', naming='--window-days',
        )


def test_the_store_is_opened_read_only(make_runs_db):
    db = make_runs_db([row(PROBE_FAILED_ALIKE)])
    db.chmod(0o444)
    before = db.read_bytes()

    status, _ = check(db)

    assert status == REREAD_DUE
    assert db.read_bytes() == before
    with sqlite3.connect(f'file:{db}?mode=ro', uri=True) as conn:
        assert conn.execute('SELECT COUNT(*) FROM events').fetchone() == (1,)


def test_the_committed_script_is_executable():
    assert os.access(reread.__file__, os.X_OK)
