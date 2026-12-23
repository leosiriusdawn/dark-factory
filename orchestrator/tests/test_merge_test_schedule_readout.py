"""scripts/merge_test_schedule_readout.py over real stores written by the producers (task 12430).

The script is loaded with load_script and driven through main(argv, now); every store in a scene is written
through its producer's public writer (see _merge_test_schedule_readout_scene.py).
"""
from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime, timedelta

import pytest
from _merge_test_schedule_fit import model_fit
from _merge_test_schedule_readout_scene import (
    A1,
    A2,
    B1,
    B2,
    FAILING,
    NOW,
    RECENT,
    SECONDS,
    STALE,
    TURN_ON_LANDINGS,
    TWIN,
    Files,
    ReadoutScene,
    all_marks_met,
    assert_read_only,
    matched_report,
    mismatched_report,
    planned_block,
    replay_record,
    selection,
    snapshot_tree,
    unavailable_block,
    would_leak,
)
from _scripts_loader import SCRIPTS_DIR, load_script
from shared.testing_own_time import run_on_own_time

from orchestrator.merge_test_schedule.model import PRICED_CLASSES, FileClass, ModelFit
from orchestrator.merge_test_schedule.plan import ScheduleUnavailableReason
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig, StopRuleConfig
from orchestrator.verify_outcome_store import Stage

pytestmark = pytest.mark.medium

SCRIPT = SCRIPTS_DIR / 'merge_test_schedule_readout.py'
#: CPU seconds the bare-python live check may spend; it reads two small sqlite files.
BARE_LIVE_CHECK_OWN_TIME_BUDGET_SECS = 60.0
CONDITIONS = ('schedule_blocks', 'coverage_from_verdicts', 'remote_digest_matched')


@pytest.fixture(scope='module')
def readout():
    return load_script('merge_test_schedule_readout.py', 'merge_test_schedule_readout_under_test')


@pytest.fixture
def scene(tmp_path, monkeypatch) -> ReadoutScene:
    """conftest's autouse isolation sets ORCH_PROJECT_ROOT to tmp_path, which outranks the yaml's project_root,
    so it is pointed at the scene, whose module configs load_config discovers."""
    built = ReadoutScene.build(tmp_path / 'project')
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(built.root))
    return built


def _live_scene(scene: ReadoutScene, *, at: datetime = RECENT) -> ReadoutScene:
    """All three live-check conditions hold: blocks, coverage under a verdict's run key, a matched remote digest."""
    scene.verify_row(planned_block('rk-local'), at=at)
    scene.verify_row(planned_block('rk-remote', report=matched_report(), runner_is_local=False), runner='remote', at=at)
    scene.cover('rk-local', at=at)
    return scene


def _run(readout, capsys, *argv: str, now: datetime = NOW) -> tuple[int, list[str]]:
    code = readout.main(list(argv), now=now)
    out = capsys.readouterr().out
    return code, out.splitlines()


def _last_json(lines: list[str]) -> dict:
    assert lines, 'the script printed nothing'
    assert len(lines[-1]) <= 400, f'the last line is {len(lines[-1])} characters'
    return json.loads(lines[-1])


def _live(readout, capsys, scene: ReadoutScene, *extra: str, now: datetime = NOW) -> tuple[int, list[str], dict]:
    code, lines = _run(readout, capsys, '--live-check', '--project-root', str(scene.root), *extra, now=now)
    verdict = _last_json(lines)
    assert set(verdict) >= {'verdict', 'failed', 'counts'}
    return code, lines, verdict


class TestLiveCheck:
    def test_all_three_conditions_hold(self, readout, capsys, scene):
        code, lines, verdict = _live(readout, capsys, _live_scene(scene))

        assert code == 0
        assert verdict['verdict'] == 'pass'
        assert verdict['failed'] == []
        assert verdict['counts']['schedule_blocks'] == 2
        assert verdict['counts']['remote_digest_matched'] == 1
        assert verdict['counts']['coverage_from_verdicts'] == 4
        for key in CONDITIONS:
            assert any(key in line and 'held' in line for line in lines[:-1]), key

    def test_rows_without_a_block_miss_schedule_blocks(self, readout, capsys, scene):
        scene.verify_row(None)
        scene.cover('rk-local')

        code, lines, verdict = _live(readout, capsys, scene)

        assert code == 1
        assert 'schedule_blocks' in verdict['failed']
        assert any('schedule_blocks' in line and 'missing' in line for line in lines[:-1])

    def test_blocks_older_than_the_window_miss_schedule_blocks(self, readout, capsys, scene):
        _live_scene(scene, at=STALE)

        code, _lines, verdict = _live(readout, capsys, scene)

        assert code == 1
        assert set(verdict['failed']) == set(CONDITIONS)

    def test_a_longer_window_reaches_the_older_blocks(self, readout, capsys, scene):
        _live_scene(scene, at=STALE)

        code, _lines, verdict = _live(readout, capsys, scene, '--days', '16')

        assert code == 0, verdict

    def test_coverage_under_a_run_key_no_verdict_carries_misses_coverage(self, readout, capsys, scene):
        scene.verify_row(planned_block('rk-local'))
        scene.verify_row(planned_block('rk-remote', report=matched_report(), runner_is_local=False), runner='remote')
        scene.cover('rk-elsewhere')

        code, lines, verdict = _live(readout, capsys, scene)

        assert code == 1
        assert verdict['failed'] == ['coverage_from_verdicts']
        assert verdict['counts']['coverage_from_verdicts'] == 0
        assert any('coverage_from_verdicts' in line and 'missing' in line for line in lines[:-1])

    def test_only_local_rows_miss_the_remote_digest(self, readout, capsys, scene):
        scene.verify_row(planned_block('rk-local'))
        scene.cover('rk-local')

        code, _lines, verdict = _live(readout, capsys, scene)

        assert code == 1
        assert verdict['failed'] == ['remote_digest_matched']

    def test_a_remote_digest_that_did_not_match_misses_the_remote_digest(self, readout, capsys, scene):
        scene.verify_row(planned_block('rk-local'))
        scene.verify_row(
            planned_block('rk-remote', report=mismatched_report(), runner_is_local=False), runner='remote',
        )
        scene.cover('rk-local')

        code, _lines, verdict = _live(readout, capsys, scene)

        assert code == 1
        assert verdict['failed'] == ['remote_digest_matched']

    def test_an_empty_project_root_misses_all_three(self, readout, capsys, tmp_path):
        empty = tmp_path / 'empty'
        empty.mkdir()

        code, _lines, verdict = _live(readout, capsys, ReadoutScene(empty))

        assert code == 1
        assert set(verdict['failed']) == set(CONDITIONS)
        assert verdict['verdict'] == 'fail'
        assert not (empty / 'data').exists()

    def test_the_live_check_is_read_only(self, readout, capsys, scene):
        _live_scene(scene)
        before = snapshot_tree(scene.root)

        _live(readout, capsys, scene)

        assert_read_only(before, snapshot_tree(scene.root))

    def test_the_live_check_on_an_empty_root_creates_nothing(self, readout, capsys, scene):
        before = snapshot_tree(scene.root)

        _live(readout, capsys, scene)

        assert_read_only(before, snapshot_tree(scene.root))
        assert not scene.runs_db.exists()
        assert not scene.store.path.exists()

    @pytest.mark.parametrize('data', ['[not json', '["a list"]', '{"schedule": 3}'])
    def test_a_row_the_readout_cannot_decode_fails_both(self, readout, capsys, scene, data):
        """The live check and the readout agree on a malformed merge_verify row: both fail, neither skips it."""
        scene.write_config()
        _live_scene(scene)
        scene.rewrite_event(scene.verify_row(planned_block('rk-bad')), data=data)

        code, lines, verdict = _live(readout, capsys, scene)
        readout_code, _text = _readout_text(readout, capsys, scene)

        assert (code, readout_code) == (1, 1)
        assert verdict['failed'] == ['unreadable_rows']
        assert verdict['counts']['unreadable_rows'] == 1
        assert any(line.strip().startswith('unreadable_rows: 1') for line in lines[:-1])

    def test_a_store_that_does_not_read_carries_its_error(self, readout, capsys, scene):
        scene.runs_db.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(scene.runs_db) as conn:
            conn.execute('CREATE TABLE unrelated (x INTEGER)')
        conn.close()

        code, _lines, verdict = _live(readout, capsys, scene)

        assert code == 1
        assert verdict['verdict'] == 'fail'
        assert verdict['failed'] == []
        assert verdict['error'].startswith('sqlite: ') and 'events' in verdict['error']


class TestCompactLine:
    """The last-line contract the runners of tasks 12434 and 12450 keep: at most 400 characters, verdict kept."""

    def test_an_oversized_list_loses_items_from_its_end(self, readout):
        items = [f'condition_{n:03d}' for n in range(100)]

        line = readout.compact_line({'verdict': 'fail', 'failed': items, 'counts': {}}, 'failed')

        parsed = json.loads(line)
        assert len(line) <= 400
        assert parsed['verdict'] == 'fail'
        assert parsed['failed'] and parsed['failed'] == items[:len(parsed['failed'])]
        assert parsed['failed_truncated'] == len(items) - len(parsed['failed'])

    def test_an_oversized_error_is_cut(self, readout):
        line = readout.compact_line({'verdict': 'fail', 'marks': {}, 'failed': [], 'error': 'x' * 1000}, 'failed')

        parsed = json.loads(line)
        assert len(line) <= 400
        assert parsed['verdict'] == 'fail'
        assert parsed['error'].startswith('xxx') and parsed['error'].endswith('...')

    def test_a_payload_too_long_otherwise_keeps_only_its_verdict(self, readout):
        marks = {f'mark_{n:02d}': 'not_met' for n in range(50)}

        line = readout.compact_line({'verdict': 'fail', 'marks': marks, 'failed': []}, 'failed')

        assert len(line) <= 400
        assert json.loads(line) == {'verdict': 'fail', 'truncated': True}

    def test_a_short_payload_is_unchanged(self, readout):
        payload = {'verdict': 'pass', 'failed': [], 'counts': {'schedule_blocks': 2}}

        assert json.loads(readout.compact_line(payload, 'failed')) == payload


class TestLiveCheckUnderBarePython:
    """-S drops site-packages and -E the PYTHON* environment, so a module-level import outside the stdlib and
    the checkout's own stdlib-only source (bound by _checkout, which needs the script's directory on sys.path,
    hence not -I) fails the run."""

    @staticmethod
    def _bare(scene: ReadoutScene) -> subprocess.CompletedProcess[str]:
        return run_on_own_time(
            [sys.executable, '-E', '-S', str(SCRIPT), '--live-check', '--project-root', str(scene.root)],
            budget=BARE_LIVE_CHECK_OWN_TIME_BUDGET_SECS,
        )

    def test_a_passing_scene_exits_as_main_does(self, readout, capsys, scene):
        now = datetime.now(UTC)
        _live_scene(scene, at=now - timedelta(hours=1))

        proc = self._bare(scene)

        code, _lines, _verdict = _live(readout, capsys, scene, now=now + timedelta(minutes=5))
        assert (proc.returncode, code) == (0, 0), proc.stderr
        assert _last_json(proc.stdout.splitlines())['verdict'] == 'pass'

    def test_a_failing_scene_exits_as_main_does(self, readout, capsys, scene):
        proc = self._bare(scene)

        code, _lines, _verdict = _live(readout, capsys, scene, now=datetime.now(UTC))
        assert (proc.returncode, code) == (1, 1), proc.stderr
        assert _last_json(proc.stdout.splitlines())['verdict'] == 'fail'


BLOCK_SECTIONS = ('test_seconds_share', 'bound_price', 'unavailable', 'remote_digests')
WINDOW = f'[{(NOW - timedelta(days=14)).isoformat()}, {NOW.isoformat()})'
NO_PRODUCER = 'no producer has written here'


def _readout_text(readout, capsys, scene: ReadoutScene, *extra: str) -> tuple[int, str]:
    code = readout.main(['--project-root', str(scene.root), '--config', str(scene.config_path), *extra], now=NOW)
    return code, capsys.readouterr().out


def _readout_json(readout, capsys, scene: ReadoutScene) -> dict:
    code, out = _readout_text(readout, capsys, scene, '--json')
    assert code == 0, out
    return json.loads(out)


def _sections(text: str) -> dict[str, str]:
    """The text readout split at its '== title ==' headers, keyed by title."""
    sections: dict[str, str] = {}
    title = None
    for line in text.splitlines():
        if line.startswith('== ') and line.endswith(' =='):
            title = line[3:-3]
            sections[title] = ''
        elif title is not None:
            sections[title] += line + '\n'
    return sections


def _section(text: str, fragment: str) -> str:
    matches = [body for title, body in _sections(text).items() if fragment in title]
    assert len(matches) == 1, f'{fragment!r} names {len(matches)} sections in:\n{text}'
    return matches[0]


def _share_scene(scene: ReadoutScene) -> tuple[ReadoutScene, dict, dict]:
    """Two dispatches with stored fits (U 200 and 400), a retry of the first, and one whose fit is not stored."""
    scene.write_config()
    fit1, fit2 = scene.fit(200.0), scene.fit(400.0)
    first = planned_block('rk1', fit=fit1, files=Files(changed=(A1,), bound=(B1,)))
    second = planned_block('rk2', fit=fit2, new_members=2, files=Files(no_coverage=(A2,)))
    unstored = planned_block(
        'rk3', fit=model_fit(seconds=SECONDS, full_run_seconds=300.0, fit_id=999), files=Files(changed=(B2,)),
    )
    scene.verify_row(first)
    scene.verify_row(first, attempt=2)
    scene.verify_row(second)
    scene.verify_row(unstored)
    return scene, first, second


class TestShareOfTestSeconds:
    def test_shares_divide_by_each_dispatch_own_fit(self, readout, capsys, scene):
        _share_scene(scene)

        value = _readout_json(readout, capsys, scene)['test_seconds_share']

        assert value['dispatches'] == 2
        assert value['fit_missing'] == 1
        assert value['full_run_seconds'] == pytest.approx(600.0)
        assert value['run_seconds'] == pytest.approx(60.0)
        assert value['by_reason'] == pytest.approx({'changed': 10 / 600, 'bound': 30 / 600, 'no_coverage': 20 / 600})
        assert value['saved_share'] == pytest.approx(1 - 60 / 600)
        assert value['by_new_members'] == {
            '1': {'dispatches': 1, 'run_share': pytest.approx(40 / 200)},
            '2': {'dispatches': 1, 'run_share': pytest.approx(20 / 400)},
        }

    def test_the_text_states_its_window_and_rule(self, readout, capsys, scene):
        _share_scene(scene)

        code, text = _readout_text(readout, capsys, scene)

        assert code == 0
        body = _section(text, 'Share of test-seconds')
        assert WINDOW in body
        assert 'run_key' in body
        assert 'fit' in body
        assert NO_PRODUCER not in body
        assert '0.9' in body


class TestPriceOfTheBound:
    def test_the_deficit_is_a_share_of_the_full_runs(self, readout, capsys, scene):
        _scene, first, _second = _share_scene(scene)

        value = _readout_json(readout, capsys, scene)['bound_price']

        assert first['bound_deficit_seconds'] > 0
        assert value['deficit_seconds'] == pytest.approx(first['bound_deficit_seconds'])
        assert value['share'] == pytest.approx(first['bound_deficit_seconds'] / 600)
        assert value['bound_files'] == 1
        assert value['dispatches'] == 2


def _unavailable_scene(scene: ReadoutScene, unavailable: int) -> ReadoutScene:
    scene.write_config()
    fit = scene.fit()
    for n in range(3):
        scene.verify_row(planned_block(f'rk-p{n}', fit=fit))
    reasons = [ScheduleUnavailableReason.NO_MODEL_FIT, ScheduleUnavailableReason.STATE_UNREADABLE]
    for n in range(unavailable):
        block = unavailable_block(f'rk-u{n}', reasons[n % 2])
        scene.verify_row(block)
        scene.verify_row(block, attempt=2)
    return scene


class TestUnavailablePlans:
    def test_unavailable_dispatches_over_all_by_reason_with_the_pass_mark(self, readout, capsys, scene):
        _unavailable_scene(scene, unavailable=2)

        value = _readout_json(readout, capsys, scene)['unavailable']

        assert (value['dispatches'], value['unavailable']) == (5, 2)
        assert value['share'] == pytest.approx(0.4)
        assert value['by_reason'] == {
            'no_model_fit': {'count': 1, 'share': pytest.approx(0.2)},
            'state_unreadable': {'count': 1, 'share': pytest.approx(0.2)},
        }
        assert value['pass_mark'] == 'under 1%'
        assert value['met'] is False

    def test_no_unavailable_dispatch_meets_the_mark(self, readout, capsys, scene):
        _unavailable_scene(scene, unavailable=0)

        value = _readout_json(readout, capsys, scene)['unavailable']

        assert (value['dispatches'], value['unavailable'], value['share'], value['met']) == (3, 0, 0.0, True)

    def test_the_text_prints_the_pass_mark(self, readout, capsys, scene):
        _unavailable_scene(scene, unavailable=2)

        _code, text = _readout_text(readout, capsys, scene)

        body = _section(text, 'Unavailable plans')
        assert WINDOW in body
        assert 'pass mark: under 1%' in body
        assert 'not met' in body


class TestRemoteDigests:
    def test_remote_planned_dispatches_by_report(self, readout, capsys, scene):
        scene.write_config()
        fit = scene.fit()
        scene.verify_row(planned_block('rk-l', fit=fit))
        for key, report in (('rk-m', matched_report()), ('rk-x', mismatched_report()), ('rk-n', None)):
            scene.verify_row(planned_block(key, fit=fit, report=report, runner_is_local=False), runner='remote-a')
        scene.verify_row(unavailable_block('rk-u'), runner='remote-a')

        value = _readout_json(readout, capsys, scene)['remote_digests']

        assert value == {
            'remote_planned': 3, 'with_report': 2, 'matched': 1, 'matched_share': pytest.approx(0.5), 'no_report': 1,
        }


class TestNoProducer:
    @pytest.mark.parametrize('with_config_only', [False, True])
    def test_every_block_section_says_no_producer_has_written(
        self, readout, capsys, scene, tmp_path, monkeypatch, with_config_only,
    ):
        config = scene.write_config()
        empty = tmp_path / 'empty'
        empty.mkdir()
        root = scene.root if with_config_only else empty
        # The config must resolve its project_root to the root read; ORCH_PROJECT_ROOT outranks the yaml's key.
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(root))

        code = readout.main(['--project-root', str(root), '--config', str(config)], now=NOW)
        text = capsys.readouterr().out
        json_code = readout.main(['--project-root', str(root), '--config', str(config), '--json'], now=NOW)
        document = json.loads(capsys.readouterr().out)

        assert (code, json_code) == (0, 0)
        for fragment in ('Share of test-seconds', 'Price of the bound', 'Unavailable plans', 'Remote digests'):
            assert NO_PRODUCER in _section(text, fragment)
        for key in BLOCK_SECTIONS:
            assert document[key] is None
        assert not (empty / 'data').exists()

    def test_a_config_resolving_another_project_root_is_refused(self, readout, capsys, scene, tmp_path, monkeypatch):
        config = scene.write_config()
        scene.fit()
        other = tmp_path / 'other'
        other.mkdir()
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(other))

        code = readout.main(['--project-root', str(scene.root), '--config', str(config)], now=NOW)
        captured = capsys.readouterr()

        assert code == 1
        assert captured.out == ''
        assert str(other) in captured.err and 'another project' in captured.err

    def test_a_config_that_does_not_load_exits_1(self, readout, capsys, scene, tmp_path):
        code = readout.main(['--project-root', str(scene.root), '--config', str(tmp_path / 'absent.yaml')], now=NOW)
        captured = capsys.readouterr()
        assert code == 1
        assert 'absent.yaml' in captured.err


class TestReadoutIsReadOnly:
    @pytest.mark.parametrize('extra', [(), ('--json',)])
    def test_the_readout_changes_nothing(self, readout, capsys, scene, extra):
        _share_scene(scene)
        _unavailable_scene(scene, unavailable=1)
        before = snapshot_tree(scene.root)

        code, _out = _readout_text(readout, capsys, scene, *extra)

        assert code == 0
        assert_read_only(before, snapshot_tree(scene.root))


#: flake_occurrence as a ledger older than the failing_host and rerun_host columns created it.
OLD_FLAKE_TABLE = (
    'CREATE TABLE flake_occurrence (id INTEGER PRIMARY KEY, observed_at TEXT NOT NULL, test_id TEXT NOT NULL, '
    'project_id TEXT NOT NULL, verdict TEXT NOT NULL, call_site TEXT NOT NULL, runner TEXT, merge_sha TEXT, '
    'task_id TEXT, psi_cpu_some10 REAL, detail TEXT NOT NULL)'
)


class TestRunsDbReads:
    """runs.db is read through shared.runs_read: an older ledger schema still reads, a naive timestamp does not."""

    def test_a_flake_ledger_older_than_the_host_columns_still_reads(self, readout, capsys, scene):
        scene.write_config()
        scene.fit()
        scene.landing('req-0')
        with sqlite3.connect(scene.runs_db) as conn:
            conn.execute('DROP TABLE IF EXISTS flake_occurrence')
            conn.execute(OLD_FLAKE_TABLE)
            conn.execute(
                "INSERT INTO flake_occurrence VALUES (1, ?, ?, 'scene', 'fails_in_isolation', 'merge_gate', "
                "'local', NULL, '1', NULL, '')",
                (RECENT.isoformat(), f'{A1}::test_a1'),
            )
        conn.close()

        document = _readout_json(readout, capsys, scene)

        assert document['negative_value']['head'] == scene.head()

    def test_an_event_timestamp_with_no_offset_is_a_read_error(self, readout, capsys, scene):
        scene.write_config()
        scene.rewrite_event(scene.landing('req-0'), timestamp=RECENT.replace(tzinfo=None).isoformat())

        code = readout.main(['--project-root', str(scene.root), '--config', str(scene.config_path)], now=NOW)
        captured = capsys.readouterr()

        assert code == 1
        assert captured.out == ''
        assert 'carries no offset' in captured.err


T0 = NOW - timedelta(hours=10)
#: bound 3, so two lane moves make a file bound due; F 10 and g 0.5; a trailing stop window of 2 landings.
LEAK_CONFIG = MergeTestScheduleConfig(
    bound_main_moves=3, leak_price_full_runs=10, delay_price_full_runs_per_request=0.5,
    stop=StopRuleConfig(window_landings=2),
)
LEAK_SCHEDULE = {
    'bound_main_moves': 3, 'leak_price_full_runs': 10, 'delay_price_full_runs_per_request': 0.5,
    'stop': {'window_landings': 2},
}


def _hours(n: float) -> datetime:
    return T0 + timedelta(hours=n)


def _landings(scene: ReadoutScene) -> None:
    """Three landings in the window: req-1 twice, req-2, req-4; req-3 did not land and req-5 is stale."""
    scene.landing('req-1', at=_hours(1))
    scene.landing('req-1', at=_hours(2))
    scene.landing('req-2', at=_hours(3))
    scene.landing('req-3', state='failed', at=_hours(4))
    scene.landing('req-4', at=_hours(5))
    scene.landing('req-5', at=STALE)


def _leak_scene(scene: ReadoutScene, *, blocks: bool = True, leaks: bool = True) -> list[dict]:
    """Five log dispatches an hour apart from T0 (cursors 1 to 5), two lane moves, and five would-leaks.

    W1 (rk0, A1) heats at cursor 2, reached by rk1: 1 verify, 1 hour. W2 (rk0, A2) heats at 5, but the
    second move makes it bound due first, so rk2 runs it: 2 verifies, 2 hours. W4 joins W1. W3 (rk3, B1) and
    W5 (rk-gone, whose block is not in the rows, B2) are not reached. rk0, rk3 are settled.
    """
    scene.write_config(**LEAK_SCHEDULE)
    fit = scene.fit()
    _landings(scene)
    written = []
    if blocks:
        for n in range(5):
            block = planned_block(
                f'rk{n}', fit=fit, cursor=n + 1, config=LEAK_CONFIG, taken_at=_hours(n),
                helper_changed=frozenset({'alpha'}) if n == 0 else frozenset(), root_input_changed=n == 3,
            )
            scene.verify_row(block, at=_hours(n))
            written.append(block)
    scene.move('mk1', at=_hours(0.5), config=LEAK_CONFIG)
    scene.move('mk2', at=_hours(1.5), config=LEAK_CONFIG)
    if leaks:
        scene.would_leaks(
            would_leak('rk0', A1, observed_at=T0, cursor=1, heat=2, requests=('req-a',)),
            would_leak('rk0', A2, observed_at=T0, cursor=1, heat=5),
            would_leak('rk1', A1, observed_at=_hours(1), cursor=2, heat=9, requests=('req-a',)),
            would_leak('rk3', B1, observed_at=_hours(3), cursor=4, heat=99),
            would_leak('rk-gone', B2, observed_at=_hours(3.5), cursor=4, heat=99),
        )
        scene.settle('rk0')
        scene.settle('rk3')
    return written


class TestWouldLeaks:
    def test_catches_per_100_landings_by_directory_with_their_delays(self, readout, capsys, scene):
        _leak_scene(scene)

        value = _readout_json(readout, capsys, scene)['would_leaks']

        assert value['landings'] == 3
        assert (value['catches'], value['catches_settled'], value['joined']) == (4, 3, 1)
        assert value['per_100_landings'] == pytest.approx(400 / 3)
        assert value['settled_per_100_landings'] == pytest.approx(100.0)
        assert value['by_directory'] == {
            'alpha/tests': {'all': 2, 'settled': 2},
            'beta/tests': {'all': 2, 'settled': 1},
        }
        assert value['delays'] == [
            {'run_key': 'rk0', 'file': A1, 'verifies': 1, 'hours': pytest.approx(1.0)},
            {'run_key': 'rk0', 'file': A2, 'verifies': 2, 'hours': pytest.approx(2.0)},
            {'run_key': 'rk3', 'file': B1, 'verifies': None, 'hours': None},
            {'run_key': 'rk-gone', 'file': B2, 'verifies': None, 'hours': None},
        ]
        assert value['delay_median_verifies'] == pytest.approx(1.5)
        assert value['delay_max_verifies'] == 2
        assert value['pass_mark'] == 'at most 1.5 per 100 landings'
        assert value['met'] is False

    def test_the_text_prints_the_delays_the_bound_caveat_and_the_mark(self, readout, capsys, scene):
        _leak_scene(scene)

        _code, text = _readout_text(readout, capsys, scene)

        body = _section(text, 'Would-leaks per 100 landings')
        assert WINDOW in body
        assert 'joined_to' in body
        assert 'not reached' in body
        assert 'upper bound' in body
        assert 'pass mark: at most 1.5 per 100 landings: not met' in body

    def test_planned_blocks_and_no_would_leak_measure_zero(self, readout, capsys, scene):
        _leak_scene(scene, leaks=False)

        value = _readout_json(readout, capsys, scene)['would_leaks']

        assert (value['landings'], value['catches'], value['per_100_landings']) == (3, 0, 0.0)
        assert value['met'] is True

    def test_no_planned_log_block_is_no_producer_for_sections_2_3_and_4(self, readout, capsys, scene):
        _leak_scene(scene, blocks=False)

        document = _readout_json(readout, capsys, scene)
        _code, text = _readout_text(readout, capsys, scene)

        for key in ('would_leaks', 'helper_root_leaks', 'net_value'):
            assert document[key] is None, key
        for fragment in ('Would-leaks per 100 landings', 'changed a helper', 'Net value'):
            assert NO_PRODUCER in _section(text, fragment)


class TestScheduleLeaks:
    def test_no_leak_row_is_no_producer(self, readout, capsys, scene):
        _leak_scene(scene)

        document = _readout_json(readout, capsys, scene)
        _code, text = _readout_text(readout, capsys, scene)

        assert document['schedule_leaks'] is None
        assert NO_PRODUCER in _section(text, 'SCHEDULE leaks per 100 landings')


class TestHelperAndRootInputLeaks:
    def test_catches_by_the_block_of_their_dispatch(self, readout, capsys, scene):
        _leak_scene(scene)

        value = _readout_json(readout, capsys, scene)['helper_root_leaks']

        assert value == {'catches': 4, 'helper_changed': {'alpha': 2}, 'root_input_changed': 1, 'block_missing': 1}


class TestNetValue:
    def test_saved_seconds_less_the_price_of_each_catch(self, readout, capsys, scene):
        blocks = _leak_scene(scene)

        value = _readout_json(readout, capsys, scene)['net_value']

        saved = sum(200.0 - sum(entry['seconds'] for entry in block['by_reason'].values()) for block in blocks)
        # W1: F*U = 10*200; W2: F*U + g*U*d(d-1)/2 = 2000 + 0.5*200*2*1/2; W3 not reached, d=1 so far.
        cost = 2000.0 + 2100.0 + 2000.0
        assert value['saved_seconds'] == pytest.approx(saved)
        assert value['cost_seconds'] == pytest.approx(cost)
        assert value['net_seconds'] == pytest.approx(saved - cost)
        assert value['net_full_runs'] == pytest.approx((saved - cost) / 200.0)
        assert (value['leak_price_full_runs'], value['delay_price_full_runs_per_request']) == (10, 0.5)
        assert (value['priced_apart'], value['priced_at_a_lower_bound']) == (1, 1)

    def test_the_text_carries_the_formula(self, readout, capsys, scene):
        _leak_scene(scene)

        _code, text = _readout_text(readout, capsys, scene)

        body = _section(text, 'Net value')
        assert 'F*U + g*U*d(d-1)/2' in body
        assert 'full runs' in body


class TestStopRule:
    def test_never_tripped_prints_not_tripped_and_both_measures(self, readout, capsys, scene):
        _leak_scene(scene)

        value = _readout_json(readout, capsys, scene)['stop_rule']
        _code, text = _readout_text(readout, capsys, scene)

        assert value['tripped'] is False
        assert value['tripped_at'] is None
        assert value['window_landings'] == 2
        assert value['trailing_landings'] == 2
        assert value['trailing_since'] == _hours(3).isoformat()
        assert value['settled_catches'] == 1
        assert value['schedule_leaks'] is None
        body = _section(text, 'Stop rule')
        assert 'not tripped' in body
        assert NO_PRODUCER in body

    def test_a_trip_prints_its_time_and_reason(self, readout, capsys, scene):
        _leak_scene(scene)
        scene.trip(_hours(6), 'rate')

        value = _readout_json(readout, capsys, scene)['stop_rule']
        _code, text = _readout_text(readout, capsys, scene)

        assert (value['tripped'], value['tripped_at'], value['trip_reason']) == (True, _hours(6).isoformat(), 'rate')
        body = _section(text, 'Stop rule')
        assert _hours(6).isoformat() in body
        assert 'rate' in body

    def test_a_rearmed_trip_prints_both_times(self, readout, capsys, scene):
        _leak_scene(scene)
        scene.trip(_hours(6), 'duration', rearmed_at=_hours(7))

        value = _readout_json(readout, capsys, scene)['stop_rule']

        assert value['tripped'] is False
        assert (value['tripped_at'], value['rearmed_at']) == (_hours(6).isoformat(), _hours(7).isoformat())
        assert value['trip_reason'] == 'duration'


def _scene_fit(fit_id: int = 0, *, flake_rate: dict[str, float] | None = None) -> ModelFit:
    return ModelFit(
        fit_id=fit_id, fitted_at=NOW - timedelta(days=1), full_run_seconds=200.0, seconds=SECONDS,
        flake_rate=flake_rate,
        hazard={cls: 1e-5 * (n + 1) for n, cls in enumerate(PRICED_CLASSES)},
        catches={cls: n for n, cls in enumerate(PRICED_CLASSES)},
    )


class TestFitHazards:
    def test_the_newest_fit_beside_the_start_hazards(self, readout, capsys, scene):
        scene.write_config()
        scene.fit()
        newest = scene.write_fit(_scene_fit())

        value = _readout_json(readout, capsys, scene)['fit_hazards']
        _code, text = _readout_text(readout, capsys, scene)

        start = MergeTestScheduleConfig().start_hazards()
        assert value['fit_id'] == newest.fit_id
        assert value['fitted_at'] == newest.fitted_at.isoformat()
        assert value['timed_files'] == 4
        assert value['flake_rate'] is None
        assert value['classes'] == {
            cls.value: {'fitted': pytest.approx(1e-5 * (n + 1)), 'start': start.for_class(cls), 'catches': n}
            for n, cls in enumerate(PRICED_CLASSES)
        }
        body = _section(text, 'hazards')
        assert 'flake rate: absent' in body
        assert str(newest.fit_id) in body
        assert FileClass.RECENT_RED.value in body

    def test_a_fit_with_flake_rates_prints_them(self, readout, capsys, scene):
        scene.write_config()
        scene.write_fit(_scene_fit(flake_rate={A1: 0.01, B1: 0.03}))

        value = _readout_json(readout, capsys, scene)['fit_hazards']

        assert value['flake_rate'] == {'files': 2, 'mean': pytest.approx(0.02)}

    def test_no_fit_is_no_producer(self, readout, capsys, scene):
        scene.write_config()

        assert _readout_json(readout, capsys, scene)['fit_hazards'] is None
        _code, text = _readout_text(readout, capsys, scene)
        assert NO_PRODUCER in _section(text, 'hazards')


SHA_A, SHA_Z = 'a' * 40, 'z' * 40


class TestPredictedAgainstMeasured:
    def test_the_block_fit_seconds_of_the_files_each_run_executed(self, readout, capsys, scene):
        scene.write_config()
        fit = scene.fit()
        scene.verify_row(planned_block('rk1', fit=fit), merge_sha=SHA_A)
        scene.verify_row(planned_block('rk1', fit=fit), merge_sha=SHA_A, attempt=2)
        untimed = 'gamma/tests/test_g.py'
        scene.outcome_run('or1', SHA_A, {
            'unit': {f'{A1}::test_x': 5.0, f'{A1}::test_y': 7.0, f'{untimed}::test_g': 5.0},
            'integration': {f'{B1}::test_b': 25.0},
        })
        scene.outcome_run('or2', SHA_Z, {'unit': {f'{A2}::test_z': 3.0}})
        scene.outcome_run('or-stale', SHA_A, {'unit': {f'{A1}::test_x': 99.0}}, at=STALE)
        scene.outcome_run('or-task', SHA_A, {'unit': {f'{A1}::test_x': 99.0}}, stage=Stage.TASK)
        scene.outcome_run('or-remote', SHA_A, {'unit': {f'{A1}::test_x': 99.0}}, runner='remote-a')

        value = _readout_json(readout, capsys, scene)['predicted_vs_measured']
        _code, text = _readout_text(readout, capsys, scene)

        assert value['runs_compared'] == 1
        assert value['predicted_seconds'] == pytest.approx(10.0 + 30.0)
        assert value['measured_seconds'] == pytest.approx(42.0)
        assert value['ratio'] == pytest.approx(42.0 / 40.0)
        assert value['no_block'] == 1
        body = _section(text, 'Predicted against measured')
        assert WINDOW in body
        assert 'counts 0' in body

    def test_no_outcome_row_in_the_window_is_no_producer(self, readout, capsys, scene):
        scene.write_config()
        fit = scene.fit()
        scene.verify_row(planned_block('rk1', fit=fit), merge_sha=SHA_A)
        scene.outcome_run('or-stale', SHA_A, {'unit': {f'{A1}::test_x': 9.0}}, at=STALE)

        assert _readout_json(readout, capsys, scene)['predicted_vs_measured'] is None
        _code, text = _readout_text(readout, capsys, scene)
        assert NO_PRODUCER in _section(text, 'Predicted against measured')


class TestBoundBreaches:
    def test_a_lane_move_with_a_selection_and_no_event_measures_zero(self, readout, capsys, scene):
        scene.write_config()
        scene.cover('rk-cover')
        tip, check = scene.move('mk1', selection=selection('0' * 40, (A1,)))
        assert check.breaches == ()

        value = _readout_json(readout, capsys, scene)['bound_breaches']
        _code, text = _readout_text(readout, capsys, scene)

        assert (value['lane_moves'], value['breach_moves'], value['breach_files'], value['inconsistent']) == (1, 0, 0, 0)
        assert (value['pass_mark'], value['met']) == ('none', True)
        assert 'pass mark: none: met' in _section(text, 'Bound breaches')
        assert tip

    def test_breach_entries_are_judged_by_the_planner_predicate(self, readout, capsys, scene):
        scene.write_config()
        tip, check = scene.move('mk1', selection=selection('0' * 40, (A1, B2)))
        assert len(check.breaches) == 2, 'no file is covered, so each left-out file is bound due'
        scene.breach_event(
            'mk1', tip, [{'path': b.path, 'uncovered': b.uncovered, 'bound': b.bound} for b in check.breaches],
        )
        scene.breach_event('mk2', tip, [{'path': A2, 'uncovered': 0, 'bound': 14}])
        scene.breach_event('mk-stale', tip, [{'path': A2, 'uncovered': None, 'bound': 14}], at=STALE)

        value = _readout_json(readout, capsys, scene)['bound_breaches']
        _code, text = _readout_text(readout, capsys, scene)

        assert (value['lane_moves'], value['breach_moves'], value['breach_files']) == (1, 2, 3)
        assert value['inconsistent'] == 1
        assert value['met'] is False
        assert {entry['path'] for entry in value['entries'] if entry['inconsistent']} == {A2}
        body = _section(text, 'Bound breaches')
        assert WINDOW in body
        assert 'inconsistent' in body
        assert 'pass mark: none: not met' in body

    def test_moves_with_no_selection_are_no_producer(self, readout, capsys, scene):
        scene.write_config()
        scene.move('mk1')

        assert _readout_json(readout, capsys, scene)['bound_breaches'] is None
        _code, text = _readout_text(readout, capsys, scene)
        assert NO_PRODUCER in _section(text, 'Bound breaches')


def _replay_scene(scene: ReadoutScene, *records) -> None:
    """rk1 ran A1 only (10 of U 200), so it left out 0.95 of a full run; its allowed wall is 0.525 of a pass."""
    scene.write_config()
    fit = scene.fit()
    scene.verify_row(planned_block('rk1', fit=fit, files=Files(changed=(A1,))))
    for record in records:
        scene.replay(record)


class TestSubsetReplays:
    def test_replays_by_baseline_with_the_aggregate_mark(self, readout, capsys, scene):
        _replay_scene(
            scene,
            replay_record('rk1', wall_seconds=50.0, baseline_wall=100.0, apart_seconds=30.0),
            replay_record('rk1', started_at=RECENT - timedelta(minutes=1), baseline_wall=None),
            replay_record('rk1', started_at=RECENT - timedelta(minutes=2), completed=False, apart_seconds=90.0),
            replay_record('rk-gone', started_at=RECENT - timedelta(minutes=3), apart_seconds=10.0),
            replay_record('rk1', started_at=STALE, apart_seconds=999.0),
        )

        value = _readout_json(readout, capsys, scene)['subset_replays']
        _code, text = _readout_text(readout, capsys, scene)

        assert (value['replays'], value['with_baseline'], value['without_baseline']) == (4, 3, 1)
        assert (value['judged'], value['unjudged']) == (1, 2)
        assert value['max_apart_seconds'] == pytest.approx(90.0)
        assert value['replay_wall_seconds'] == pytest.approx(50.0)
        assert value['allowed_wall_seconds'] == pytest.approx((1 - 0.95 / 2) * 100.0)
        assert value['met'] is True
        body = _section(text, 'Subset replays')
        assert WINDOW in body
        assert ': met' in body

    def test_a_replay_too_slow_for_its_share_is_not_met(self, readout, capsys, scene):
        _replay_scene(scene, replay_record('rk1', wall_seconds=60.0, baseline_wall=100.0))

        value = _readout_json(readout, capsys, scene)['subset_replays']

        assert (value['judged'], value['met']) == (1, False)

    def test_replays_with_no_baseline_leave_the_mark_with_no_producer(self, readout, capsys, scene):
        _replay_scene(scene, replay_record('rk1', baseline_wall=None))

        value = _readout_json(readout, capsys, scene)['subset_replays']
        _code, text = _readout_text(readout, capsys, scene)

        assert (value['replays'], value['without_baseline'], value['judged']) == (1, 1, 0)
        assert value['replay_wall_seconds'] is None
        assert value['met'] is False
        body = _section(text, 'Subset replays')
        assert NO_PRODUCER in body
        assert 'not met' in body

    def test_no_replay_record_is_no_producer(self, readout, capsys, scene):
        _replay_scene(scene)

        assert _readout_json(readout, capsys, scene)['subset_replays'] is None
        _code, text = _readout_text(readout, capsys, scene)
        assert NO_PRODUCER in _section(text, 'Subset replays')


class TestControls:
    def test_controls_their_median_and_the_share_over_budget(self, readout, capsys, scene):
        scene.write_config()
        scene.control_run({'seconds': 100.0, 'over_budget': False})
        scene.control_run({'seconds': 300.0, 'over_budget': True})
        scene.control_run({'seconds': 200.0, 'over_budget': False})
        scene.control_run({'seconds': 50.0})
        scene.control_run({'seconds': 999.0, 'over_budget': True}, at=STALE)

        value = _readout_json(readout, capsys, scene)['controls']

        assert value == {
            'runs': 3, 'median_seconds': pytest.approx(200.0), 'over_budget_share': pytest.approx(1 / 3),
            'unreadable': 1,
        }

    def test_no_control_run_is_no_producer(self, readout, capsys, scene):
        scene.write_config()

        assert _readout_json(readout, capsys, scene)['controls'] is None
        _code, text = _readout_text(readout, capsys, scene)
        assert NO_PRODUCER in _section(text, 'Controls')


class TestCausingLandings:
    def test_leaks_naming_a_causing_landing_by_class(self, readout, capsys, scene):
        scene.write_config()
        scene.move('mk1')
        seq = scene.move_seq('mk1')
        scene.leak('e1', cause_task_id='501', move_seq=seq)
        scene.leak('e2', cause_task_id='502', move_seq=seq)
        scene.leak('e3', leak_class='DIRECT_COMMIT', cause_task_id='501', move_seq=seq)
        scene.leak('e4', move_seq=seq)
        scene.leak('e5', cause_task_id='503', move_seq=99_999)

        value = _readout_json(readout, capsys, scene)['causing_landings']
        _code, text = _readout_text(readout, capsys, scene)

        assert value == {
            'leaks': 4,
            'with_cause': 3,
            'by_class': {
                'DIRECT_COMMIT': {'leaks': 1, 'causing_tasks': ['501']},
                'SCHEDULE': {'leaks': 2, 'causing_tasks': ['501', '502']},
            },
            'not_in_window': 1,
        }
        body = _section(text, 'causing landing')
        assert '501' in body

    def test_no_leak_row_is_no_producer(self, readout, capsys, scene):
        scene.write_config()
        scene.move('mk1')

        assert _readout_json(readout, capsys, scene)['causing_landings'] is None
        _code, text = _readout_text(readout, capsys, scene)
        assert NO_PRODUCER in _section(text, 'causing landing')


class TestNegativeValue:
    def test_section_14_prints_both_lists_at_main_head(self, readout, capsys, scene):
        scene.write_config()
        scene.write_fit(ModelFit(
            fit_id=0, fitted_at=NOW - timedelta(days=1), full_run_seconds=1000.0,
            seconds={A1: 30.0, A2: 30.0, B1: 30.0, B2: 15.0}, flake_rate={A1: 0.5, A2: 1.0, B1: 0.3, B2: 0.1},
            hazard={cls: 4e-4 for cls in PRICED_CLASSES}, catches={cls: 0 for cls in PRICED_CLASSES},
        ))

        value = _readout_json(readout, capsys, scene)['negative_value']
        _code, text = _readout_text(readout, capsys, scene)

        assert value['head'] == scene.head()
        assert [entry['path'] for entry in value['run_longer_than_value']] == [A1, A2, B1, B2]
        assert value['run_longer_than_value'][0]['excess'] == pytest.approx(20.0)
        assert [entry['path'] for entry in value['flake_costlier_than_value']] == [A2, A1, B1]
        assert value['flake_costlier_than_value'][0]['flake_cost'] == pytest.approx(50.0)
        body = _section(text, 'D14')
        assert A1 in body
        assert 'no owner' in body
        assert NO_PRODUCER not in body

    def test_no_fit_is_no_producer(self, readout, capsys, scene):
        scene.write_config()

        assert _readout_json(readout, capsys, scene)['negative_value'] is None
        _code, text = _readout_text(readout, capsys, scene)
        assert NO_PRODUCER in _section(text, 'D14')



MARKS = ('would_leaks', 'bound', 'unavailable', 'replay_time', 'subset_failures', 'landings')


def _turn_on(readout, capsys, scene: ReadoutScene, config) -> tuple[int, list[str], dict]:
    code = readout.main(['--turn-on-check', '--project-root', str(scene.root), '--config', str(config)], now=NOW)
    lines = capsys.readouterr().out.splitlines()
    verdict = _last_json(lines)
    assert set(verdict) >= {'verdict', 'marks', 'failed'}, verdict
    return code, lines, verdict


def _mark_line(lines: list[str], key: str) -> str:
    found = [line for line in lines[:-1] if line.startswith(f'mark {key}:')]
    assert len(found) == 1, (key, lines)
    return found[0]


def _add_twins(scene: ReadoutScene) -> None:
    """TWIN under both modules, committed before the scene's marks are built so they read the new head."""
    scene.add_files({f'{prefix}/{TWIN}': 'def test_twin():\n    pass\n' for prefix in ('alpha', 'beta')})


class TestTurnOnCheck:
    def test_every_mark_met_exits_0(self, readout, capsys, scene):
        config = all_marks_met(scene)

        code, lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 0, lines
        assert verdict['verdict'] == 'pass'
        assert verdict['failed'] == []
        assert verdict['marks'] == {key: 'met' for key in MARKS}
        for key in MARKS:
            line = _mark_line(lines, key)
            assert 'measured' in line and 'threshold' in line and line.endswith(': met'), line
        minimum = [line for line in lines if line.startswith('landing minimum:')]
        assert len(minimum) == 1
        assert f'{TURN_ON_LANDINGS} landings' in minimum[0]
        assert 'stop rule' in minimum[0]

    @pytest.mark.parametrize(('key', 'spoil'), [
        ('would_leaks', lambda scene: scene.would_leaks(
            would_leak('rk1', A2, observed_at=RECENT - timedelta(minutes=30), cursor=1, heat=99),
        )),
        ('bound', lambda scene: scene.breach_event('mk1', 't' * 40, [{'path': B2, 'uncovered': None, 'bound': 8}])),
        ('unavailable', lambda scene: scene.verify_row(unavailable_block('rk-u'))),
    ])
    def test_a_mark_failing_alone_exits_1(self, readout, capsys, scene, key, spoil):
        config = all_marks_met(scene)
        spoil(scene)

        code, _lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 1
        assert verdict['verdict'] == 'fail'
        assert verdict['failed'] == [key]
        assert verdict['marks'][key] == 'not_met'

    @pytest.mark.parametrize(('key', 'knobs'), [
        ('replay_time', {'replay_wall': 60.0}),
        ('subset_failures', {'owned': False}),
        ('subset_failures', {'failing_overflow': 1}),
        ('landings', {'landings': TURN_ON_LANDINGS - 1}),
    ])
    def test_a_figure_failing_alone_exits_1(self, readout, capsys, scene, key, knobs):
        config = all_marks_met(scene, **knobs)

        code, _lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 1
        assert verdict['failed'] == [key]
        assert verdict['marks'][key] == 'not_met'

    @pytest.mark.parametrize(('knobs', 'keys'), [
        ({'blocks': False}, {'would_leaks', 'unavailable', 'replay_time'}),
        ({'moves': False}, {'bound'}),
        ({'replays': False}, {'replay_time', 'subset_failures'}),
        ({'baseline': False}, {'replay_time'}),
    ])
    def test_a_producer_removed_is_no_producer(self, readout, capsys, scene, knobs, keys):
        config = all_marks_met(scene, **knobs)

        code, lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 1
        assert set(verdict['failed']) == keys
        for key in keys:
            assert verdict['marks'][key] == 'no_producer'
            assert _mark_line(lines, key).endswith(f'verdict: not met ({NO_PRODUCER})')
        assert len([line for line in lines if line.startswith('landing minimum:')]) == 1

    def test_a_failing_id_owned_by_open_flake_debt_is_owned(self, readout, capsys, scene):
        config = all_marks_met(scene, owned=False)
        assert scene.debt_owner(FAILING)

        code, lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 0, lines
        assert verdict['marks']['subset_failures'] == 'met'

    @pytest.mark.parametrize(('debt', 'outcome'), [
        ('tests/test_a1.py::test_a1', 'met'),
        ('alpha/tests/test_a1.py::test_a1', 'met'),
        ('tests/test_a1.py::test_other', 'not_met'),
        ('alpha::tests/test_a2.py::test_a1', 'not_met'),
    ])
    def test_open_flake_debt_owns_a_failing_id_at_its_file_and_node(self, readout, capsys, scene, debt, outcome):
        """Debt the merge gate recorded module-relative owns the replay's module-qualified id, as D14 matches it;
        a debt on another test of the file, or on another file, does not."""
        config = all_marks_met(scene, owned=False)
        assert scene.debt_owner(debt)

        _code, lines, verdict = _turn_on(readout, capsys, scene, config)

        assert verdict['marks']['subset_failures'] == outcome, lines

    @pytest.mark.defect('review:12430:9c4d073e6eed')
    def test_a_module_relative_debt_naming_two_modules_twins_owns_nothing(self, readout, capsys, scene):
        """A debt recorded module-relative cannot say which module's twin it is, so it owns neither module's."""
        _add_twins(scene)
        config = all_marks_met(scene, owned=False, failing=f'alpha::{TWIN}::test_twin')
        assert scene.debt_owner(f'{TWIN}::test_twin')

        code, lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 1, lines
        assert verdict['failed'] == ['subset_failures']
        assert verdict['marks']['subset_failures'] == 'not_met'

    @pytest.mark.parametrize(('debt', 'outcome'), [
        (f'alpha::{TWIN}::test_twin', 'met'),
        (f'alpha/{TWIN}::test_twin', 'met'),
        (f'beta/{TWIN}::test_twin', 'not_met'),
        (f'beta::{TWIN}::test_twin', 'not_met'),
    ])
    def test_a_debt_naming_one_twin_owns_only_that_twin(self, readout, capsys, scene, debt, outcome):
        """An id equal to the failing id owns it; a repo-rooted or module-qualified id names one file, which owns
        the failure only when it is the failing test's."""
        _add_twins(scene)
        config = all_marks_met(scene, owned=False, failing=f'alpha::{TWIN}::test_twin')
        assert scene.debt_owner(debt)

        code, lines, verdict = _turn_on(readout, capsys, scene, config)

        assert verdict['marks']['subset_failures'] == outcome, lines
        if outcome == 'met':
            assert code == 0, lines

    def test_a_failing_id_naming_two_files_fails_closed(self, readout, capsys, scene):
        """A root-level twin of alpha's A1 gives FAILING two real readings, so only an equal id could own it."""
        scene.add_files({'tests/test_a1.py': 'def test_a1():\n    pass\n'})
        config = all_marks_met(scene, owned=False)
        assert scene.debt_owner(A1 + '::test_a1')

        code, lines, verdict = _turn_on(readout, capsys, scene, config)

        assert verdict['marks']['subset_failures'] == 'not_met', lines
        assert code == 1

    def test_a_read_fault_outside_the_readout_errors_still_ends_with_the_json_line(self, readout, capsys, scene):
        config = all_marks_met(scene)
        episodes = scene.episodes_path()
        episodes.unlink()
        episodes.mkdir()

        code, _lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 1
        assert verdict['verdict'] == 'fail'
        assert verdict['error'].startswith('IsADirectoryError')

    @pytest.mark.parametrize('fault', ['replay_record', 'block', 'episodes'])
    def test_a_read_error_exits_1(self, readout, capsys, scene, fault):
        config = all_marks_met(scene)
        if fault == 'replay_record':
            (scene.root / 'data' / 'orchestrator' / 'merge-schedule-replays' / 'zz-bad.json').write_text('{"format": 1}')
        elif fault == 'block':
            scene.verify_row({'status': 'planned', 'run_key': 'rk-bad'})
        else:
            scene.episodes_path().write_text('[not json')

        code, _lines, verdict = _turn_on(readout, capsys, scene, config)

        assert code == 1
        assert verdict['verdict'] == 'fail'
        assert verdict.get('error')

    def test_a_config_that_does_not_load_exits_1_with_a_json_line(self, readout, capsys, scene, tmp_path):
        code, _lines, verdict = _turn_on(readout, capsys, scene, tmp_path / 'absent.yaml')

        assert code == 1
        assert verdict['verdict'] == 'fail'
        assert 'absent.yaml' in verdict['error']

    def test_each_threshold_is_the_section_pass_mark(self, readout, capsys, scene):
        config = all_marks_met(scene)

        _code, lines, _verdict = _turn_on(readout, capsys, scene, config)
        document = _readout_json(readout, capsys, scene)

        for key, section, field in (
            ('would_leaks', 'would_leaks', 'pass_mark'), ('bound', 'bound_breaches', 'pass_mark'),
            ('unavailable', 'unavailable', 'pass_mark'), ('replay_time', 'subset_replays', 'pass_mark'),
            ('subset_failures', 'subset_replays', 'subset_failures_pass_mark'),
        ):
            assert f'threshold {document[section][field]};' in _mark_line(lines, key), key

    def test_the_turn_on_check_is_read_only(self, readout, capsys, scene):
        config = all_marks_met(scene)
        before = snapshot_tree(scene.root)

        _turn_on(readout, capsys, scene, config)

        assert_read_only(before, snapshot_tree(scene.root))


class TestLiveCheckAgreesWithTheReadout:
    """The live check's two block predicates are written twice, stdlib and package; one scene pins they agree."""

    @pytest.mark.parametrize('report', [None, 'matched', 'mismatched'])
    def test_blocks_and_matched_digests_agree(self, readout, capsys, scene, report):
        scene.write_config()
        fit = scene.fit()
        scene.verify_row(planned_block('rk-l', fit=fit))
        chosen = {'matched': matched_report(), 'mismatched': mismatched_report(), None: None}[report]
        scene.verify_row(planned_block('rk-r', fit=fit, report=chosen, runner_is_local=False), runner='remote-a')

        _code, _lines, live = _live(readout, capsys, scene)
        document = _readout_json(readout, capsys, scene)

        matched = document['remote_digests']['matched']
        assert (live['counts']['remote_digest_matched'] >= 1) == (matched >= 1)
        assert (live['counts']['schedule_blocks'] >= 1) == (document['unavailable']['dispatches'] >= 1)



def _every_producer(scene: ReadoutScene) -> None:
    """all_marks_met plus every producer the marks do not need: one scene in which every section measures."""
    all_marks_met(scene)
    fit = scene.fit()
    scene.verify_row(unavailable_block('rk-u'))
    scene.verify_row(planned_block('rk-r', fit=fit, report=matched_report(), runner_is_local=False), runner='remote-a')
    scene.would_leaks(would_leak('rk1', A2, observed_at=RECENT - timedelta(minutes=30), cursor=1, heat=99))
    scene.settle('rk1')
    tip, _check = scene.move('mk-breach', selection=selection('0' * 40, (B2,)))
    scene.breach_event('mk-breach', tip, [{'path': B2, 'uncovered': None, 'bound': 8}])
    scene.outcome_run('or1', 'm' * 40, {'unit': {f'{A1}::test_a1': 9.0}})
    scene.control_run({'seconds': 120.0, 'over_budget': False})
    scene.leak('e1', cause_task_id='501', move_seq=scene.move_seq('mk1'))
    scene.trip(RECENT, 'rate')
    scene.red(f'alpha::{A2.removeprefix("alpha/")}::test_a2')
    scene.debt_owner(f'beta::{B1.removeprefix("beta/")}::test_b1')


class TestEverySection:
    def test_every_section_measures_when_every_producer_has_written(self, readout, capsys, scene):
        _every_producer(scene)

        code, text = _readout_text(readout, capsys, scene)
        document = _readout_json(readout, capsys, scene)

        assert code == 0
        assert NO_PRODUCER not in text, text
        sections = _sections(text)
        assert len(sections) == 16, list(sections)
        assert [key for key, value in document.items() if value is None] == []


class TestUsage:
    @pytest.mark.parametrize('argv', [['--live-check', '--turn-on-check'], ['--days', '0'], ['--days', 'two']])
    def test_a_usage_error_exits_2(self, readout, capsys, argv):
        with pytest.raises(SystemExit) as raised:
            readout.main(argv, now=NOW)
        capsys.readouterr()
        assert raised.value.code == 2

    def test_the_window_honours_days(self, readout, capsys, scene):
        scene.write_config()
        fit = scene.fit()
        start = NOW - timedelta(days=3)
        scene.verify_row(planned_block('rk-in', fit=fit), at=start + timedelta(seconds=1))
        scene.verify_row(planned_block('rk-start', fit=fit), at=start)
        scene.verify_row(planned_block('rk-out', fit=fit), at=start - timedelta(seconds=1))
        scene.verify_row(planned_block('rk-end', fit=fit), at=NOW)

        code, out = _readout_text(readout, capsys, scene, '--json', '--days', '3')

        assert code == 0
        assert json.loads(out)['unavailable']['dispatches'] == 2
