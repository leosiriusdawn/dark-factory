"""scripts/merge_test_schedule_readout.py over real stores written by the producers (task 12430).

The script is loaded with load_script and driven through main(argv, now); every store in a scene is written
through its producer's public writer (see _merge_test_schedule_readout_scene.py).
"""
from __future__ import annotations

import json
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
    NOW,
    RECENT,
    SECONDS,
    STALE,
    Files,
    ReadoutScene,
    assert_read_only,
    matched_report,
    mismatched_report,
    planned_block,
    snapshot_tree,
    unavailable_block,
    would_leak,
)
from _scripts_loader import SCRIPTS_DIR, load_script

from orchestrator.merge_test_schedule.plan import ScheduleUnavailableReason
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig, StopRuleConfig

pytestmark = pytest.mark.medium

SCRIPT = SCRIPTS_DIR / 'merge_test_schedule_readout.py'
CONDITIONS = ('schedule_blocks', 'coverage_from_verdicts', 'remote_digest_matched')


@pytest.fixture(scope='module')
def readout():
    return load_script('merge_test_schedule_readout.py', 'merge_test_schedule_readout_under_test')


@pytest.fixture(autouse=True)
def _config_env(monkeypatch):
    """load_config records the path it loaded in ORCH_CONFIG_PATH; monkeypatch restores it after each test."""
    monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)


@pytest.fixture
def scene(tmp_path) -> ReadoutScene:
    return ReadoutScene.build(tmp_path / 'project')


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


class TestLiveCheckUnderBarePython:
    """-S drops site-packages, so a module-level import outside the stdlib fails the run."""

    @staticmethod
    def _bare(scene: ReadoutScene) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, '-I', '-S', str(SCRIPT), '--live-check', '--project-root', str(scene.root)],
            capture_output=True, text=True, check=False, timeout=120,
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
    def test_every_block_section_says_no_producer_has_written(self, readout, capsys, scene, tmp_path, with_config_only):
        config = scene.write_config()
        empty = tmp_path / 'empty'
        empty.mkdir()
        root = scene.root if with_config_only else empty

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
