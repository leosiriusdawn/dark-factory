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
from _merge_test_schedule_readout_scene import (
    NOW,
    RECENT,
    STALE,
    ReadoutScene,
    assert_read_only,
    matched_report,
    mismatched_report,
    planned_block,
    snapshot_tree,
)
from _scripts_loader import SCRIPTS_DIR, load_script

pytestmark = pytest.mark.medium

SCRIPT = SCRIPTS_DIR / 'merge_test_schedule_readout.py'
CONDITIONS = ('schedule_blocks', 'coverage_from_verdicts', 'remote_digest_matched')


@pytest.fixture(scope='module')
def readout():
    return load_script('merge_test_schedule_readout.py', 'merge_test_schedule_readout_under_test')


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
