"""measure_chain_head_rank: where the scheduler ranks a high, deep, long-waiting chain head against its window."""

from __future__ import annotations

import json
from pathlib import Path

import measure_chain_head_rank as rank
import pytest

pytestmark = pytest.mark.medium

REPO = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPO / 'orchestrator' / 'tests' / 'fixtures' / 'scheduler_candidates'
FIXTURE = FIXTURE_DIR / '2026-10-12.json'


@pytest.fixture(autouse=True)
def _restore_orch_config_path(monkeypatch, tmp_path):
    """load_config exports ORCH_CONFIG_PATH; monkeypatch puts it back after each test."""
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'unused.yaml'))


def _config(tmp_path: Path, window: int) -> Path:
    path = tmp_path / f'orchestrator-{window}.yaml'
    path.write_text(f'project_root: {tmp_path}\nmax_concurrent_tasks: {window}\n')
    return path


def _measure(capsys, *argv: str) -> tuple[int, dict]:
    code = rank.main(list(argv))
    return code, json.loads(capsys.readouterr().out)


def test_the_fixture_chain_head_ranks_inside_the_window(tmp_path, capsys):
    code, report = _measure(
        capsys, '--source', 'fixture', '--fixture', str(FIXTURE), '--config', str(_config(tmp_path, 36)),
    )

    assert code == 0
    assert (report['source'], report['population'], report['candidates'], report['window']) == (
        'fixture', 'all_pending', 1480, 36,
    )
    assert report['pins_and_boosts_applied'] is False
    assert report['live_unmeasurable'] is None
    head = report['chain_head']
    assert (head['id'], head['tier'], head['transitive_count']) == ('5037', 'high', 23)
    assert head['wait_hours'] >= 48
    assert 1 <= head['rank'] <= 36
    assert report['inside_window'] is True


def test_a_window_of_two_leaves_the_head_outside(tmp_path, capsys):
    code, report = _measure(
        capsys, '--source', 'fixture', '--fixture', str(FIXTURE), '--config', str(_config(tmp_path, 2)),
    )

    assert code == 1, 'the two critical candidates rank ahead of the head'
    assert report['inside_window'] is False
    assert report['window'] == 2


def test_the_default_fixture_is_the_newest_committed_dump(tmp_path, capsys):
    code, report = _measure(capsys, '--source', 'fixture', '--config', str(_config(tmp_path, 36)))

    assert code == 0
    assert Path(report['origin']).parent == FIXTURE_DIR
    assert Path(report['origin']) == sorted(FIXTURE_DIR.glob('*.json'))[-1]
