"""`orchestrator merge-test-schedule plan --tip`: the read-only plan report over a real repository and store."""
from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from _merge_test_schedule_fit import model_fit
from _merge_test_schedule_fixtures import SchedRepo
from click.testing import CliRunner

from orchestrator.cli import main
from orchestrator.flake_ledger import ledger_db_path
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import FileClass, Mode, ModelFit, value
from orchestrator.merge_test_schedule.plan import is_rotation_turn
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    advance_cursor,
    cache_guard_flags,
    record_verdict,
    schedule_db_path,
    write_model_fit,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = pytest.mark.medium

CONFIG = MergeTestScheduleConfig()
SLOW = 'A/tests/test_slow.py'
FAST = 'A/tests/test_fast.py'
EDITED = 'A/tests/test_edited.py'
GUARD = 'tests/repo_guards/test_rg.py'
_FILES = {
    'A/orchestrator.yaml': 'test_command: pytest tests\n',
    SLOW: 'def test_slow():\n    pass\n',
    FAST: 'def test_fast():\n    pass\n',
    EDITED: 'def test_edited():\n    pass\n',
    GUARD: 'def test_rg():\n    pass\n',
    'README.md': 'readme\n',
}


def _config(project: Path) -> Path:
    """A config at the project root, which IS ``tmp_path``: conftest pins ORCH_PROJECT_ROOT there."""
    cfg = project / 'dark-factory-orchestrator.yaml'
    cfg.write_text(yaml.dump({'project_root': str(project)}))
    return cfg


def _plan(cfg: Path, tip: str):
    return CliRunner().invoke(main, ['merge-test-schedule', 'plan', '--tip', tip, '--config', str(cfg)])


async def _seed(store: ScheduleStore, repo: SchedRepo, tip: str) -> ModelFit:
    fit = await write_model_fit(
        store, model_fit(fit_id=0, full_run_seconds=700.0, seconds={SLOW: 700.0}), source_counts={'file_runs': 0},
    )
    await record_verdict(
        store, None, {'A': frozenset({SLOW, FAST, EDITED}), 'tests/repo_guards': frozenset({GUARD})},
        tip_commit=repo.head(), run_key='r0', mode=Mode.LOG, now=datetime(2026, 12, 7, tzinfo=UTC),
    )
    await cache_guard_flags(store, GitCli(repo.root, 'main'), tip)
    for _ in range(3):
        await advance_cursor(store)
    return fit


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class TestPlanCommand:
    def test_an_empty_store_says_every_file_runs_and_creates_nothing(self, tmp_path):
        repo = SchedRepo.init(tmp_path, _FILES)

        result = _plan(_config(tmp_path), repo.head())

        assert result.exit_code == 0, result.output
        for shown in ('configured mode off', 'effective mode off', 'record-only', 'no_model_fit', 'every file runs'):
            assert shown in result.output, result.output
        assert not schedule_db_path(tmp_path).exists(), result.output
        assert not ledger_db_path(tmp_path).exists(), result.output

    def test_a_seeded_store_reports_reasons_classes_and_each_file_left_out(self, tmp_path):
        repo = SchedRepo.init(tmp_path, _FILES)
        tip = repo.branch_commit({EDITED: 'def test_edited():\n    assert True\n'})
        store = ScheduleStore(schedule_db_path(tmp_path))
        fit = asyncio.run(_seed(store, repo, tip))
        assert not is_rotation_turn(SLOW, 3, CONFIG.bound_main_moves)

        result = _plan(_config(tmp_path), tip)

        assert result.exit_code == 0, result.output
        lines = result.output.splitlines()
        for shown in (f'fit {fit.fit_id}', 'cursor 3', 'new members 1', '4 files'):
            assert shown in result.output, result.output
        for shown in ('changed: 1 files, 0.0 s', 'gate_only: 1 files, 0.0 s', 'value: 1 files, 0.0 s'):
            assert any(line.strip() == shown for line in lines), result.output
        for shown in ('changed: 1 of 1 files run', 'gate_only: 1 of 1 files run', 'rest: 1 of 2 files run'):
            assert any(line.strip() == shown for line in lines), result.output
        assert 'left out: 1' in lines, result.output
        worth = value(FileClass.REST, 700.0, None, 1, 1, fit, CONFIG.schedule_params().prices)
        assert worth < 0
        slow_line = next(line for line in lines if SLOW in line)
        assert slow_line.split() == [SLOW, 'rest', f'{worth:+.2f}', '700.0']

    def test_the_command_writes_nothing_to_the_store(self, tmp_path):
        repo = SchedRepo.init(tmp_path, _FILES)
        tip = repo.branch_commit({EDITED: 'def test_edited():\n    assert True\n'})
        store = ScheduleStore(schedule_db_path(tmp_path))
        asyncio.run(_seed(store, repo, tip))
        cfg = _config(tmp_path)
        before = _sha256(store.path)

        first = _plan(cfg, tip)
        second = _plan(cfg, tip)

        assert first.exit_code == 0 and second.exit_code == 0, first.output + second.output
        assert 'cursor 3' in first.output and 'cursor 3' in second.output, second.output
        assert _sha256(store.path) == before

    def test_an_unreadable_store_shows_an_unknown_effective_mode_and_every_file_runs(self, tmp_path):
        repo = SchedRepo.init(tmp_path, _FILES)
        store = schedule_db_path(tmp_path)
        store.parent.mkdir(parents=True)
        store.write_bytes(b'this is not a database ' * 64)

        result = _plan(_config(tmp_path), repo.head())

        assert result.exit_code == 0, result.output
        assert 'configured mode off, effective mode unknown (state_unreadable: ' in result.output, result.output
        assert 'plan unavailable: state_unreadable' in result.output, result.output
        assert 'every file runs' in result.output, result.output

    def test_an_unknown_tip_is_tip_unresolved(self, tmp_path):
        SchedRepo.init(tmp_path, _FILES)

        result = _plan(_config(tmp_path), 'deadbeef')

        assert result.exit_code == 0, result.output
        assert 'tip_unresolved' in result.output, result.output
        assert 'every file runs' in result.output, result.output
