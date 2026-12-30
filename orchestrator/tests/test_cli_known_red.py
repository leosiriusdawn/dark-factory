"""``orchestrator known-red list | clear`` on a project's runs.db (plans/rotating-merge-test-schedule-prd.md §6.11)."""
from __future__ import annotations

import asyncio
import getpass
import json
import sqlite3
from pathlib import Path

import pytest
import yaml
from _known_red_fakes import ROOT, BookScene, evidence, file_check, make_book
from click.testing import CliRunner
from shared.project_layout import orchestrator_data_dir, runs_db

from orchestrator.cli import main
from orchestrator.merge_lane.known_red import ArmSource

T, U = file_check('t'), file_check('u')
FILE = T.file


def _project(tmp_path: Path) -> Path:
    config = tmp_path / 'dark-factory-orchestrator.yaml'
    config.write_text(yaml.safe_dump({'project_root': str(tmp_path)}))
    return config


def _armed(tmp_path: Path) -> BookScene:
    async def build() -> BookScene:
        scene = await make_book(orchestrator_data_dir(tmp_path))
        await scene.book.arm(
            [T, U], first_red_sha=ROOT, source=ArmSource.PROBE, evidence=evidence([T, U]), fix_task_id='42',
        )
        return scene
    return asyncio.run(build())


def _invoke(config: Path, *args: str):
    return CliRunner().invoke(main, ['known-red', *args, '--config', str(config)])


def _cleared_rows(tmp_path: Path) -> list[dict]:
    with sqlite3.connect(runs_db(tmp_path)) as conn:
        rows = conn.execute("SELECT data FROM events WHERE event_type = 'main_known_red'").fetchall()
    return [data for (raw,) in rows if (data := json.loads(raw))['transition'] == 'cleared']


class TestList:
    def test_an_absent_runs_db_is_an_empty_book_and_stays_absent(self, tmp_path):
        config = _project(tmp_path)

        result = _invoke(config, 'list')

        assert result.exit_code == 0, result.output
        assert 'no open entries' in result.output
        assert not runs_db(tmp_path).exists()

    def test_json_of_an_empty_book_is_an_empty_list(self, tmp_path):
        result = _invoke(_project(tmp_path), 'list', '--json')

        assert result.exit_code == 0, result.output
        assert json.loads(result.output) == []

    def test_an_open_file_is_listed_with_its_ids_commit_age_owner_and_passes(self, tmp_path):
        config = _project(tmp_path)
        _armed(tmp_path)

        text = _invoke(config, 'list')
        listed = _invoke(config, 'list', '--json')

        assert text.exit_code == 0, text.output
        assert FILE in text.output
        assert T.test_id in text.output and U.test_id in text.output
        (item,) = json.loads(listed.output)
        assert item['file'] == FILE
        assert item['test_ids'] == [T.test_id, U.test_id]
        assert (item['first_red_sha'], item['fix_task_id'], item['passed_over']) == (ROOT, '42', 0)
        assert isinstance(item['age_secs'], int)


class TestClear:
    def test_a_clear_closes_the_file_and_writes_one_cleared_row(self, tmp_path):
        config = _project(tmp_path)
        _armed(tmp_path)

        result = _invoke(config, 'clear', FILE, '--reason', 'env fixed')

        assert result.exit_code == 0, result.output
        assert json.loads(_invoke(config, 'list', '--json').output) == []
        (row,) = _cleared_rows(tmp_path)
        assert (row['reason'], row['by'], row['file']) == ('OPERATOR', getpass.getuser(), FILE)
        assert row['test_ids'] == [T.test_id, U.test_id]

    def test_by_names_the_operator_and_test_id_clears_one_test(self, tmp_path):
        config = _project(tmp_path)
        _armed(tmp_path)

        result = _invoke(config, 'clear', FILE, '--test-id', T.test_id, '--reason', 'fixed', '--by', 'leo')

        assert result.exit_code == 0, result.output
        (item,) = json.loads(_invoke(config, 'list', '--json').output)
        assert item['test_ids'] == [U.test_id]
        (row,) = _cleared_rows(tmp_path)
        assert (row['by'], row['test_ids']) == ('leo', [T.test_id])

    def test_a_clear_needs_a_reason(self, tmp_path):
        config = _project(tmp_path)
        _armed(tmp_path)

        result = _invoke(config, 'clear', FILE)

        assert result.exit_code != 0
        assert '--reason' in result.output
        assert len(json.loads(_invoke(config, 'list', '--json').output)[0]['test_ids']) == 2

    def test_a_file_with_no_open_entry_exits_one_naming_it(self, tmp_path):
        config = _project(tmp_path)
        _armed(tmp_path)

        result = _invoke(config, 'clear', 'pkg/tests/test_nowhere.py', '--reason', 'x')

        assert result.exit_code == 1
        assert 'pkg/tests/test_nowhere.py' in result.output
        assert _cleared_rows(tmp_path) == []

    def test_a_runs_db_that_cannot_be_written_exits_one_saying_so(self, tmp_path):
        config = _project(tmp_path)
        db = runs_db(tmp_path)
        db.parent.mkdir(parents=True)
        db.write_bytes(b'not a database ' * 256)

        result = _invoke(config, 'clear', FILE, '--reason', 'x')

        assert result.exit_code == 1
        assert 'cannot be written' in result.output
        assert result.exception is None or isinstance(result.exception, SystemExit)

    def test_the_running_book_drops_the_cleared_entries_at_its_next_tick(self, tmp_path):
        config = _project(tmp_path)
        scene = _armed(tmp_path)

        assert _invoke(config, 'clear', FILE, '--reason', 'env fixed').exit_code == 0
        asyncio.run(scene.book.tick(scene.clock.advance(seconds=1)))

        assert scene.book.open() == ()
        assert len(_cleared_rows(tmp_path)) == 1


@pytest.mark.parametrize('command', ['list', 'clear'])
def test_each_command_is_under_the_known_red_group(command):
    result = CliRunner().invoke(main, ['known-red', command, '--help'])

    assert result.exit_code == 0, result.output
