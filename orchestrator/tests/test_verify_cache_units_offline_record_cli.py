"""`orchestrator verify-cache units record` (task 15457): what it takes and refuses, whose registry it records
into, and what it exits with when it is not to record. What it records is test_verify_cache_units_offline_record.py's
and, end to end, test_verify_units_offline_record.py's."""
from __future__ import annotations

import shlex
from pathlib import Path

import pytest
import yaml
from _git_checkouts import main_checkout_with_lane
from click.testing import CliRunner, Result
from shared.lane_probe import NO_VERDICT_EXIT_STATUS, NO_VERDICT_READ, NO_VERDICT_VARIABLE

from orchestrator.cli import main
from orchestrator.event_store import EventStore
from orchestrator.verify_cache.modes import TestUnitClass
from orchestrator.verify_cache.registry import registry_db_path
from orchestrator.verify_cache.units import offline_record
from orchestrator.verify_cache.units.dispatch import TestUnitsAccess
from orchestrator.verify_cache.units.offline_record import OfflineRecording, RecordOutcome

pytestmark = pytest.mark.medium


class _Lane:
    """A lane worktree of a main checkout, in which the command is run, and a config beside them whose
    project_root is the lane."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.checkout, self.tree = main_checkout_with_lane(tmp_path)
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(self.tree))
        monkeypatch.chdir(self.tree)
        self.config = tmp_path / 'dark-factory-orchestrator.yaml'
        self.config.write_text(yaml.dump({
            'project_root': str(self.tree), 'verify_cache': {'units_infra': 'auto'},
            'git': {'offline_lane_run_timeout_secs': 1000},
        }))

    def record(self, *words: str) -> Result:
        return CliRunner().invoke(main, ['verify-cache', 'units', 'record', '--config', str(self.config), *words])


@pytest.fixture
def lane(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Lane:
    return _Lane(tmp_path, monkeypatch)


@pytest.mark.parametrize(('environ', 'status'), [
    ({NO_VERDICT_VARIABLE: NO_VERDICT_READ}, NO_VERDICT_EXIT_STATUS), ({}, 0),
], ids=['the lane reads no verdict', 'nobody does'])
def test_a_class_the_configuration_does_not_list_is_no_verdict_and_starts_nothing(lane, monkeypatch, environ, status):
    monkeypatch.delenv(NO_VERDICT_VARIABLE, raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    started = lane.tree / 'started'

    result = lane.record('--class', 'infra', '--', 'touch', str(started))

    assert result.exit_code == status, result.output
    assert 'units_offline_recording does not list infra' in result.output
    assert not started.exists()


def test_from_a_linked_worktree_it_records_into_the_main_checkouts_registry_and_creates_nothing_in_the_worktree(lane):
    before = sorted(path.name for path in lane.tree.iterdir())

    result = lane.record('--class', 'infra', '--', 'true')

    assert str(registry_db_path(lane.checkout)) in result.output
    assert sorted(path.name for path in lane.tree.iterdir()) == before


@pytest.mark.parametrize('words', [
    ('--class', 'infra'), ('--class', 'infra', '--'), ('--class', 'cobol', '--', 'true'), ('--', 'true'),
], ids=['no command', 'nothing after --', 'no such class', 'no class'])
def test_what_it_cannot_do_is_a_usage_error(lane, words):
    assert lane.record(*words).exit_code == 2


def test_everything_after_the_dashes_is_the_projects_command_in_the_tree(lane, monkeypatch):
    asked: list[tuple[OfflineRecording, Path, str]] = []

    async def record(what: OfflineRecording, _config: object, access: TestUnitsAccess, events: EventStore) -> RecordOutcome:
        asked.append((what, access.store.path, events.run_id))
        return RecordOutcome.FAILED

    monkeypatch.setattr(offline_record, 'record_offline', record)
    command = ['python3', 'infra.py', '--class', 'x y', '--config', '--', "it's"]

    result = lane.record('--class', 'infra', '--', *command)

    assert result.exit_code == 1, result.output
    [(what, registry, run_id)] = asked
    assert (what.tree, what.unit_class, shlex.split(what.command)) == (lane.tree, TestUnitClass.INFRA, command)
    assert what.timeout_secs == 1000 * offline_record.TIME_LIMIT_SHARE
    assert registry == registry_db_path(lane.checkout) and run_id.startswith('offline-record-')
    assert what.log_path.is_relative_to(lane.checkout / 'data')


def test_it_may_be_run_below_the_root_of_its_tree(lane, monkeypatch):
    below = lane.tree / 'scripts'
    below.mkdir()
    monkeypatch.chdir(below)

    result = lane.record('--class', 'infra', '--', 'true')

    assert 'units_offline_recording does not list infra' in result.output, result.output


@pytest.mark.parametrize('elsewhere', ['the main checkout', 'no checkout'])
def test_a_configuration_that_names_another_tree_than_it_is_run_in_is_an_error_that_names_both(
    lane, tmp_path, monkeypatch, elsewhere,
):
    cwd = lane.checkout if elsewhere == 'the main checkout' else tmp_path
    monkeypatch.chdir(cwd)
    started = tmp_path / 'started'

    result = lane.record('--class', 'infra', '--', 'touch', str(started))

    assert result.exit_code == 1, result.output
    assert f'project_root is {lane.tree}' in result.output and f'run in {cwd}' in result.output
    assert not started.exists()


def test_a_tree_in_no_checkout_is_an_error_that_names_it(tmp_path, monkeypatch):
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(tmp_path))
    config = tmp_path / 'dark-factory-orchestrator.yaml'
    config.write_text(yaml.dump({'project_root': str(tmp_path)}))

    result = CliRunner().invoke(
        main, ['verify-cache', 'units', 'record', '--config', str(config), '--class', 'infra', '--', 'true'])

    assert result.exit_code == 1 and str(tmp_path) in result.output
