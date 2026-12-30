"""Where OrchestratorConfig.verify_runners comes from, and which names it may carry."""

import json
import math
import re
import textwrap
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.config import (
    OrchestratorConfig,
    VerifyRunnerConfig,
    VerifyRunnersDeclaredTwiceError,
    load_config,
)
from orchestrator.verify_cancel import HEARTBEAT_INTERVAL_SECS, WATCHDOG_HEARTBEAT_TIMEOUT_SECS
from orchestrator.verify_host_roster_file import ROSTER_FILE_ENV, RosterFileError

PROJECT = 'p'

ROSTER = """\
hosts:
  box-a:
    ssh_host: verify-a
    df_checkout_path: /srv/a/dark-factory
    gate_checkouts_path: /srv/a/gates
    projects:
      p:
        git_remote: verify-a-p
        config_path: /srv/a/p-host.yaml
  box-b:
    ssh_host: verify-b
    df_checkout_path: /srv/b/dark-factory
    enabled: false
    projects:
      p:
        git_remote: verify-b-p
  box-c:
    ssh_host: verify-c
    df_checkout_path: /srv/c/dark-factory
    projects:
      q:
        git_remote: verify-c-q
"""

ROSTER_OF_OTHER_PROJECTS = """\
hosts:
  box-c:
    ssh_host: verify-c
    df_checkout_path: /srv/c/dark-factory
    projects:
      q:
        git_remote: verify-c-q
"""

INLINE_EQUIVALENT_OF_ROSTER = [
    {
        'name': 'box-a',
        'ssh_host': 'verify-a',
        'git_remote': 'verify-a-p',
        'config_path': '/srv/a/p-host.yaml',
        'df_checkout_path': '/srv/a/dark-factory',
        'gate_checkouts_path': '/srv/a/gates',
    },
    {
        'name': 'box-b',
        'ssh_host': 'verify-b',
        'git_remote': 'verify-b-p',
        'df_checkout_path': '/srv/b/dark-factory',
        'enabled': False,
    },
]

INLINE_LAPTOP = [
    {
        'name': 'laptop',
        'ssh_host': 'laptop-ssh',
        'git_remote': 'laptop',
        'df_checkout_path': '/home/me/dark-factory',
    },
]


def _runner(
    name: str, *, enabled: bool = True, watchdog_heartbeat_timeout_secs: float | None = None,
) -> VerifyRunnerConfig:
    return VerifyRunnerConfig(
        name=name,
        ssh_host=f'{name}-ssh',
        git_remote=f'{name}-remote',
        df_checkout_path='/df',
        enabled=enabled,
        watchdog_heartbeat_timeout_secs=watchdog_heartbeat_timeout_secs,
    )


class TestRunnerNames:
    def test_two_runners_with_one_name_are_refused(self):
        with pytest.raises(ValidationError, match=r"(?s)must be unique.*'box'"):
            OrchestratorConfig(verify_runners=[_runner('box'), _runner('box', enabled=False)])

    def test_a_runner_named_after_the_local_slot_is_refused(self):
        with pytest.raises(ValidationError, match=r"(?s)none may be 'local'.*'local'"):
            OrchestratorConfig(verify_runners=[_runner('local')])

    def test_assigning_a_duplicate_list_is_refused_and_keeps_the_old_one(self):
        config = OrchestratorConfig(verify_runners=[_runner('box')])
        original = list(config.verify_runners)

        with pytest.raises(ValidationError, match='must be unique'):
            config.verify_runners = [_runner('dup'), _runner('dup')]

        assert config.verify_runners == original


TWO_BEATS = 2 * HEARTBEAT_INTERVAL_SECS


class TestWatchdogHeartbeatTimeout:
    def test_an_unset_leaf_reads_none(self):
        assert _runner('box').watchdog_heartbeat_timeout_secs is None

    @pytest.mark.parametrize(
        'value',
        [TWO_BEATS, WATCHDOG_HEARTBEAT_TIMEOUT_SECS, 600],
        ids=['two-beats', 'derived', 'held'],
    )
    def test_a_window_of_at_least_two_beats_is_accepted_as_a_float(self, value):
        leaf = _runner('box', watchdog_heartbeat_timeout_secs=value).watchdog_heartbeat_timeout_secs

        assert leaf == float(value)
        assert isinstance(leaf, float)

    @pytest.mark.parametrize(
        'value',
        [
            0.0,
            -1.0,
            HEARTBEAT_INTERVAL_SECS,
            math.nextafter(TWO_BEATS, 0),
            float('nan'),
            float('inf'),
        ],
        ids=['zero', 'negative', 'one-beat', 'just-under-two-beats', 'nan', 'inf'],
    )
    def test_a_window_that_would_starve_between_beats_is_refused_naming_the_runner(self, value):
        with pytest.raises(ValidationError) as caught:
            _runner('box-w', watchdog_heartbeat_timeout_secs=value)

        message = str(caught.value)
        assert 'box-w' in message
        assert repr(value) in message


class TestProjectCheckoutPath:
    @pytest.mark.parametrize('bad', ['rel/p', '/', '//'])
    def test_a_relative_or_root_project_checkout_path_is_refused_naming_the_runner(
        self, bad,
    ):
        with pytest.raises(ValidationError) as caught:
            VerifyRunnerConfig(
                name='box-p', ssh_host='s', git_remote='r', df_checkout_path='/df',
                project_checkout_path=bad,
            )

        message = str(caught.value)
        assert 'box-p' in message
        assert 'project_checkout_path' in message
        assert repr(bad) in message


class TestMinFreeDiskGib:
    def test_an_unset_floor_is_zero(self):
        assert _runner('box').min_free_disk_gib == 0

    def test_a_negative_floor_is_refused(self):
        with pytest.raises(ValidationError, match='min_free_disk_gib'):
            VerifyRunnerConfig(
                name='box-d', ssh_host='s', git_remote='r', df_checkout_path='/df',
                min_free_disk_gib=-1,
            )


class TestTaskSlots:
    def test_an_unset_task_slot_count_defers_to_the_global(self):
        assert _runner('box').task_slots is None

    @pytest.mark.parametrize('slots', [0, 2])
    def test_a_non_negative_task_slot_count_is_accepted(self, slots):
        runner = VerifyRunnerConfig(
            name='box', ssh_host='s', git_remote='r', df_checkout_path='/df', task_slots=slots,
        )

        assert runner.task_slots == slots

    def test_a_negative_task_slot_count_is_refused(self):
        with pytest.raises(ValidationError, match='task_slots'):
            VerifyRunnerConfig(
                name='box', ssh_host='s', git_remote='r', df_checkout_path='/df', task_slots=-1,
            )


@pytest.fixture(autouse=True)
def _project_root_named_after_the_roster_project(tmp_path: Path, monkeypatch) -> None:
    project_root = tmp_path / PROJECT
    project_root.mkdir()
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(project_root))


def _write_yaml(tmp_path: Path, name: str, runners: Sequence[Mapping[str, object]] | None = None) -> Path:
    document: dict[str, object] = {}
    if runners is not None:
        document['verify_runners'] = runners
    path = tmp_path / name
    path.write_text(yaml.safe_dump(document))
    return path


def _write_roster(tmp_path: Path, monkeypatch, text: str) -> Path:
    path = tmp_path / 'roster.yaml'
    path.write_text(textwrap.dedent(text))
    monkeypatch.setenv(ROSTER_FILE_ENV, str(path))
    return path


def _point_at_an_absent_roster(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv(ROSTER_FILE_ENV, str(tmp_path / 'absent-roster.yaml'))


def _declare_inline(source: str, tmp_path: Path, monkeypatch, runners: Sequence[Mapping[str, object]]) -> Path:
    """Declare *runners* inline through *source* and return the yaml path to load."""
    if source == 'yaml':
        monkeypatch.delenv('ORCH_VERIFY_RUNNERS', raising=False)
        return _write_yaml(tmp_path, 'inline.yaml', runners)
    monkeypatch.setenv('ORCH_VERIFY_RUNNERS', json.dumps(runners))
    return _write_yaml(tmp_path, 'bare.yaml')


class TestRosterFileIsRead:
    @pytest.mark.parametrize('inline_source', ['yaml', 'env'])
    def test_a_roster_file_yields_the_same_runner_list_as_the_inline_block(
        self, inline_source, tmp_path, monkeypatch,
    ):
        _point_at_an_absent_roster(tmp_path, monkeypatch)
        inline_yaml = _declare_inline(inline_source, tmp_path, monkeypatch, INLINE_EQUIVALENT_OF_ROSTER)
        inline = load_config(inline_yaml).verify_runners

        monkeypatch.setenv('ORCH_VERIFY_RUNNERS', '[]')
        _write_roster(tmp_path, monkeypatch, ROSTER)
        from_roster = load_config(_write_yaml(tmp_path, 'roster-only.yaml')).verify_runners

        assert from_roster == inline
        assert [runner.name for runner in from_roster] == ['box-a', 'box-b']
        assert from_roster[1].gate_paths().root == '/srv/b/dark-factory-gate'

    def test_an_absent_roster_file_changes_nothing(self, tmp_path, monkeypatch):
        _point_at_an_absent_roster(tmp_path, monkeypatch)
        monkeypatch.delenv('ORCH_VERIFY_RUNNERS', raising=False)

        config = load_config(_write_yaml(tmp_path, 'inline.yaml', INLINE_LAPTOP))

        assert config.verify_runners == [VerifyRunnerConfig.model_validate(runner) for runner in INLINE_LAPTOP]

    def test_a_roster_naming_only_other_projects_changes_nothing(self, tmp_path, monkeypatch):
        _write_roster(tmp_path, monkeypatch, ROSTER_OF_OTHER_PROJECTS)
        monkeypatch.delenv('ORCH_VERIFY_RUNNERS', raising=False)

        config = load_config(_write_yaml(tmp_path, 'inline.yaml', INLINE_LAPTOP))

        assert config.verify_runners == [VerifyRunnerConfig.model_validate(runner) for runner in INLINE_LAPTOP]

    def test_a_roster_that_cannot_be_located_fails_the_load(self, tmp_path, monkeypatch):
        for name in (ROSTER_FILE_ENV, 'XDG_CONFIG_HOME', 'HOME'):
            monkeypatch.delenv(name, raising=False)

        with pytest.raises(RosterFileError, match='cannot locate the verify-host roster'):
            load_config(_write_yaml(tmp_path, 'bare.yaml'))

    def test_an_empty_environment_list_lets_the_roster_supply_the_runners(self, tmp_path, monkeypatch):
        monkeypatch.setenv('ORCH_VERIFY_RUNNERS', '[]')
        _write_roster(tmp_path, monkeypatch, ROSTER)

        config = load_config(_write_yaml(tmp_path, 'shadowed-inline.yaml', INLINE_LAPTOP))

        assert config.verify_runners == [
            VerifyRunnerConfig.model_validate(runner) for runner in INLINE_EQUIVALENT_OF_ROSTER
        ]

    def test_a_roster_hosts_watchdog_window_reaches_its_runner(self, tmp_path, monkeypatch):
        monkeypatch.setenv('ORCH_VERIFY_RUNNERS', '[]')
        _write_roster(tmp_path, monkeypatch, _roster_with_one_host('box-w', watchdog_heartbeat_timeout_secs=600))

        (runner,) = load_config(_write_yaml(tmp_path, 'roster-only.yaml')).verify_runners

        assert runner.watchdog_heartbeat_timeout_secs == 600.0

    def test_a_roster_projects_disk_floor_reaches_its_runner(self, tmp_path, monkeypatch):
        monkeypatch.setenv('ORCH_VERIFY_RUNNERS', '[]')
        _write_roster(tmp_path, monkeypatch, _roster_with_one_host(
            'box-d', project_keys={'min_free_disk_gib': 66},
        ))

        (runner,) = load_config(_write_yaml(tmp_path, 'roster-only.yaml')).verify_runners

        assert runner.min_free_disk_gib == 66

    def test_a_roster_projects_task_slots_reach_its_runner(self, tmp_path, monkeypatch):
        monkeypatch.setenv('ORCH_VERIFY_RUNNERS', '[]')
        _write_roster(tmp_path, monkeypatch, _roster_with_one_host(
            'box-t', project_keys={'task_slots': 2},
        ))

        (runner,) = load_config(_write_yaml(tmp_path, 'roster-only.yaml')).verify_runners

        assert runner.task_slots == 2

    def test_a_roster_projects_host_project_root_is_its_runners_checkout(self, tmp_path, monkeypatch):
        monkeypatch.setenv('ORCH_VERIFY_RUNNERS', '[]')
        _write_roster(tmp_path, monkeypatch, _roster_with_one_host(
            'box-c', project_keys={'host_config': {'project_root': '/srv/x/p'}},
        ))

        (runner,) = load_config(_write_yaml(tmp_path, 'roster-only.yaml')).verify_runners

        assert runner.project_checkout_path == '/srv/x/p'

    def test_a_relative_host_project_root_fails_the_load_naming_file_and_runner(self, tmp_path, monkeypatch):
        monkeypatch.setenv('ORCH_VERIFY_RUNNERS', '[]')
        roster_path = _write_roster(tmp_path, monkeypatch, _roster_with_one_host(
            'box-rel-p', project_keys={'host_config': {'project_root': 'src/p'}},
        ))

        with pytest.raises(RosterFileError) as caught:
            load_config(_write_yaml(tmp_path, 'roster-only.yaml'))

        assert str(roster_path) in str(caught.value)
        assert 'box-rel-p' in str(caught.value)

    @pytest.mark.parametrize(
        'roster_text',
        [
            pytest.param('hosts: [unterminated\n', id='yaml-syntax-error'),
            pytest.param(
                """\
                hosts:
                  box-a:
                    ssh_host: verify-a
                    df_checkout_path: /srv/a/dark-factory
                    bogus_key: 1
                    projects:
                      p:
                        git_remote: verify-a-p
                """,
                id='unknown-host-key',
            ),
            pytest.param('', id='empty-document'),
        ],
    )
    def test_a_roster_file_that_fails_to_parse_fails_the_load(self, roster_text, tmp_path, monkeypatch):
        roster_path = _write_roster(tmp_path, monkeypatch, roster_text)

        with pytest.raises(RosterFileError, match=re.escape(str(roster_path))):
            load_config(_write_yaml(tmp_path, 'bare.yaml'))


def _roster_with_one_host(
    name: str,
    *,
    df_checkout_path: str = '/srv/x/dark-factory',
    enabled: bool = True,
    project_keys: dict[str, object] | None = None,
    **host_keys: object,
) -> str:
    return yaml.safe_dump({
        'hosts': {
            name: {
                'ssh_host': f'{name}-ssh',
                'df_checkout_path': df_checkout_path,
                'enabled': enabled,
                **host_keys,
                'projects': {PROJECT: {'git_remote': f'{name}-p', **(project_keys or {})}},
            },
        },
    })


class TestOneHome:
    @pytest.mark.parametrize('inline_source', ['yaml', 'env'])
    def test_inline_runners_and_a_roster_entry_fail_the_load(self, inline_source, tmp_path, monkeypatch):
        yaml_path = _declare_inline(inline_source, tmp_path, monkeypatch, INLINE_LAPTOP)
        roster_path = _write_roster(tmp_path, monkeypatch, ROSTER)

        with pytest.raises(VerifyRunnersDeclaredTwiceError) as caught:
            load_config(yaml_path)

        message = str(caught.value)
        for expected in (str(yaml_path), 'ORCH_VERIFY_RUNNERS', str(roster_path), repr(PROJECT),
                         'laptop', 'box-a', 'box-b'):
            assert expected in message

    def test_a_disabled_roster_host_still_counts_as_an_entry(self, tmp_path, monkeypatch):
        yaml_path = _declare_inline('yaml', tmp_path, monkeypatch, INLINE_LAPTOP)
        _write_roster(tmp_path, monkeypatch, _roster_with_one_host('box-off', enabled=False))

        with pytest.raises(VerifyRunnersDeclaredTwiceError):
            load_config(yaml_path)

    @pytest.mark.parametrize(
        'roster_text',
        [
            pytest.param(_roster_with_one_host('box-rel', df_checkout_path='srv/df'), id='relative-checkout-path'),
            pytest.param(_roster_with_one_host('local'), id='local-slot-name'),
            pytest.param(
                _roster_with_one_host('box-starved', watchdog_heartbeat_timeout_secs=5),
                id='below-floor-watchdog-window',
            ),
        ],
    )
    def test_a_roster_runner_that_breaks_the_runner_rules_names_the_roster_file(
        self, roster_text, tmp_path, monkeypatch,
    ):
        roster_path = _write_roster(tmp_path, monkeypatch, roster_text)
        host_name = next(iter(yaml.safe_load(roster_text)['hosts']))

        with pytest.raises(RosterFileError) as caught:
            load_config(_write_yaml(tmp_path, 'bare.yaml'))

        assert str(roster_path) in str(caught.value)
        assert host_name in str(caught.value)
