"""``orchestrator agent-host check`` over a host that is this machine (orchestrator/agent_host_cli.py)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from _agent_host_scene import HOST_NAME, PROJECT_ID, AgentHostScene, build_agent_host_scene
from click.testing import CliRunner, Result
from df_pytest_child_env import workspace_child_env

from orchestrator.agent_host_readiness import Requirement
from orchestrator.cli import main

pytestmark = pytest.mark.medium


class _Operator:
    """The scene, and an orchestrator config per project the operator might name."""

    def __init__(self, scene: AgentHostScene, monkeypatch: pytest.MonkeyPatch) -> None:
        self.scene = scene
        for name, value in scene.environ.items():
            monkeypatch.setenv(name, value)
        # The suite pins it for every test, and it outranks the config file's own project_root.
        monkeypatch.delenv('ORCH_PROJECT_ROOT', raising=False)
        monkeypatch.setattr('orchestrator.deployed_sha.resolve_code_checkout', lambda: scene.factory)

    def config(self, project: str) -> Path:
        project_root = self.scene.root / 'projects' / project
        project_root.mkdir(parents=True, exist_ok=True)
        path = self.scene.root / f'{project}.yaml'
        path.write_text(yaml.safe_dump({'project_root': str(project_root)}))
        return path

    def check(self, *options: str, host: str = HOST_NAME, project: str = PROJECT_ID) -> Result:
        return CliRunner().invoke(
            main, ['agent-host', 'check', '--host', host, '--config', str(self.config(project)), *options],
        )


@pytest.fixture
def operator(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Operator:
    return _Operator(build_agent_host_scene(tmp_path, monkeypatch), monkeypatch)


def _rows(output: str) -> list[str]:
    return [words[1] for line in output.splitlines() if (words := line.split())[:1] in (['ok'], ['UNMET'])]


def test_a_ready_host_exits_0_with_a_row_per_requirement(operator: _Operator):
    result = operator.check()

    assert result.exit_code == 0, result.output
    assert _rows(result.stdout) == [str(requirement) for requirement in Requirement]
    assert 'READY' in result.stdout


def test_json_is_the_report_as_one_document(operator: _Operator):
    result = operator.check('--json')

    report = json.loads(result.stdout)
    assert result.exit_code == 0
    assert report['ready'] is True
    assert (report['host'], report['project']) == (HOST_NAME, PROJECT_ID)
    assert len(report['deployed']['sha']) == 40
    assert [row['requirement'] for row in report['requirements']] == [str(r) for r in Requirement]


def test_an_unmet_requirement_exits_1_and_is_named(operator: _Operator):
    (operator.scene.sysbin / 'sometool').unlink()

    result = operator.check()

    assert result.exit_code == 1
    [unmet] = [line for line in result.stdout.splitlines() if line.startswith('UNMET')]
    assert 'toolchain' in unmet and 'sometool' in unmet


def test_a_disabled_grant_can_be_checked_and_is_shown_disabled(operator: _Operator):
    operator.scene.grant_fields['enabled'] = False
    operator.scene.write_roster()

    result = operator.check()

    assert result.exit_code == 0
    assert 'grant: disabled' in result.stdout


def test_the_config_chooses_the_project(operator: _Operator):
    result = operator.check(project='other_project')

    assert result.exit_code == 2
    assert "grants project 'other_project' nothing" in result.stderr
    assert operator.scene.ssh_calls() == []


def test_an_unknown_host_is_refused_before_contact(operator: _Operator):
    result = operator.check(host='nobox')

    assert result.exit_code == 2
    assert "no agent host 'nobox'" in result.stderr
    assert operator.scene.ssh_calls() == []


def test_a_verify_host_is_refused_before_contact(operator: _Operator):
    Path(operator.scene.environ['ORCH_VERIFY_HOSTS_FILE']).write_text(yaml.safe_dump({'hosts': {'gatebox': {
        'ssh_host': 'gatebox', 'df_checkout_path': '/srv/df',
        'projects': {PROJECT_ID: {'git_remote': 'gatebox', 'trust': 'trusted'}},
    }}}))

    result = operator.check(host='gatebox')

    assert result.exit_code == 2
    assert 'verify host' in result.stderr
    assert operator.scene.ssh_calls() == []


def test_a_malformed_roster_is_refused_before_contact(operator: _Operator):
    operator.scene.roster.write_text('hosts: {}\nhosts: {}\n')

    result = operator.check()

    assert result.exit_code == 2
    assert 'duplicate key' in result.stderr
    assert operator.scene.ssh_calls() == []


def test_without_a_readable_factory_checkout_nothing_is_deployed(
    operator: _Operator, monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr('orchestrator.deployed_sha.resolve_code_checkout', lambda: None)

    result = operator.check()

    assert result.exit_code == 2
    assert 'commit' in result.stderr
    assert operator.scene.ssh_calls() == []


def test_the_group_lists_check():
    result = CliRunner().invoke(main, ['agent-host', '--help'])
    assert result.exit_code == 0
    assert 'check' in result.stdout


def test_the_cli_does_not_load_the_bootstrap_until_it_is_asked():
    loaded = subprocess.run(
        [sys.executable, '-c', 'import sys, orchestrator.cli; print("orchestrator.agent_bootstrap" in sys.modules)'],
        env=workspace_child_env(), capture_output=True, text=True, check=True, timeout=120,
    ).stdout
    assert loaded.strip() == 'False'
