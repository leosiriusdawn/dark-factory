"""The private roster of machines trusted to run agents (orchestrator/agent_hosts.py)."""

from __future__ import annotations

import copy
import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml

from orchestrator.agent_hosts import (
    AgentHosts,
    AgentHostsError,
    agent_hosts_path,
    load_agent_hosts,
    reread_agent_hosts,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_HOST_KEY = 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBox'
_SENTINEL = 'sentinel-value'
_EVERY_TRUST = {'source': True, 'prompts': True, 'provider_credential': True, 'task_operations': True}


def _grant(git_target: str = '/srv/agent/dark-factory.git', **overrides: Any) -> dict[str, Any]:
    return {
        'git_target': git_target, 'roles': ['reviewer_comprehensive'], 'slots': 2, **overrides,
    }


def _host(**overrides: Any) -> dict[str, Any]:
    return {
        'ssh_host': 'box-alias',
        'host_key': _HOST_KEY,
        'machine_id': '0123456789abcdef' * 2,
        'principal': 'agent',
        'worker_root': '/srv/agent/work',
        'gate_root': '/srv/agent/gate',
        'min_free_disk_gib': 20,
        'approved_files': '/home/operator/approved',
        'projects': {'dark_factory': _grant()},
        **overrides,
    }


class _Operator:
    """An operator's config directory, and the environment naming it."""

    def __init__(self, root: Path) -> None:
        self.agent_file = root / 'agent-hosts.yaml'
        self.verify_file = root / 'verify-hosts.yaml'
        self.env: Mapping[str, str] = {
            'HOME': str(root / 'home'),
            'ORCH_AGENT_HOSTS_FILE': str(self.agent_file),
            'ORCH_VERIFY_HOSTS_FILE': str(self.verify_file),
        }

    def write(self, **hosts: dict[str, Any]) -> None:
        self.agent_file.write_text(yaml.safe_dump({'hosts': hosts}))

    def load(self) -> AgentHosts:
        return load_agent_hosts(self.env)

    def refusal(self) -> str:
        with pytest.raises(AgentHostsError) as excinfo:
            self.load()
        return str(excinfo.value)


@pytest.fixture
def operator(tmp_path: Path) -> _Operator:
    return _Operator(tmp_path)


# ---------------------------------------------------------------------------
# where the file is, and what its absence means
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(('env', 'path'), [
    ({'ORCH_AGENT_HOSTS_FILE': '/x/mine.yaml', 'XDG_CONFIG_HOME': '/xdg', 'HOME': '/h'}, '/x/mine.yaml'),
    ({'XDG_CONFIG_HOME': '/xdg', 'HOME': '/h'}, '/xdg/orchestrator/agent-hosts.yaml'),
    ({'HOME': '/h'}, '/h/.config/orchestrator/agent-hosts.yaml'),
])
def test_the_file_is_the_named_one_else_the_operators_config_dirs(env: dict[str, str], path: str):
    assert agent_hosts_path(env) == Path(path)


def test_an_environment_locating_no_file_is_refused():
    with pytest.raises(AgentHostsError, match='ORCH_AGENT_HOSTS_FILE'):
        agent_hosts_path({})


def test_no_default_file_is_no_agent_hosts(tmp_path: Path):
    verify = tmp_path / 'verify-hosts.yaml'
    verify.write_text('not a roster')

    hosts = load_agent_hosts({'HOME': str(tmp_path), 'ORCH_VERIFY_HOSTS_FILE': str(verify)})

    assert dict(hosts.hosts) == {}


def test_a_named_file_that_is_absent_is_refused(operator: _Operator):
    assert str(operator.agent_file) in operator.refusal()


@pytest.mark.skipif(os.geteuid() == 0, reason='root reads any file')
def test_a_named_file_that_cannot_be_read_is_refused(operator: _Operator):
    operator.write(box=_host())
    operator.agent_file.chmod(0)
    assert str(operator.agent_file) in operator.refusal()


# ---------------------------------------------------------------------------
# a valid roster
# ---------------------------------------------------------------------------


def test_a_host_serving_two_projects_gives_each_its_own_grant(operator: _Operator):
    operator.write(box=_host(projects={
        'dark_factory': _grant(enabled=True, trust=_EVERY_TRUST, required_tools=['git', 'uv']),
        'reify': _grant('/srv/agent/reify.git', slots=1),
    }))

    hosts = operator.load()
    target = hosts.target('box', 'dark_factory')

    assert (target.name, target.project_id) == ('box', 'dark_factory')
    assert target.host is hosts.hosts['box']
    assert target.grant.roles == {'reviewer_comprehensive'}
    assert (target.grant.slots, target.grant.enabled) == (2, True)
    assert target.grant.required_tools == ('git', 'uv')
    assert hosts.target('box', 'reify').grant.slots == 1


@pytest.mark.parametrize('field_name', ['name', 'project_id', 'host', 'grant'])
def test_a_target_is_frozen(operator: _Operator, field_name: str):
    operator.write(box=_host())
    target = operator.load().target('box', 'dark_factory')

    with pytest.raises(AttributeError):
        setattr(target, field_name, None)


def test_an_omitted_permission_is_withheld(operator: _Operator):
    operator.write(box=_host())

    grant = operator.load().target('box', 'dark_factory').grant

    assert grant.enabled is False
    assert grant.missing_trust == ('source', 'prompts', 'provider_credential')
    assert not any(grant.trust.model_dump().values())


def test_the_gate_source_is_inside_the_gate_root(operator: _Operator):
    operator.write(box=_host())
    assert operator.load().hosts['box'].gate_source.startswith('/srv/agent/gate/')


# ---------------------------------------------------------------------------
# refusals
# ---------------------------------------------------------------------------


def _edited(edit: Callable[[dict[str, Any]], object]) -> dict[str, Any]:
    host = copy.deepcopy(_host())
    edit(host)
    return host


def _set(field: str, value: object) -> Callable[[dict[str, Any]], object]:
    return lambda host: host.__setitem__(field, value)


def _set_grant(field: str, value: object) -> Callable[[dict[str, Any]], object]:
    return lambda host: host['projects']['dark_factory'].__setitem__(field, value)


def _edit_all(*edits: Callable[[dict[str, Any]], object]) -> Callable[[dict[str, Any]], object]:
    return lambda host: [edit(host) for edit in edits]


@pytest.mark.parametrize(('edit', 'named'), [
    (_set('surprise', _SENTINEL), 'hosts.box.surprise'),
    (_set_grant('surprise', _SENTINEL), 'hosts.box.projects.dark_factory.surprise'),
    (_set_grant('trust', {'surprise': _SENTINEL}), 'hosts.box.projects.dark_factory.trust.surprise'),
    (_set_grant('trust', {'source': 'yes'}), 'hosts.box.projects.dark_factory.trust.source'),
    (_set_grant('enabled', 'yes'), 'hosts.box.projects.dark_factory.enabled'),
    (_set_grant('roles', [_SENTINEL]), 'hosts.box.projects.dark_factory.roles'),
    (_set_grant('roles', []), 'hosts.box.projects.dark_factory.roles'),
    (_set_grant('slots', 0), 'hosts.box.projects.dark_factory.slots'),
    (_set_grant('slots', -1), 'hosts.box.projects.dark_factory.slots'),
    (_set_grant('slots', True), 'hosts.box.projects.dark_factory.slots'),
    (_set_grant('slots', '2'), 'hosts.box.projects.dark_factory.slots'),
    (_set_grant('required_tools', [f'/usr/bin/{_SENTINEL}']), 'hosts.box.projects.dark_factory.required_tools'),
    (_set_grant('required_tools', [f'--{_SENTINEL}']), 'hosts.box.projects.dark_factory.required_tools'),
    (_set('min_free_disk_gib', 0), 'hosts.box.min_free_disk_gib'),
    (_set('ssh_host', f'-{_SENTINEL}'), 'hosts.box.ssh_host'),
    (_set('ssh_host', f'root@{_SENTINEL}'), 'hosts.box.ssh_host'),
    (_set('host_key', _SENTINEL), 'hosts.box.host_key'),
    (_set('host_key', f'{_HOST_KEY} {_SENTINEL}'), 'hosts.box.host_key'),
    (_set('host_key', f'{_HOST_KEY}\n'), 'hosts.box.host_key'),
    (_set('machine_id', _SENTINEL), 'hosts.box.machine_id'),
    (_set('principal', 'root'), 'hosts.box.principal'),
    (_set('principal', f'{_SENTINEL} x'), 'hosts.box.principal'),
    (_set('worker_root', _SENTINEL), 'hosts.box.worker_root'),
    (_set('worker_root', '/'), 'hosts.box.worker_root'),
    (_set('gate_root', f'/srv/../{_SENTINEL}'), 'hosts.box.gate_root'),
    (_set('approved_files', f'/home//{_SENTINEL}'), 'hosts.box.approved_files'),
    (_set_grant('git_target', f'/srv/{_SENTINEL}/'), 'hosts.box.projects.dark_factory.git_target'),
    (_set('worker_root', '/srv/agent/gate'), 'worker_root and gate_root'),
    (_set('worker_root', '/srv/agent/gate/work'), 'worker_root and gate_root'),
    (_set('gate_root', '/srv/agent/work/gate'), 'worker_root and gate_root'),
    (_set_grant('git_target', '/srv/agent/gate/df.git'), 'projects.dark_factory.git_target and gate_root'),
    (_set_grant('git_target', '/srv/agent/work'), 'projects.dark_factory.git_target and worker_root'),
    (_set_grant('git_target', '/srv/agent/work/df.git'), 'projects.dark_factory.git_target and worker_root'),
    (_edit_all(_set('gate_root', '/srv/gate'), _set_grant('git_target', '/srv/agent')),
     'projects.dark_factory.git_target and worker_root'),
    (_set('projects', {'dark_factory': _grant(), 'reify': _grant()}), 'git_target'),
    (_set('projects', {'dark-factory': _grant()}), 'hosts.box.projects.dark-factory'),
    (_set('projects', {}), 'hosts.box.projects'),
])
def test_a_bad_field_is_refused_by_its_path_and_never_quoted(operator: _Operator, edit, named: str):
    operator.write(box=_edited(edit))

    refusal = operator.refusal()

    assert str(operator.agent_file) in refusal
    assert named in refusal
    assert _SENTINEL not in refusal


def test_a_host_name_must_be_usable_as_an_ssh_word(operator: _Operator):
    operator.write(**{'two words': _host()})
    assert 'hosts.two words' in operator.refusal()


def test_a_repeated_key_is_refused(operator: _Operator):
    operator.write(box=_host())
    with operator.agent_file.open('a') as roster:
        roster.write(f'hosts: {_SENTINEL}\n')

    refusal = operator.refusal()

    assert "duplicate key 'hosts'" in refusal
    assert _SENTINEL not in refusal


@pytest.mark.parametrize(('shared', 'named'), [
    ({'machine_id': 'f' * 32}, 'ssh_host'),
    ({'ssh_host': 'other-alias'}, 'machine_id and principal'),
])
def test_two_names_for_one_login_are_refused(operator: _Operator, shared: dict[str, Any], named: str):
    operator.write(box=_host(), twin=_host(**shared))

    refusal = operator.refusal()

    assert named in refusal
    assert 'box' in refusal and 'twin' in refusal


def test_one_machine_may_hold_two_principals(operator: _Operator):
    operator.write(box=_host(), twin=_host(ssh_host='other-alias', principal='agent2'))
    assert set(operator.load().hosts) == {'box', 'twin'}


# ---------------------------------------------------------------------------
# trust
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('withheld', ['source', 'prompts', 'provider_credential'])
def test_enabling_a_grant_without_its_trust_is_refused(operator: _Operator, withheld: str):
    trust = {**_EVERY_TRUST, withheld: False}
    operator.write(box=_host(projects={'dark_factory': _grant(enabled=True, trust=trust)}))

    refusal = operator.refusal()

    assert 'hosts.box.projects.dark_factory' in refusal
    assert f'trust.{withheld}' in refusal


@pytest.mark.parametrize(('role', 'accepted'), [('reviewer_comprehensive', True), ('implementer', False)])
def test_only_a_role_using_shared_tools_needs_trust_in_task_operations(
    operator: _Operator, role: str, accepted: bool,
):
    trust = {**_EVERY_TRUST, 'task_operations': False}
    operator.write(box=_host(projects={'dark_factory': _grant(roles=[role], enabled=True, trust=trust)}))

    if accepted:
        assert operator.load().target('box', 'dark_factory').grant.missing_trust == ()
    else:
        assert 'trust.task_operations' in operator.refusal()


def test_a_host_whose_grants_give_no_trust_is_trusted_by_no_project(operator: _Operator):
    operator.write(box=_host())
    assert operator.load().hosts['box'].trusted_projects == ()


@pytest.mark.parametrize('enabled', [True, False])
def test_only_a_project_giving_every_item_its_roles_need_trusts_the_host(operator: _Operator, enabled: bool):
    operator.write(box=_host(projects={
        'dark_factory': _grant(enabled=enabled, trust=_EVERY_TRUST),
        'reify': _grant('/srv/agent/reify.git'),
    }))
    assert operator.load().hosts['box'].trusted_projects == ('dark_factory',)


@pytest.mark.parametrize('withheld', ['source', 'prompts', 'provider_credential'])
def test_a_project_withholding_one_needed_item_does_not_trust_the_host(operator: _Operator, withheld: str):
    operator.write(box=_host(projects={'dark_factory': _grant(trust={**_EVERY_TRUST, withheld: False})}))
    assert operator.load().hosts['box'].trusted_projects == ()


# ---------------------------------------------------------------------------
# verification hosts are another matter
# ---------------------------------------------------------------------------


def _verify_roster(name: str, ssh_host: str) -> str:
    return yaml.safe_dump({'hosts': {name: {
        'ssh_host': ssh_host, 'df_checkout_path': '/srv/df', 'enabled': True,
        'projects': {'dark_factory': {'git_remote': ssh_host, 'trust': 'trusted'}},
    }}})


def test_an_agent_host_may_not_be_a_verify_hosts_login(operator: _Operator):
    operator.write(box=_host())
    operator.verify_file.write_text(_verify_roster('gatebox', 'box-alias'))

    refusal = operator.refusal()

    assert 'box' in refusal and 'gatebox' in refusal
    assert 'ssh_host' in refusal


def test_a_trusted_verify_host_holds_no_agent_grant(operator: _Operator):
    operator.write(box=_host())
    operator.verify_file.write_text(_verify_roster('gatebox', 'gatebox'))

    with pytest.raises(AgentHostsError, match="'gatebox' is a verify host") as excinfo:
        operator.load().target('gatebox', 'dark_factory')

    assert 'no agent grant' in str(excinfo.value)


def test_a_verify_roster_that_cannot_be_read_leaves_the_separation_unproven(operator: _Operator):
    operator.write(box=_host())
    operator.verify_file.write_text('- not a roster')
    assert str(operator.verify_file) in operator.refusal()


def test_an_unknown_host_and_an_ungranted_project_are_refused(operator: _Operator):
    operator.write(box=_host())
    hosts = operator.load()

    with pytest.raises(AgentHostsError, match="no agent host 'nobox'"):
        hosts.target('nobox', 'dark_factory')
    with pytest.raises(AgentHostsError, match="'box' grants project 'reify' nothing"):
        hosts.target('box', 'reify')


def test_the_tracked_example_grants_nothing(tmp_path: Path):
    example = _REPO_ROOT / 'config/agent-hosts.example.yaml'
    hosts = load_agent_hosts({
        'ORCH_AGENT_HOSTS_FILE': str(example), 'ORCH_VERIFY_HOSTS_FILE': str(tmp_path / 'absent.yaml'),
    }).hosts

    assert hosts
    for name, host in hosts.items():
        assert name.startswith('example-') and host.ssh_host.startswith('example-')
        assert set(host.machine_id) == {'0'}
        for grant in host.projects.values():
            assert not grant.enabled
            assert not any(grant.trust.model_dump().values())


# ---------------------------------------------------------------------------
# reading the file again
# ---------------------------------------------------------------------------


def test_rereading_an_edited_file_yields_the_new_roster(operator: _Operator):
    operator.write(box=_host())
    active = operator.load()
    operator.write(box=_host(projects={'dark_factory': _grant(slots=5)}))

    reread = reread_agent_hosts(active, operator.env)

    assert reread.refusal is None
    assert reread.hosts.target('box', 'dark_factory').grant.slots == 5


@pytest.mark.parametrize('text', [
    'hosts: {}\nhosts: {}\n',
    yaml.safe_dump({'hosts': {'box': _host(projects={'dark_factory': _grant(roles=['nobody'])})}}),
    'hosts: [\n',
])
def test_rereading_an_invalid_file_keeps_the_active_roster(operator: _Operator, text: str):
    operator.write(box=_host())
    active = operator.load()
    operator.agent_file.write_text(text)

    reread = reread_agent_hosts(active, operator.env)

    assert reread.hosts is active
    assert reread.refusal is not None and str(operator.agent_file) in reread.refusal


def test_rereading_a_named_file_that_has_gone_keeps_the_active_roster(operator: _Operator):
    operator.write(box=_host())
    active = operator.load()
    operator.agent_file.unlink()

    reread = reread_agent_hosts(active, operator.env)

    assert reread.hosts is active
    assert reread.refusal is not None and str(operator.agent_file) in reread.refusal


def test_removing_the_default_file_withdraws_every_grant(operator: _Operator, tmp_path: Path):
    operator.write(box=_host())

    reread = reread_agent_hosts(operator.load(), {'HOME': str(tmp_path / 'home')})

    assert dict(reread.hosts.hosts) == {}
    assert reread.refusal is None
