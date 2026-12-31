"""Which machines this operator trusts to run agents, and with what.

The roster is a private file naming each machine by its pinned ssh host key,
machine id and login, and granting each project what it may do there.  Nothing
is granted by omission, by reaching a host over ssh, or by the verify roster:
a verify host's login never holds a credential, so an agent host may not share
one (plans/remote-agent-workers-prd.md §2).

Refusals name the file and the field, never the value found there.
"""

import posixpath
import re
from collections.abc import Mapping
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path
from typing import Annotated

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)
from shared.project_id import normalize_project_id

from orchestrator.agents.roles import ROLES
from orchestrator.operator_config_home import operator_config_dir
from orchestrator.roster_document import RosterDocumentError, read_roster_document, validation_text
from orchestrator.verify_host_roster_file import RosterFileError, load_roster, roster_file_path

AGENT_HOSTS_FILE_ENV = 'ORCH_AGENT_HOSTS_FILE'

_CONTROL_CHARACTER = re.compile(r'[\x00-\x1f\x7f]')


class AgentHostsError(ValueError):
    """The agent-host roster cannot be used, or grants nothing to what was asked for."""


def _plain_absolute_path(path: str) -> str:
    if (
        not path.startswith('/') or path.startswith('//') or path == '/'
        or '..' in path.split('/') or posixpath.normpath(path) != path
        or _CONTROL_CHARACTER.search(path)
    ):
        raise ValueError("must be an absolute path below /, without '..', '//' or a trailing '/'")
    return path


def _known_role(role: str) -> str:
    if role not in ROLES:
        raise ValueError(f'unknown role; the roles are {sorted(ROLES)}')
    return role


def _canonical_project_id(project_id: str) -> str:
    if normalize_project_id(project_id) != project_id:
        raise ValueError(f'not a canonical project id, which would be {normalize_project_id(project_id)!r}')
    return project_id


# A host's name and its ssh alias are each one word of an ssh option or command line.
_SshWord = Annotated[str, StringConstraints(pattern=r'^[A-Za-z0-9_][A-Za-z0-9._-]*$')]
_HostKey = Annotated[str, StringConstraints(
    pattern=r'^(ssh-ed25519|ssh-rsa|ecdsa-sha2-nistp(256|384|521)) [A-Za-z0-9+/]+={0,2}$',
)]
_MachineId = Annotated[str, StringConstraints(pattern=r'^[0-9a-f]{32}$')]
_LoginName = Annotated[str, StringConstraints(pattern=r'^[a-z_][a-z0-9_-]{0,31}$')]
_AbsolutePath = Annotated[str, AfterValidator(_plain_absolute_path)]
_ToolName = Annotated[str, StringConstraints(pattern=r'^[A-Za-z0-9_][A-Za-z0-9._+-]*$')]
_ProjectId = Annotated[str, StringConstraints(min_length=1), AfterValidator(_canonical_project_id)]


def _overlap(one: str, other: str) -> bool:
    """Whether one path is the other or lies inside it."""
    return posixpath.commonpath([one, other]) in (one, other)


class _Closed(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid', strict=True, hide_input_in_errors=True)


class Trust(_Closed):
    """What the operator has explicitly agreed one project may expose to one machine."""

    source: bool = False
    prompts: bool = False
    provider_credential: bool = False
    task_operations: bool = False


class ProjectGrant(_Closed):
    """What one project may do on one machine; ``git_target`` is its bare repository there."""

    git_target: _AbsolutePath
    roles: Annotated[frozenset[Annotated[str, AfterValidator(_known_role)]], Field(strict=False, min_length=1)]
    slots: int = Field(ge=1)
    trust: Trust = Trust()
    enabled: bool = False
    required_tools: Annotated[tuple[_ToolName, ...], Field(strict=False)] = ()

    @property
    def missing_trust(self) -> tuple[str, ...]:
        """The ``trust`` items this grant's roles need and the operator has not given."""
        needed = ['source', 'prompts', 'provider_credential']
        if any('orchestrator' in ROLES[role].mcp_families for role in self.roles):
            needed.append('task_operations')
        return tuple(item for item in needed if not getattr(self.trust, item))

    @model_validator(mode='after')
    def _is_trusted_when_enabled(self) -> 'ProjectGrant':
        if self.enabled and self.missing_trust:
            raise ValueError(f'enabled needs {", ".join(f"trust.{item}" for item in self.missing_trust)}')
        return self


class AgentHost(_Closed):
    """One machine and the login agents run as there; its paths are the machine's own.

    ``approved_files`` is the workstation directory holding the hooks and
    instruction files the login must carry.
    """

    ssh_host: _SshWord
    host_key: _HostKey
    machine_id: _MachineId
    principal: _LoginName
    worker_root: _AbsolutePath
    gate_root: _AbsolutePath
    min_free_disk_gib: int = Field(ge=1)
    approved_files: _AbsolutePath
    projects: Annotated[dict[_ProjectId, ProjectGrant], Field(min_length=1)]

    @property
    def gate_source(self) -> str:
        """The bare factory repository on the host that gate checkouts are cloned from."""
        return posixpath.join(self.gate_root, '.source.git')

    @property
    def trusted_projects(self) -> tuple[str, ...]:
        """The projects trusting this machine with all their roles need; with none, it is sent nothing."""
        return tuple(project_id for project_id, grant in self.projects.items() if not grant.missing_trust)

    @field_validator('principal')
    @classmethod
    def _is_not_root(cls, principal: str) -> str:
        if principal == 'root':
            raise ValueError('agents never run as root')
        return principal

    @model_validator(mode='after')
    def _keeps_its_directories_apart(self) -> 'AgentHost':
        if _overlap(self.worker_root, self.gate_root):
            raise ValueError('worker_root and gate_root must be separate directories')
        for project_id, grant in self.projects.items():
            for name, directory in (('worker_root', self.worker_root), ('gate_root', self.gate_root)):
                if _overlap(grant.git_target, directory):
                    raise ValueError(f'projects.{project_id}.git_target and {name} must be separate directories')
        for (one, first), (other, second) in combinations(self.projects.items(), 2):
            if first.git_target == second.git_target:
                raise ValueError(f'projects {one} and {other} share a git_target')
        return self


class _Document(_Closed):
    hosts: dict[_SshWord, AgentHost]

    @model_validator(mode='after')
    def _names_each_login_once(self) -> '_Document':
        for (one, first), (other, second) in combinations(self.hosts.items(), 2):
            if first.ssh_host == second.ssh_host:
                raise ValueError(f'hosts {one} and {other} have the same ssh_host')
            if (first.machine_id, first.principal) == (second.machine_id, second.principal):
                raise ValueError(f'hosts {one} and {other} have the same machine_id and principal')
        return self


@dataclass(frozen=True)
class AgentHostTarget:
    """One project's grant on one machine: everything a check or an attempt there may use."""

    name: str
    host: AgentHost
    project_id: str
    grant: ProjectGrant


@dataclass(frozen=True)
class AgentHosts:
    """The roster read from ``source``; ``verify_hosts`` names the machines that only verify."""

    source: Path
    hosts: Mapping[str, AgentHost]
    verify_hosts: frozenset[str] = frozenset()

    def host(self, host_name: str) -> AgentHost:
        host = self.hosts.get(host_name)
        if host is None:
            if host_name in self.verify_hosts:
                raise AgentHostsError(f'{self.source}: {host_name!r} is a verify host and holds no agent grant')
            raise AgentHostsError(
                f'{self.source}: no agent host {host_name!r} in the roster (hosts: {sorted(self.hosts)})'
            )
        return host

    def target(self, host_name: str, project_id: str) -> AgentHostTarget:
        """*project_id*'s grant on *host_name*, enabled or not; raises AgentHostsError when there is none."""
        host = self.host(host_name)
        grant = host.projects.get(project_id)
        if grant is None:
            raise AgentHostsError(
                f'{self.source}: {host_name!r} grants project {project_id!r} nothing '
                f'(projects: {sorted(host.projects)})'
            )
        return AgentHostTarget(name=host_name, host=host, project_id=project_id, grant=grant)


def agent_hosts_path(env: Mapping[str, str]) -> Path:
    override = env.get(AGENT_HOSTS_FILE_ENV)
    if override:
        return Path(override)
    config_dir = operator_config_dir(env)
    if config_dir is None:
        raise AgentHostsError(
            f'cannot locate the agent-host roster: none of {AGENT_HOSTS_FILE_ENV}, XDG_CONFIG_HOME and HOME is set'
        )
    return config_dir / 'agent-hosts.yaml'


def load_agent_hosts(env: Mapping[str, str]) -> AgentHosts:
    """The roster *env* locates; raises AgentHostsError for one that cannot be used.

    No default file means no agent hosts, and then the verify roster is not
    read either.  A file named by ``ORCH_AGENT_HOSTS_FILE`` must exist.
    """
    path = agent_hosts_path(env)
    try:
        document = read_roster_document(path)
    except RosterDocumentError as exc:
        raise AgentHostsError(str(exc)) from exc
    if document is None:
        if env.get(AGENT_HOSTS_FILE_ENV):
            raise AgentHostsError(f'{path}: no such file, but {AGENT_HOSTS_FILE_ENV} names it')
        return AgentHosts(source=path, hosts={})
    try:
        hosts = _Document.model_validate(document).hosts
    except ValidationError as exc:
        raise AgentHostsError(f'{path}: {validation_text(exc)}') from exc
    verify_logins = _verify_logins(env)
    for name, host in hosts.items():
        for verify_host, ssh_host in verify_logins.items():
            if host.ssh_host == ssh_host:
                raise AgentHostsError(
                    f'{path}: hosts.{name}.ssh_host is also the ssh_host of verify host '
                    f'{verify_host!r}, whose login must never hold a credential'
                )
    return AgentHosts(source=path, hosts=hosts, verify_hosts=frozenset(verify_logins))


def _verify_logins(env: Mapping[str, str]) -> dict[str, str]:
    """Each verify host's name, to its ssh alias."""
    try:
        roster = load_roster(roster_file_path(env))
    except RosterFileError as exc:
        raise AgentHostsError(f'cannot tell agent hosts from verify hosts: {exc}') from exc
    return {name: host.ssh_host for name, host in roster.hosts.items()}


@dataclass(frozen=True)
class Reread:
    """What a reload leaves in force, and why the file was refused when it was."""

    hosts: AgentHosts
    refusal: str | None


def reread_agent_hosts(active: AgentHosts, env: Mapping[str, str]) -> Reread:
    """The roster *env* now locates, or *active* unchanged when that cannot be used."""
    try:
        return Reread(hosts=load_agent_hosts(env), refusal=None)
    except AgentHostsError as exc:
        return Reread(hosts=active, refusal=str(exc))
