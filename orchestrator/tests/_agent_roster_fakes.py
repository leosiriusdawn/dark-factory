"""Agent-host rosters, in memory and as the operator's file, for tests that place or recover attempts."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from _agent_attempt_fakes import PROJECT

from orchestrator.agent_hosts import AgentHost, AgentHosts

FULL_TRUST = {'source': True, 'prompts': True, 'provider_credential': True}
ROLE = 'reviewer_comprehensive'


def host_entry(
    name: str = 'box', *, number: int = 1, project: str = PROJECT, host: Mapping[str, Any] = {}, **grant: Any,
) -> dict[str, Any]:
    """The roster entry of a machine whose grant to *project* is enabled; *grant* and *host* override its fields."""
    return {
        'ssh_host': f'{name}-agent', 'host_key': 'ssh-ed25519 AAAA', 'machine_id': f'{number:032x}',
        'principal': 'df-agent', 'worker_root': '/srv/work', 'gate_root': '/srv/gate', 'min_free_disk_gib': 1,
        'approved_files': '/srv/approved',
        'projects': {project: {
            'git_target': '/srv/repos/dark_factory.git', 'roles': [ROLE], 'slots': 1, 'trust': dict(FULL_TRUST),
            'enabled': True, **grant,
        }},
        **host,
    }


def roster(**hosts: dict[str, Any]) -> AgentHosts:
    return AgentHosts(
        source=Path('/etc/agent-hosts.yaml'),
        hosts={name: AgentHost.model_validate(entry) for name, entry in hosts.items()})


@dataclass(frozen=True)
class RosterFile:
    """The operator's private roster file, and the environment that locates it."""

    path: Path
    env: dict[str, str] = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'env', {
            'ORCH_AGENT_HOSTS_FILE': str(self.path),
            'ORCH_VERIFY_HOSTS_FILE': str(self.path.with_name('absent-verify-hosts.yaml')),
        })

    def write(self, **hosts: dict[str, Any]) -> None:
        self.path.write_text(yaml.safe_dump({'hosts': hosts}))
