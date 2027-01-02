"""What a worker may be sent, run with and return, for each role it runs.

A profile also says which central tools are relayed for its role
(``agent_tool_policies.py``): a worker reaches no shared service itself.

A profile holds a spec to the role as *this* checkout defines it. The two
machines run one factory commit, so a difference means the spec was not made
by the workflow's own call site, and it is refused by the field at fault.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_protocol import InputKind, InputManifest, OutputKind, pins_of
from orchestrator.agent_tool_policies import ToolPolicy, ToolsNotRelayed, relayed_tools
from orchestrator.agents.roles import REVIEWER_COMPREHENSIVE, AgentRole
from orchestrator.session_mcp_registration import required_session_servers

__all__ = ['ProfileRefused', 'WorkerProfile', 'profile_for', 'profile_named', 'profile_of_role', 'supported_roles']


class ProfileRefused(Exception):
    """This worker does not run such an attempt. The reason names a field, and never quotes a prompt."""


@dataclass(frozen=True, kw_only=True)
class WorkerProfile:
    """One role this worker runs, the files it starts from and what it returns."""

    name: str
    role: AgentRole
    inputs: frozenset[InputKind]
    outputs: frozenset[OutputKind]

    @property
    def relayed(self) -> Mapping[McpServer, Mapping[str, ToolPolicy]]:
        """The central tools its role is given, by server; raises ``ToolsNotRelayed`` if one has no policy."""
        return relayed_tools(self.role)

    def check(self, spec: AgentAttemptSpec) -> None:
        """Refuse *spec* unless it launches this role, with this role's own policy, on what a worker supports."""
        try:
            relayed_tools(self.role)
        except ToolsNotRelayed as unsupported:
            raise ProfileRefused(str(unsupported)) from None
        launch, role = spec.launch, self.role
        expected = {
            'role': (spec.identity.role, role.name),
            'backend': (launch.backend, Backend.CLAUDE),
            'billing': (spec.billing, BillingMode.POOL),
            'sandboxed': (spec.sandboxed, True),
            'strict_mcp_config': (launch.strict_mcp_config, True),
        }
        for name, (sent, supported) in expected.items():
            if sent != supported:
                raise ProfileRefused(f'{name} is {sent}, and profile {self.name} runs only {supported}')
        policy = {
            'allowed_tools': (launch.allowed_tools, _as_launched(role.allowed_tools)),
            'disallowed_tools': (launch.disallowed_tools, _as_launched(role.disallowed_tools)),
            'required_mcp_servers': (launch.required_mcp_servers, required_session_servers(role)),
        }
        for name, (sent, own) in policy.items():
            if sent != own:
                raise ProfileRefused(f'{name} differs from what this checkout gives role {role.name}')
        if launch.resume_session_id is not None:
            raise ProfileRefused(f'resume_session_id is set, and profile {self.name} takes no earlier transcript')
        if launch.session_id is None:
            raise ProfileRefused('session_id is missing, so nothing could find the transcript')

    def check_inputs(self, manifest: InputManifest) -> None:
        """Refuse a *manifest* with a file this role does not read."""
        for entry in manifest.entries:
            if entry.kind not in self.inputs:
                raise ProfileRefused(f'input {entry.kind} is not one that profile {self.name} takes')


def _as_launched(tools: Sequence[str]) -> tuple[str, ...] | None:
    """*tools* as the workflow's call site passes them: an empty list is not passed at all."""
    return tuple(tools) or None


_PROFILES: Final[Mapping[str, WorkerProfile]] = MappingProxyType({
    profile.name: profile for profile in (
        WorkerProfile(
            name='reviewer', role=REVIEWER_COMPREHENSIVE,
            inputs=frozenset({InputKind.PLAN, InputKind.ITERATIONS}),
            outputs=frozenset({
                OutputKind.TRANSCRIPT, OutputKind.VERDICT, OutputKind.MARKUP_OUTBOX, OutputKind.PYTEST_RECORD,
            }),
        ),
    )
})


def profile_named(name: str) -> WorkerProfile:
    profile = _PROFILES.get(name)
    if profile is None:
        raise ProfileRefused(f'profile {name} is unknown here; this checkout has {sorted(_PROFILES)}')
    return profile


def profile_of_role(role_name: str) -> WorkerProfile | None:
    """The profile that runs *role_name*, or None when no worker does."""
    return next((profile for profile in _PROFILES.values() if profile.role.name == role_name), None)


def supported_roles() -> tuple[str, ...]:
    """The roles a worker runs."""
    return tuple(profile.role.name for profile in _PROFILES.values())


def profile_for(spec: AgentAttemptSpec) -> WorkerProfile:
    """The profile *spec* asks for, if *spec* keeps to it; ``ProfileRefused`` otherwise."""
    profile = profile_named(pins_of(spec).profile)
    profile.check(spec)
    return profile
