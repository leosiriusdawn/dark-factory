"""How this workstation connects to an agent host.

The host is known by the key in the private roster and by nothing else:
``known_hosts`` files are trust on first use and shared with every other tool,
so they are not read.  The connection forwards nothing, prompts for nothing
and is never a shared one.
"""

from orchestrator.agent_attempt_state import HostBinding
from orchestrator.agent_hosts import AgentHost, AgentHostTarget
from orchestrator.gate_deployment import SSH_BASE_OPTS, Run, SshLink, run_captured


def agent_ssh_options(name: str, host: AgentHost) -> tuple[str, ...]:
    """The options every ssh, and every git push, to the agent host *name* carries."""
    return _pinned_options(name, host.host_key)


def agent_host_link(name: str, host: AgentHost, run: Run) -> SshLink:
    return SshLink(ssh_host=host.ssh_host, run=run, options=agent_ssh_options(name, host))


def host_binding(target: AgentHostTarget) -> HostBinding:
    """What the journal keeps of *target*, so that an attempt there can be reached without the roster."""
    host = target.host
    return HostBinding(
        name=target.name, ssh_alias=host.ssh_host, server_identity=host.host_key, machine_id=host.machine_id,
        principal=host.principal, worker_root=host.worker_root, gate_root=host.gate_root,
        git_target=target.grant.git_target,
    )


def bound_host_link(binding: HostBinding, run: Run = run_captured) -> SshLink:
    """The link ``agent_host_link`` made when the attempt was given its host."""
    return SshLink(
        ssh_host=binding.ssh_alias, run=run, options=_pinned_options(binding.name, binding.server_identity))


def _pinned_options(name: str, host_key: str) -> tuple[str, ...]:
    alias = f'df-agent-{name}'
    settings = (
        'StrictHostKeyChecking=yes',
        'UserKnownHostsFile=/dev/null',
        'GlobalKnownHostsFile=/dev/null',
        f'HostKeyAlias={alias}',
        f'KnownHostsCommand=/bin/echo {alias} {host_key}',
        'UpdateHostKeys=no',
        'VerifyHostKeyDNS=no',
        # A master already open for the same alias would skip the key check.
        'ControlMaster=no',
        'ControlPath=none',
        'ForwardAgent=no',
        'ForwardX11=no',
        'ClearAllForwardings=yes',
        'RequestTTY=no',
    )
    return (*SSH_BASE_OPTS, *(word for setting in settings for word in ('-o', setting)))
