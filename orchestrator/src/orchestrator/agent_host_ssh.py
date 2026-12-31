"""How this workstation connects to an agent host.

The host is known by the key in the private roster and by nothing else:
``known_hosts`` files are trust on first use and shared with every other tool,
so they are not read.  The connection forwards nothing, prompts for nothing
and is never a shared one.
"""

from orchestrator.agent_hosts import AgentHost
from orchestrator.gate_deployment import SSH_BASE_OPTS, Run, SshLink


def agent_ssh_options(name: str, host: AgentHost) -> tuple[str, ...]:
    """The options every ssh, and every git push, to the agent host *name* carries."""
    alias = f'df-agent-{name}'
    settings = (
        'StrictHostKeyChecking=yes',
        'UserKnownHostsFile=/dev/null',
        'GlobalKnownHostsFile=/dev/null',
        f'HostKeyAlias={alias}',
        f'KnownHostsCommand=/bin/echo {alias} {host.host_key}',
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


def agent_host_link(name: str, host: AgentHost, run: Run) -> SshLink:
    return SshLink(ssh_host=host.ssh_host, run=run, options=agent_ssh_options(name, host))
