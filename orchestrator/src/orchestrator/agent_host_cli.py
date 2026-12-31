"""``orchestrator agent-host``: the machines this operator trusts to run agents."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import sys
from typing import NoReturn

import click

from orchestrator.cli_config import pass_config
from orchestrator.config import OrchestratorConfig


@click.group('agent-host')
def agent_host_cli() -> None:
    """Remote machines trusted to run this project's agents (the private agent-hosts.yaml roster)."""


def _refuse(reason: object) -> NoReturn:
    click.echo(f'Error: {reason}', err=True)
    sys.exit(2)


@agent_host_cli.command('check')
@click.option('--host', 'host_name', required=True, help='The host, as agent-hosts.yaml names it')
@click.option('--json', 'as_json', is_flag=True, help='Print the report as one JSON document')
@pass_config()
def check(host_name: str, as_json: bool, config: OrchestratorConfig) -> None:
    """Report whether a host is ready to run this project's agents.

    Pushes the deployed factory commit to the host, builds it there and asks
    it about the machine.  Starts no model and sends no credential.  A disabled
    grant can be checked too.

    Exit 0 when every requirement is met, 1 when one is not, 2 when refused
    before the host was contacted.
    """
    from orchestrator.agent_hosts import AgentHostsError, load_agent_hosts
    from orchestrator.deployed_sha import capture_deployed_sha, resolve_code_checkout

    try:
        target = load_agent_hosts(os.environ).target(host_name, config.fused_memory.project_id)
    except AgentHostsError as exc:
        _refuse(exc)
    # The gate the check builds is this process's own code (task 6565 D1).
    code_checkout = resolve_code_checkout()
    deployed_sha = capture_deployed_sha(
        code_checkout, lambda: importlib.import_module('orchestrator.agent_bootstrap'),
    )
    from orchestrator.agent_bootstrap import check_agent_host

    if code_checkout is None or deployed_sha is None:
        _refuse(
            'this process cannot read the commit it runs (no readable git checkout above its '
            "code), and the host's gate is built from that commit"
        )
    report = asyncio.run(check_agent_host(target, deployed_sha=deployed_sha, code_checkout=code_checkout))
    click.echo(json.dumps(report.to_dict(), indent=2) if as_json else report.render())
    sys.exit(0 if report.ready else 1)
