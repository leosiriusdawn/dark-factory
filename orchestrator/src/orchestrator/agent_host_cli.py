"""``orchestrator agent-host``: the machines this operator trusts to run agents."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import sys
from pathlib import Path
from typing import NoReturn

import click
from shared.project_layout import agent_attempts_db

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

    A benched host that passes is readmitted, and nothing else readmits it.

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
    readmitted = asyncio.run(_recheck_a_bench(config, host_name, report.refusals))
    if as_json:
        bench = {} if readmitted is None else {'readmitted': readmitted}
        click.echo(json.dumps({**report.to_dict(), **bench}, indent=2))
    else:
        click.echo(report.render())
        if readmitted is not None:
            click.echo(f'{host_name} was benched, and ' + ('is readmitted' if readmitted else 'stays benched'))
    sys.exit(0 if report.ready else 1)


async def _recheck_a_bench(config: OrchestratorConfig, host_name: str, refusals: tuple[str, ...]) -> bool | None:
    """Journal the check of a benched host; whether that readmitted it, or None when it was not benched."""
    from orchestrator.agent_host_health import HostRechecked
    from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable

    ledger = AgentLedger(agent_attempts_db(config.project_root))
    try:
        hosts = (await ledger.snapshot()).hosts
        if not any(health.host == host_name and health.is_benched for health in hosts):
            return None
        return not (await ledger.record_host(host_name, HostRechecked(refusals=refusals))).is_benched
    except LedgerUnavailable as unavailable:
        click.echo(f'Error: the check is not journaled, so a bench stays: {unavailable}', err=True)
        return None


@agent_host_cli.command('status')
@click.option('--json', 'as_json', is_flag=True, help='Print the status as one JSON document')
@pass_config()
def status(as_json: bool, config: OrchestratorConfig) -> None:
    """Show this project's agent hosts and every remote attempt that is not done with.

    Reads the roster and the journal here and contacts no host, whether or not
    an orchestrator runs.

    Exit 0, or 1 when the journal or the roster cannot be used.
    """
    from orchestrator.agent_host_status import agent_host_status
    from orchestrator.agent_hosts import AgentHosts, reread_agent_hosts
    from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
    from orchestrator.agent_pool import nothing_is_qualified

    try:
        snapshot = asyncio.run(AgentLedger(agent_attempts_db(config.project_root)).snapshot())
    except LedgerUnavailable as unavailable:
        click.echo(f'Error: {unavailable}', err=True)
        sys.exit(1)
    roster = reread_agent_hosts(AgentHosts(source=Path('agent-hosts.yaml'), hosts={}), os.environ)
    shown = agent_host_status(
        roster.hosts, snapshot, project_id=config.fused_memory.project_id, is_qualified=nothing_is_qualified,
        roster_refusal=roster.refusal)
    click.echo(json.dumps(shown.to_dict(), indent=2) if as_json else shown.render())
    if roster.refusal is not None:
        click.echo(f'Error: the roster cannot be used: {roster.refusal}', err=True)
        sys.exit(1)
