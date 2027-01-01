"""``orchestrator agent-host``: the machines this operator trusts to run agents."""

from __future__ import annotations

import asyncio
import getpass
import importlib
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn

import click
from shared.project_layout import agent_attempts_db

from orchestrator.cli_config import pass_config
from orchestrator.config import OrchestratorConfig

if TYPE_CHECKING:
    from orchestrator.agent_recovery_control import RecoveryRequest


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
    from orchestrator.agent_qualification import qualified_by

    try:
        snapshot = asyncio.run(AgentLedger(agent_attempts_db(config.project_root)).snapshot())
    except LedgerUnavailable as unavailable:
        click.echo(f'Error: {unavailable}', err=True)
        sys.exit(1)
    roster = reread_agent_hosts(AgentHosts(source=Path('agent-hosts.yaml'), hosts={}), os.environ)
    shown = agent_host_status(
        roster.hosts, snapshot, project_id=config.fused_memory.project_id,
        is_qualified=qualified_by(snapshot.trials, environ=os.environ), roster_refusal=roster.refusal)
    click.echo(json.dumps(shown.to_dict(), indent=2) if as_json else shown.render())
    if roster.refusal is not None:
        click.echo(f'Error: the roster cannot be used: {roster.refusal}', err=True)
        sys.exit(1)


_DEFAULT_REASON = 'asked for on the command line'


def _attempt_options(command: Callable[..., None]) -> Callable[..., None]:
    """The options that name one exact attempt, as ``status`` shows it."""
    for option in (
        click.option('--generation', required=True, type=click.IntRange(min=1), help='The generation of the attempt'),
        click.option('--request', 'request_id', required=True, help='The full request id of the attempt'),
    ):
        command = option(command)
    return command


@agent_host_cli.command('recover')
@_attempt_options
@click.option('--reason', default=_DEFAULT_REASON, show_default=True, help='Why it is tried again now')
@click.option('--json', 'as_json', is_flag=True, help='Print the outcome as one JSON document')
@pass_config()
def recover(request_id: str, generation: int, reason: str, as_json: bool, config: OrchestratorConfig) -> None:
    """Try one unresolved remote attempt again now.

    Asks the running orchestrator, or does it here while that is stopped.

    Exit 0 when the attempt is resolved, 1 when it is not yet, 2 when refused.
    """
    from orchestrator.agent_recovery_control import RecoverRequest
    from orchestrator.agent_recovery_requests import MalformedRequest, filled, request_ref

    try:
        request = RecoverRequest(
            request_ref(request_id, generation), operator=getpass.getuser(), reason=filled('--reason', reason))
    except MalformedRequest as malformed:
        _refuse(malformed)
    _carry_out(request, config, as_json)


@agent_host_cli.command('abandon')
@_attempt_options
@click.option('--reason', required=True, help='Why the attempt is given up')
@click.option('--loss', required=True, help='What is lost with it')
@click.option('--terminated', metavar='KIND', help='Why its worker cannot act any more: processes_exited, '
              'host_rebooted or host_isolated')
@click.option('--evidence', help='What shows it')
@click.option('--effect', 'effects', multiple=True, metavar='CALL=OUTCOME',
              help='What an open tool call did: applied or not_applied')
@click.option('--discard-copy', is_flag=True, help="Delete the worker's copy too, which may be the only one")
@click.option('--json', 'as_json', is_flag=True, help='Print the outcome as one JSON document')
@pass_config()
def abandon(
    request_id: str, generation: int, reason: str, loss: str, terminated: str | None, evidence: str | None,
    effects: tuple[str, ...], discard_copy: bool, as_json: bool, config: OrchestratorConfig,
) -> None:
    """End one unresolved remote attempt without its result, which frees its task.

    Needs --terminated and --evidence unless the journal already shows that
    the old worker cannot act any more.  Asks the running orchestrator, or
    does it here while that is stopped.

    Exit 0 when the attempt is resolved, 2 when refused; the task then stays
    fenced.
    """
    from orchestrator.agent_recovery_control import AbandonRequest
    from orchestrator.agent_recovery_requests import MalformedRequest, abandon_order, request_ref

    outcomes: dict[str, str] = {}
    for effect in effects:
        call_id, separator, outcome = effect.rpartition('=')
        if not separator:
            _refuse(f'--effect {effect!r} is not CALL=OUTCOME')
        outcomes[call_id] = outcome
    try:
        request = AbandonRequest(request_ref(request_id, generation), abandon_order(
            operator=getpass.getuser(), reason=reason, loss=loss, termination_kind=terminated,
            termination_evidence=evidence, effects=outcomes, discard_copy=discard_copy))
    except MalformedRequest as malformed:
        _refuse(malformed)
    _carry_out(request, config, as_json)


def _carry_out(request: RecoveryRequest, config: OrchestratorConfig, as_json: bool) -> NoReturn:
    from orchestrator.agent_recovery_control import RequestRefused, carry_out

    try:
        report = carry_out(request, config)
    except RequestRefused as refused:
        _refuse(refused)
    click.echo(json.dumps(report.to_dict(), indent=2) if as_json else (
        f'task {report.task_id}: attempt {report.request_id} generation {report.generation} on {report.host} '
        f'is {report.state}\n  {report.detail}'))
    sys.exit(0 if report.resolved else 1)
