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
from shared.cost_store import CostStore
from shared.project_layout import agent_attempts_db, runs_db

from orchestrator.cli_config import pass_config
from orchestrator.config import OrchestratorConfig

if TYPE_CHECKING:
    from orchestrator.agent_recovery_control import RecoveryRequest
    from orchestrator.agent_review_trial import TrialReport
    from orchestrator.deployed_sha import DeployedSha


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

    try:
        target = load_agent_hosts(os.environ).target(host_name, config.fused_memory.project_id)
    except AgentHostsError as exc:
        _refuse(exc)
    code_checkout, deployed_sha = _own_code()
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


def _own_code() -> tuple[Path | None, DeployedSha | None]:
    """The checkout and the commit this process runs, which a host's gate is built from (task 6565 D1)."""
    from orchestrator.deployed_sha import capture_deployed_sha, resolve_code_checkout

    code_checkout = resolve_code_checkout()
    return code_checkout, capture_deployed_sha(
        code_checkout, lambda: importlib.import_module('orchestrator.agent_bootstrap'))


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


def run_review_trial(host_name: str, role: str, config: OrchestratorConfig) -> TrialReport:
    """What a trial of *host_name* showed, run by whoever owns the project; raises ``RequestRefused``."""
    from orchestrator.agent_owner_request import RequestRefused, ask_owner
    from orchestrator.agent_review_trial import TrialReport
    from orchestrator.project_lock import ProjectLocked, hold_project_lock

    try:
        with hold_project_lock(config.project_root):
            return asyncio.run(_try_here(host_name, role, config))
    except ProjectLocked as locked:
        answer = ask_owner(
            config.escalation, locked, 'run_agent_trial', {'host': host_name, 'role': role},
            timeout_secs=config.absolute_cap_secs(role) + _TRIAL_OVERHEAD_SECS)
    try:
        return TrialReport(**answer)
    except TypeError as unknown:
        raise RequestRefused(f'run_agent_trial was answered with something else than a report: {unknown}') from unknown


_TRIAL_OVERHEAD_SECS = 1800.0
"""For everything of a trial but its run: the preflight, the transfers, and a second account after a cap."""


async def _try_here(host_name: str, role: str, config: OrchestratorConfig) -> TrialReport:
    from shared.usage_gate import UsageGate

    from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
    from orchestrator.agent_owner_request import RequestRefused
    from orchestrator.agent_review_trial import ReviewTrial, TrialRefused

    code_checkout, deployed_sha = _own_code()
    async with CostStore(runs_db(config.project_root)) as cost_store:
        gate = UsageGate(config.usage_cap, cost_store=cost_store)
        try:
            return await ReviewTrial(
                ledger=AgentLedger(agent_attempts_db(config.project_root)), usage_gate=gate, cost_store=cost_store,
                config=config, deployed_sha=deployed_sha, code_checkout=code_checkout, env=os.environ,
            ).run(host_name, role)
        except (TrialRefused, LedgerUnavailable) as refused:
            raise RequestRefused(str(refused)) from refused
        finally:
            await gate.shutdown()


@agent_host_cli.command('trial')
@click.option('--host', 'host_name', required=True, help='The host, as agent-hosts.yaml names it')
@click.option('--role', required=True, help='The role it is tried for, which its grant has to list')
@click.option('--json', 'as_json', is_flag=True, help='Print the evidence as one JSON document')
@pass_config()
def trial(host_name: str, role: str, as_json: bool, config: OrchestratorConfig) -> None:
    """Qualify a host for a role with one real run there.

    Reviews a small fixed change in a disposable clone of the project, so
    nothing lands, and spends on a real account.  The grant may still be
    disabled.  Asks the running orchestrator, or does it here while that is
    stopped.

    Exit 0 when the host is qualified, 1 when it is not, 2 when refused before
    the host was contacted.
    """
    from orchestrator.agent_owner_request import RequestRefused

    try:
        report = run_review_trial(host_name, role, config)
    except RequestRefused as refused:
        _refuse(refused)
    click.echo(json.dumps(report.to_dict(), indent=2) if as_json else report.render())
    sys.exit(0 if report.qualified else 1)


_DEFAULT_REASON = 'asked for on the command line'


def _attempt_options(command: Callable[..., None]) -> Callable[..., None]:
    """The options that name one exact attempt, as ``status`` shows it."""
    for option in (
        click.option('--generation', required=True, type=click.IntRange(min=1), help='The generation of the attempt'),
        click.option('--request', 'request_id', required=True, help='The full request id of the attempt'),
    ):
        command = option(command)
    return command


_effect_option = click.option(
    '--effect', 'effects', multiple=True, metavar='CALL=OUTCOME',
    help='What an open tool call did: applied or not_applied')


def _outcomes(effects: tuple[str, ...]) -> dict[str, str]:
    """What each ``--effect`` says, by call id; an outcome holds no ``=``, and a call id may."""
    outcomes: dict[str, str] = {}
    for effect in effects:
        call_id, separator, outcome = effect.rpartition('=')
        if not separator:
            _refuse(f'--effect {effect!r} is not CALL=OUTCOME')
        outcomes[call_id] = outcome
    return outcomes


@agent_host_cli.command('recover')
@_attempt_options
@click.option('--reason', default=_DEFAULT_REASON, show_default=True, help='Why it is tried again now')
@_effect_option
@click.option('--json', 'as_json', is_flag=True, help='Print the outcome as one JSON document')
@pass_config()
def recover(
    request_id: str, generation: int, reason: str, effects: tuple[str, ...], as_json: bool, config: OrchestratorConfig,
) -> None:
    """Try one unresolved remote attempt again now.

    An attempt that is held for tool calls of unknown outcome needs an
    --effect for each of them.  Asks the running orchestrator, or does it here while that is stopped.

    Exit 0 when the attempt is resolved, 1 when it is not yet, 2 when refused.
    """
    from orchestrator.agent_recovery_control import RecoverRequest
    from orchestrator.agent_recovery_requests import (
        MalformedRequest,
        effect_outcomes,
        filled,
        request_ref,
    )

    try:
        request = RecoverRequest(
            request_ref(request_id, generation), operator=getpass.getuser(), reason=filled('--reason', reason),
            effects=effect_outcomes(_outcomes(effects)))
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
@_effect_option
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

    try:
        request = AbandonRequest(request_ref(request_id, generation), abandon_order(
            operator=getpass.getuser(), reason=reason, loss=loss, termination_kind=terminated,
            termination_evidence=evidence, effects=_outcomes(effects), discard_copy=discard_copy))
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
