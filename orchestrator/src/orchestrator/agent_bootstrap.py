"""Prepares an agent host for one project and proves it is ready, before any secret exists.

The check runs in stages and the first that fails ends it: the operator's
trust, read offline; the ssh host key, machine and login, asked in plain
shell; the deployed factory commit, pushed and built by ``gate_deployment``;
the agent protocol and then the host's facts, asked of that gate's own python.
So a machine or login that is not the roster's receives neither the factory's
code nor a readiness question, and no checkout already on a host is ever used
in place of the pinned one.

Nothing here takes a credential: there is no parameter to pass one in.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from orchestrator.agent_execution import ProtocolIdentity
from orchestrator.agent_host_probe import (
    LOGIN_COMMAND,
    AnswerUnreadable,
    ApprovedFilesError,
    HostQuestion,
    parse_answer,
    parse_login,
    question_command,
    read_approved_files,
    read_cli_version,
)
from orchestrator.agent_host_readiness import (
    AgentHostReport,
    Finding,
    Requirement,
    WorkstationReference,
    completed,
    deployment_finding,
    fact_findings,
    login_findings,
    protocol_finding,
    trust_finding,
)
from orchestrator.agent_host_ssh import agent_host_link
from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.agent_protocol import WorkerIdentity, protocol_identity
from orchestrator.deployed_sha import DeployedSha
from orchestrator.gate_deployment import (
    REMOTE_TOOL_PATH_PRELUDE,
    GateDeployment,
    GateUnavailable,
    Run,
    SshLink,
    run_captured,
)

_LOGIN_TIMEOUT_SECS = 60
# The probe starts up to five children, each bounded at 30 s.
_QUESTION_TIMEOUT_SECS = 300


@dataclass(frozen=True)
class AgentHostProof:
    """A host that met every requirement: who answered, and the interpreter of the gate that did.

    It proves readiness, not permission: a disabled grant can be ready too, so
    whoever starts work there must check ``report.target.grant.enabled``.
    """

    report: AgentHostReport
    worker: WorkerIdentity
    protocol: ProtocolIdentity
    gate_python: str


class AgentHostRefused(Exception):
    """The host did not meet every requirement; ``report`` says which and why."""

    def __init__(self, report: AgentHostReport) -> None:
        super().__init__(
            f'agent host {report.target.name!r} is not ready for {report.target.project_id}: '
            + '; '.join(report.refusals)
        )
        self.report = report


class _Stopped(Exception):
    """A stage failed: nothing behind it may run."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


async def check_agent_host(
    target: AgentHostTarget, *, deployed_sha: DeployedSha, code_checkout: Path,
    environ: Mapping[str, str] = os.environ, run: Run = run_captured,
) -> AgentHostReport:
    """Deploy the factory commit to *target*'s host and report on every requirement.

    *code_checkout* is the local checkout holding *deployed_sha*, and *environ*
    is what this workstation's own provider CLI runs under.
    """
    check = await _examined(target, deployed_sha, code_checkout, environ, run)
    return check.report()


async def ensure_agent_host(
    target: AgentHostTarget, *, deployed_sha: DeployedSha, code_checkout: Path,
    environ: Mapping[str, str] = os.environ, run: Run = run_captured,
) -> AgentHostProof:
    """:func:`check_agent_host`, raising AgentHostRefused unless every requirement is met."""
    check = await _examined(target, deployed_sha, code_checkout, environ, run)
    report = check.report()
    if not report.ready or check.worker is None or report.host_protocol is None:
        raise AgentHostRefused(report)
    return AgentHostProof(
        report=report, worker=check.worker, protocol=report.host_protocol, gate_python=check.deployment.python,
    )


async def _examined(
    target: AgentHostTarget, deployed_sha: DeployedSha, code_checkout: Path,
    environ: Mapping[str, str], run: Run,
) -> _Check:
    check = _Check(target, deployed_sha, code_checkout, environ, run)
    await check.examine()
    return check


class _Check:
    """One check in progress: what its stages have found so far."""

    def __init__(
        self, target: AgentHostTarget, deployed_sha: DeployedSha, code_checkout: Path,
        environ: Mapping[str, str], run: Run,
    ) -> None:
        self._target = target
        self._deployed = deployed_sha
        self._environ = environ
        self._link: SshLink = agent_host_link(target.name, target.host, run)
        self.deployment = GateDeployment(
            link=self._link, source=target.host.gate_source, root=target.host.gate_root,
            sha=deployed_sha.sha, code_checkout=code_checkout,
        )
        self._own_protocol = protocol_identity()
        self._findings: list[Finding] = []
        self._stopped_because = ''
        self._gate_built: bool | None = None
        self._host_protocol: ProtocolIdentity | None = None
        self.worker: WorkerIdentity | None = None

    def report(self) -> AgentHostReport:
        return AgentHostReport(
            target=self._target, deployed=self._deployed,
            gate_checkout=self.deployment.checkout, gate_built=self._gate_built,
            own_protocol=self._own_protocol, host_protocol=self._host_protocol,
            observed_at=datetime.now(UTC), findings=completed(self._findings, self._stopped_because),
        )

    async def examine(self) -> None:
        try:
            self._settle(trust_finding(self._target))
            await self._identify_login()
            await self._deploy()
            await self._question()
        except _Stopped as stop:
            self._stopped_because = stop.reason

    def _settle(self, *findings: Finding) -> None:
        """Record *findings*; an unmet one ends the check."""
        self._findings.extend(findings)
        unmet = [finding.requirement for finding in findings if not finding.met]
        if unmet:
            raise _Stopped(f'the check stopped at {", ".join(unmet)}')

    def _fail(self, requirement: Requirement, failure: Exception) -> None:
        self._settle(Finding(requirement, met=False, observed=str(failure), required=requirement.heading))

    async def _identify_login(self) -> None:
        try:
            answered = await self._link.command(
                LOGIN_COMMAND, what='the login question', timeout_secs=_LOGIN_TIMEOUT_SECS,
            )
            login = parse_login(answered)
        except GateUnavailable as exc:
            # 'gate' means a session was open, so the key is not what failed.
            return self._fail(Requirement.HOST_KEY if exc.kind == 'transport' else Requirement.MACHINE, exc)
        except AnswerUnreadable as exc:
            return self._fail(Requirement.MACHINE, exc)
        self._settle(
            Finding(
                Requirement.HOST_KEY, met=True, observed='ssh accepted the pinned key',
                required=Requirement.HOST_KEY.heading,
            ),
            *login_findings(self._target, login),
        )

    async def _deploy(self) -> None:
        try:
            await self.deployment.publish()
            ensured = await self.deployment.ensure()
        except GateUnavailable as exc:
            return self._fail(Requirement.DEPLOYMENT, exc)
        self._gate_built = ensured.built
        self._settle(deployment_finding(self._deployed.sha, ensured.identity.code_sha))

    async def _question(self) -> None:
        grant, host = self._target.grant, self._target.host
        question = HostQuestion(
            worker_root=host.worker_root, git_target=grant.git_target, required_tools=grant.required_tools,
        )
        try:
            answer = parse_answer(await self._link.command(
                f'{REMOTE_TOOL_PATH_PRELUDE} {question_command(self.deployment.python, question)}',
                what='the readiness question', timeout_secs=_QUESTION_TIMEOUT_SECS,
            ))
        except (GateUnavailable, AnswerUnreadable) as exc:
            return self._fail(Requirement.PROTOCOL, exc)
        self._host_protocol = answer.protocol
        self._settle(protocol_finding(self._own_protocol, answer.protocol))
        try:
            facts = answer.facts()
        except AnswerUnreadable as exc:
            raise _Stopped(str(exc)) from exc
        self.worker = facts.worker
        reference = await asyncio.to_thread(_workstation_reference, host.approved_files, self._environ)
        self._settle(*fact_findings(self._target, reference, self._deployed.sha, facts))


def _workstation_reference(approved_files: str, environ: Mapping[str, str]) -> WorkstationReference:
    cli_version = read_cli_version(environ)
    try:
        approved = read_approved_files(Path(approved_files), only_approved=True)
    except ApprovedFilesError as exc:
        return WorkstationReference(cli_version=cli_version, approved_files=None, problem=str(exc))
    return WorkstationReference(cli_version=cli_version, approved_files=approved)
