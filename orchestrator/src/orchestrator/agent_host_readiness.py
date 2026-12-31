"""What an agent host must provide, and the verdict on one reading of it.

:class:`Requirement` is the one table: ``scripts/deploy/provision_agent_host.sh``
has one step per member, in this order, and a report has one row per member.
The judges here are pure; ``orchestrator.agent_bootstrap`` takes the readings.
What was not observed is unmet, so a check that stopped early never reads as a
pass.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from shared.elision import elide_middle_at_word

from orchestrator.agent_execution import ProtocolIdentity
from orchestrator.agent_host_probe import ApprovedFile, HostFacts, LoginIdentity, Unread
from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.deployed_sha import DeployedSha
from orchestrator.host_disk import GIB, floor_bytes_from_gib

MAX_OBSERVED_CHARS = 600


class Requirement(StrEnum):
    """One thing an agent host must provide, in the order the provisioner converges them."""

    heading: str

    def __new__(cls, value: str, heading: str) -> Requirement:
        member = str.__new__(cls, value)
        member._value_ = value
        member.heading = heading
        return member

    TRUST = 'trust', "the operator's trust in this machine for this project"
    HOST_KEY = 'host_key', 'the ssh host key pinned in the roster'
    MACHINE = 'machine', 'the machine named in the roster'
    PRINCIPAL = 'principal', 'the login named in the roster, not root'
    TOOLCHAIN = 'toolchain', "the project's required tools on PATH"
    WORKER_ROOT = 'worker_root', "a worker directory of the login's own"
    DISK = 'disk', "the roster's floor of free disk space"
    DEPLOYMENT = 'deployment', 'the deployed factory commit, unmodified'
    PROTOCOL = 'protocol', "this workstation's agent protocol"
    PROVIDER_CLI = 'provider_cli', "this workstation's version of the provider CLI"
    APPROVED_FILES = 'approved_files', 'exactly the approved hooks and instruction files'
    STORED_LOGIN = 'stored_login', 'no provider login stored on the machine'
    SANDBOX = 'sandbox', 'a Landlock sandbox that refuses writes outside its grant'
    CONTAINMENT = 'containment', 'user scopes for process trees, kept after logout'
    PROJECT_REPOSITORY = 'project_repository', "the project's writable git target"


_ORDER = tuple(Requirement)


@dataclass(frozen=True)
class Finding:
    """The verdict on one requirement; ``observed`` is held to one line of MAX_OBSERVED_CHARS."""

    requirement: Requirement
    met: bool
    observed: str
    required: str

    def __post_init__(self) -> None:
        one_line = ' '.join(self.observed.split())
        object.__setattr__(self, 'observed', elide_middle_at_word(one_line, MAX_OBSERVED_CHARS))


@dataclass(frozen=True)
class WorkstationReference:
    """What this workstation runs, for a host to match; ``problem`` says why ``approved_files`` is None."""

    cli_version: str | Unread
    approved_files: Mapping[str, ApprovedFile] | None
    problem: str = ''


# --- Judging one reading -----------------------------------------------------


def trust_finding(target: AgentHostTarget) -> Finding:
    missing = target.grant.missing_trust
    return Finding(
        Requirement.TRUST, met=not missing,
        observed=f'withheld: {", ".join(missing)}' if missing else 'given for every role granted',
        required=f'the trust items the roles {", ".join(sorted(target.grant.roles))} need',
    )


def _machine_finding(target: AgentHostTarget, machine_id: str) -> Finding:
    expected = target.host.machine_id
    return Finding(Requirement.MACHINE, met=machine_id == expected, observed=machine_id, required=expected)


def login_findings(target: AgentHostTarget, login: LoginIdentity) -> tuple[Finding, Finding]:
    principal = target.host.principal
    return (
        _machine_finding(target, login.machine_id),
        Finding(
            Requirement.PRINCIPAL, met=login.principal == principal and login.uid != 0,
            observed=f'{login.principal}, uid {login.uid}', required=f'{principal}, not uid 0',
        ),
    )


def deployment_finding(deployed_sha: str, answered_sha: str) -> Finding:
    """Whether the gate just ensured answered for the commit it was built from."""
    return Finding(
        Requirement.DEPLOYMENT, met=answered_sha == deployed_sha,
        observed=f'the gate runs {answered_sha}', required=f'{deployed_sha}, unmodified',
    )


def protocol_finding(own: ProtocolIdentity, answered: ProtocolIdentity) -> Finding:
    def told(identity: ProtocolIdentity) -> str:
        return f'version {identity.version}, schema {identity.fingerprint}'

    return Finding(Requirement.PROTOCOL, met=answered == own, observed=told(answered), required=told(own))


@dataclass(frozen=True)
class _Reading:
    """The facts a host answered, beside what they are judged against."""

    target: AgentHostTarget
    reference: WorkstationReference
    deployed_sha: str
    facts: HostFacts


def _machine(reading: _Reading) -> Finding:
    return _machine_finding(reading.target, reading.facts.worker.machine_id)


def _principal(reading: _Reading) -> Finding:
    answered, expected = reading.facts.worker.principal, reading.target.host.principal
    return Finding(Requirement.PRINCIPAL, met=answered == expected, observed=answered, required=expected)


def _toolchain(reading: _Reading) -> Finding:
    needed = reading.target.grant.required_tools
    missing = [tool for tool in needed if reading.facts.tools.get(tool) is None]
    present = ', '.join(f'{tool}={reading.facts.tools.get(tool)}' for tool in needed) or 'none needed'
    return Finding(
        Requirement.TOOLCHAIN, met=not missing,
        observed=f'missing {", ".join(missing)}' if missing else present,
        required=', '.join(needed) or 'no tools',
    )


def _worker_root(reading: _Reading) -> Finding:
    host, found = reading.target.host, reading.facts.worker_root
    required = f'{host.worker_root}, owned by {host.principal}, mode 0700'
    if isinstance(found, Unread):
        return Finding(Requirement.WORKER_ROOT, met=False, observed=found.reason, required=required)
    private = found.mode & 0o077 == 0
    return Finding(
        Requirement.WORKER_ROOT, met=found.owner == host.principal and private and found.writable,
        observed=f'owned by {found.owner}, mode {found.mode:04o}, {"" if found.writable else "not "}writable',
        required=required,
    )


def _disk(reading: _Reading) -> Finding:
    gib, free = reading.target.host.min_free_disk_gib, reading.facts.free_disk_bytes
    required = f'at least {gib} GiB free for {reading.target.host.worker_root}'
    if isinstance(free, Unread):
        return Finding(Requirement.DISK, met=False, observed=free.reason, required=required)
    return Finding(
        Requirement.DISK, met=free >= floor_bytes_from_gib(gib),
        observed=f'{free / GIB:.2f} GiB free ({free} bytes)', required=required,
    )


def _deployment(reading: _Reading) -> Finding:
    running = reading.facts.worker.factory_sha
    modified = reading.facts.checkout_modified
    return Finding(
        Requirement.DEPLOYMENT, met=running == reading.deployed_sha and not modified,
        observed=f'{running}, {"modified since" if modified else "unmodified"}',
        required=f'{reading.deployed_sha}, unmodified',
    )


def _provider_cli(reading: _Reading) -> Finding:
    installed, expected = reading.facts.cli_version, reading.reference.cli_version
    return Finding(
        Requirement.PROVIDER_CLI, met=isinstance(expected, str) and installed == expected,
        observed=installed.reason if isinstance(installed, Unread) else installed,
        required=(
            f'the version this workstation runs, which could not be read: {expected.reason}'
            if isinstance(expected, Unread) else expected
        ),
    )


def _file_differences(approved: Mapping[str, ApprovedFile], installed: Mapping[str, ApprovedFile]) -> list[str]:
    changed = [name for name in approved.keys() & installed.keys() if approved[name] != installed[name]]
    return [
        f'{verb} {", ".join(sorted(names))}' for verb, names in (
            ('changed', changed),
            ('missing', approved.keys() - installed.keys()),
            ('unapproved', installed.keys() - approved.keys()),
        ) if names
    ]


def _approved_files(reading: _Reading) -> Finding:
    approved, installed = reading.reference.approved_files, reading.facts.approved_files
    required = f'exactly the files in {reading.target.host.approved_files}'
    if approved is None:
        observed = f'nothing to compare with: {reading.reference.problem}'
    elif installed.files is None:
        observed = installed.detail
    elif differences := _file_differences(approved, installed.files):
        observed = '; '.join(differences)
    else:
        return Finding(Requirement.APPROVED_FILES, met=True, observed=f'all {len(approved)} match', required=required)
    return Finding(Requirement.APPROVED_FILES, met=False, observed=observed, required=required)


def _stored_login(reading: _Reading) -> Finding:
    stored = reading.facts.stored_logins
    return Finding(
        Requirement.STORED_LOGIN, met=not stored, observed=', '.join(stored) or 'none', required='none',
    )


def _sandbox(reading: _Reading) -> Finding:
    sandbox = reading.facts.sandbox
    return Finding(
        Requirement.SANDBOX, met=sandbox.available and sandbox.confines,
        observed=sandbox.detail or 'a write outside the grant was refused',
        required=Requirement.SANDBOX.heading,
    )


def _containment(reading: _Reading) -> Finding:
    containment = reading.facts.containment
    return Finding(
        Requirement.CONTAINMENT, met=containment.user_scope and containment.linger,
        observed=containment.detail or 'user scopes work and linger is on',
        required='systemd-run --user --scope works, and linger is on for the login',
    )


def _project_repository(reading: _Reading) -> Finding:
    repository = reading.facts.repository
    return Finding(
        Requirement.PROJECT_REPOSITORY, met=repository.is_repository and repository.writable,
        observed=repository.detail or 'a writable repository',
        required=f'a repository the login can write to at {reading.target.grant.git_target}',
    )


_FACT_JUDGES: Mapping[Requirement, Callable[[_Reading], Finding]] = MappingProxyType({
    Requirement.MACHINE: _machine,
    Requirement.PRINCIPAL: _principal,
    Requirement.TOOLCHAIN: _toolchain,
    Requirement.WORKER_ROOT: _worker_root,
    Requirement.DISK: _disk,
    Requirement.DEPLOYMENT: _deployment,
    Requirement.PROVIDER_CLI: _provider_cli,
    Requirement.APPROVED_FILES: _approved_files,
    Requirement.STORED_LOGIN: _stored_login,
    Requirement.SANDBOX: _sandbox,
    Requirement.CONTAINMENT: _containment,
    Requirement.PROJECT_REPOSITORY: _project_repository,
})


def fact_findings(
    target: AgentHostTarget, reference: WorkstationReference, deployed_sha: str, facts: HostFacts,
) -> tuple[Finding, ...]:
    reading = _Reading(target, reference, deployed_sha, facts)
    return tuple(judge(reading) for judge in _FACT_JUDGES.values())


# --- The report --------------------------------------------------------------


def completed(findings: Iterable[Finding], reason: str) -> tuple[Finding, ...]:
    """One finding per requirement, in table order; one without a finding was not observed, for *reason*.

    Where a requirement was read twice, an unmet reading stands over a met one.
    """
    standing: dict[Requirement, Finding] = {}
    for finding in findings:
        earlier = standing.get(finding.requirement)
        if earlier is None or earlier.met:
            standing[finding.requirement] = finding
    return tuple(
        standing.get(requirement) or Finding(
            requirement, met=False, observed=f'not observed: {reason}', required=requirement.heading,
        )
        for requirement in _ORDER
    )


@dataclass(frozen=True)
class AgentHostReport:
    """One check of one host for one project: what it was held to, and every requirement's finding.

    ``gate_built`` is None when no gate was reached, and ``host_protocol`` when
    the host did not answer with one.
    """

    target: AgentHostTarget
    deployed: DeployedSha
    gate_checkout: str
    gate_built: bool | None
    own_protocol: ProtocolIdentity
    host_protocol: ProtocolIdentity | None
    observed_at: datetime
    findings: tuple[Finding, ...] = field(repr=False)

    def __post_init__(self) -> None:
        held = [finding.requirement for finding in self.findings]
        if held != list(_ORDER):
            missing = [str(requirement) for requirement in _ORDER if requirement not in held]
            raise ValueError(
                f'a report needs one finding per requirement in table order; '
                f'missing {missing}, got {[str(requirement) for requirement in held]}'
            )

    @property
    def ready(self) -> bool:
        return all(finding.met for finding in self.findings)

    @property
    def refusals(self) -> tuple[str, ...]:
        return tuple(
            f'{finding.requirement}: {finding.observed} (required: {finding.required})'
            for finding in self.findings if not finding.met
        )

    def to_dict(self) -> dict[str, Any]:
        grant, host = self.target.grant, self.target.host
        return {
            'host': self.target.name,
            'project': self.target.project_id,
            'machine_id': host.machine_id,
            'principal': host.principal,
            'grant': {'enabled': grant.enabled, 'roles': sorted(grant.roles), 'slots': grant.slots},
            'deployed': self.deployed.to_wire(),
            'gate': {'checkout': self.gate_checkout, 'built': self.gate_built},
            'protocol': {
                'workstation': self.own_protocol.model_dump(),
                'host': self.host_protocol.model_dump() if self.host_protocol else None,
            },
            'observed_at': self.observed_at.isoformat(),
            'ready': self.ready,
            'requirements': [
                {
                    'requirement': str(finding.requirement), 'heading': finding.requirement.heading,
                    'met': finding.met, 'observed': finding.observed, 'required': finding.required,
                }
                for finding in self.findings
            ],
        }

    def render(self) -> str:
        grant = self.target.grant
        built = {True: 'built now', False: 'already there', None: 'not reached'}[self.gate_built]
        flags = ' (the running code may differ from it)' if self.deployed.flagged else ''
        width = max(len(requirement) for requirement in _ORDER)
        rows = [
            f'{"ok" if finding.met else "UNMET":5}  {finding.requirement:{width}}  {finding.observed}'
            + ('' if finding.met else f' (required: {finding.required})')
            for finding in self.findings
        ]
        return '\n'.join([
            f'{self.target.name} for {self.target.project_id}: {"READY" if self.ready else "NOT READY"}',
            f'grant: {"enabled" if grant.enabled else "disabled"}, roles {", ".join(sorted(grant.roles))}, '
            f'at most {grant.slots} at once',
            f'factory commit: {self.deployed.sha}{flags}, gate {self.gate_checkout} {built}',
            *rows,
        ])
