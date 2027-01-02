"""Whether what a trial proved about an agent host still holds.

A receipt names the protocol, the claude CLI, the approved files and the
policy of the worker profile its trial ran under. They are compared with this
workstation's own, not with the host's:
``agent_bootstrap.py::ensure_agent_host`` refuses, before anything is sent, a
host that differs from this workstation in any of them. The factory commit is
not compared, because that would end every qualification at each deploy.

Contract: ``plans/remote-agent-workers-prd.md`` §2.
"""

from __future__ import annotations

import functools
import hashlib
import json
import logging
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TypeAlias

from orchestrator.agent_host_probe import (
    ApprovedFilesError,
    Unread,
    read_approved_files,
    read_cli_version,
)
from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.agent_protocol import protocol_identity
from orchestrator.agent_tool_policies import ToolsNotRelayed
from orchestrator.agent_trial_receipt import TrialReceipt, WorkstationRuntime
from orchestrator.agent_worker_profiles import WorkerProfile, profile_of_role
from orchestrator.session_mcp_registration import required_session_servers

__all__ = ['IsQualified', 'RuntimeUnreadable', 'policy_of', 'qualified_by', 'workstation_runtime']

logger = logging.getLogger(__name__)

IsQualified: TypeAlias = Callable[[AgentHostTarget, str], bool]
"""Whether a trial has qualified a host for a role."""


class RuntimeUnreadable(Exception):
    """This workstation cannot say what it runs, so nothing can be compared with it."""


def workstation_runtime(approved_files: Path, environ: Mapping[str, str]) -> WorkstationRuntime:
    """What this workstation runs now; raises ``RuntimeUnreadable`` naming what it could not read."""
    return _runtime(approved_files, read_cli_version(environ))


def policy_of(profile: WorkerProfile) -> str:
    """Digest of what *profile* lets its role call, say in a central tool call, read and return.

    Neither the prompt nor the order of a list is part of it, so a deploy that
    changes only those ends no qualification.
    """
    role = profile.role
    return _digest_of({
        'allowed_tools': sorted(role.allowed_tools), 'disallowed_tools': sorted(role.disallowed_tools),
        'required_mcp_servers': sorted(required_session_servers(role)),
        'inputs': sorted(profile.inputs), 'outputs': sorted(profile.outputs),
        'relayed': {
            f'{server}/{tool}': {
                'consequence': policy.consequence, 'arguments': dict(policy.arguments), 'metadata': dict(policy.metadata)}
            for server, policies in profile.relayed.items() for tool, policy in policies.items()},
    })


def qualified_by(trials: Sequence[TrialReceipt], *, environ: Mapping[str, str]) -> IsQualified:
    """Judge hosts by *trials*; one answer asks the claude CLI for its version at most once, and only if it must."""
    receipts = {
        (receipt.project_id, receipt.machine_id, receipt.principal, receipt.profile): receipt for receipt in trials}
    cli_version = functools.cache(functools.partial(read_cli_version, environ))

    def is_qualified(target: AgentHostTarget, role: str) -> bool:
        if (profile := profile_of_role(role)) is None:
            return False
        receipt = receipts.get((target.project_id, target.host.machine_id, target.host.principal, profile.name))
        if receipt is None:
            return False
        try:
            if receipt.profile_policy != policy_of(profile):
                return False
        except ToolsNotRelayed as unsupported:
            logger.warning('no host is qualified for role %s: %s', role, unsupported)
            return False
        try:
            return receipt.runtime == _runtime(Path(target.host.approved_files), cli_version())
        except RuntimeUnreadable as unreadable:
            logger.warning('the trial of %s on %s qualifies nothing now: %s', receipt.profile, target.name, unreadable)
            return False

    return is_qualified


def _runtime(approved_files: Path, cli_version: str | Unread) -> WorkstationRuntime:
    if isinstance(cli_version, Unread):
        raise RuntimeUnreadable(cli_version.reason)
    try:
        approved = read_approved_files(approved_files, only_approved=True)
    except ApprovedFilesError as exc:
        raise RuntimeUnreadable(str(exc)) from exc
    return WorkstationRuntime(
        protocol=protocol_identity(), cli_version=cli_version,
        approved_files=_digest_of({name: file.model_dump() for name, file in approved.items()}))


def _digest_of(facts: Mapping[str, object]) -> str:
    return hashlib.sha256(json.dumps(facts, sort_keys=True).encode()).hexdigest()
