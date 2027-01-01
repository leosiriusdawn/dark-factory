"""Whether what a trial proved about an agent host still holds.

A receipt names the protocol, the claude CLI and the approved files its trial
ran under. It is compared with this workstation's own, not with the host's:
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
from orchestrator.agent_trial_receipt import TrialReceipt, WorkstationRuntime
from orchestrator.agent_worker_profiles import profile_of_role

__all__ = ['IsQualified', 'RuntimeUnreadable', 'qualified_by', 'workstation_runtime']

logger = logging.getLogger(__name__)

IsQualified: TypeAlias = Callable[[AgentHostTarget, str], bool]
"""Whether a trial has qualified a host for a role."""


class RuntimeUnreadable(Exception):
    """This workstation cannot say what it runs, so nothing can be compared with it."""


def workstation_runtime(approved_files: Path, environ: Mapping[str, str]) -> WorkstationRuntime:
    """What this workstation runs now; raises ``RuntimeUnreadable`` naming what it could not read."""
    return _runtime(approved_files, read_cli_version(environ))


def qualified_by(trials: Sequence[TrialReceipt], *, environ: Mapping[str, str]) -> IsQualified:
    """Judge hosts by *trials*; one answer asks the claude CLI for its version at most once, and only if it must."""
    receipts = {
        (receipt.project_id, receipt.machine_id, receipt.principal, receipt.profile): receipt for receipt in trials}
    cli_version = functools.cache(functools.partial(read_cli_version, environ))

    def is_qualified(target: AgentHostTarget, role: str) -> bool:
        profile = profile_of_role(role)
        receipt = None if profile is None else receipts.get(
            (target.project_id, target.host.machine_id, target.host.principal, profile.name))
        if receipt is None:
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
    listing = json.dumps({name: file.model_dump() for name, file in approved.items()}, sort_keys=True)
    return WorkstationRuntime(
        protocol=protocol_identity(), cli_version=cli_version,
        approved_files=hashlib.sha256(listing.encode()).hexdigest())
