"""What a trial proved about one agent host: the record the journal keeps of it.

Whether a receipt still holds is ``agent_qualification.py``'s question.
"""

from __future__ import annotations

import uuid

from pydantic import AwareDatetime, Field

from orchestrator.agent_execution import ContractRecord, NonBlank, ProtocolIdentity, Sha256Hex

__all__ = ['TrialReceipt', 'WorkstationRuntime']


class WorkstationRuntime(ContractRecord):
    """What this workstation runs of the things an agent host has to match before it gets an attempt."""

    protocol: ProtocolIdentity
    cli_version: NonBlank
    approved_files: Sha256Hex
    """Digest of the approved hook and instruction files."""


class TrialReceipt(ContractRecord):
    """One successful trial: where it ran, under what, and the attempt that shows it."""

    project_id: NonBlank
    host: NonBlank
    """What the roster called the machine then."""
    machine_id: NonBlank
    principal: NonBlank
    profile: NonBlank
    """The worker profile it ran (``agent_worker_profiles.py``)."""
    profile_policy: Sha256Hex
    """Digest of what that profile let the role do then (``agent_qualification.py::policy_of``)."""
    runtime: WorkstationRuntime
    request_id: uuid.UUID
    session_id: NonBlank
    account_name: NonBlank
    cost_usd: float = Field(ge=0)
    qualified_at: AwareDatetime
