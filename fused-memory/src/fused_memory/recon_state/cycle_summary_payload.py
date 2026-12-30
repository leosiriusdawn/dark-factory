"""Decodes what a ``cycle_summary`` ledger row's payload records, for readers above and below reconciliation."""

from __future__ import annotations

import json

from fused_memory.models.reconciliation import StageAgentOutcome
from fused_memory.recon_state.recon_ledger import ReconLedgerRecord


def decode_cycle_summary_agent_outcome(record: ReconLedgerRecord) -> StageAgentOutcome | None:
    """Decode the ``agent_outcome`` that ``reconciliation/summary_pool.py::write_cycle_summary`` stamped on *record*.

    ``None`` means unrecorded: a legacy row without the key, an explicit
    ``None``, an unknown value, or a payload that does not decode to a JSON object.
    """
    try:
        payload = json.loads(record.payload_json)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    try:
        return StageAgentOutcome(payload.get('agent_outcome'))
    except ValueError:
        return None
