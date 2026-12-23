"""How a fused-memory usage gate starts recording its account events to a CostStore.

The curator gate (fused_memory/server/main.py::_setup_curator_usage_gate) and the reconciliation
gate (fused_memory/reconciliation/harness.py::build_reconciliation_usage_gate) both record to the
process's invocations store, each under its own per-process run id.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from shared.cost_store import CostStore
    from shared.usage_gate import UsageGate


def mint_process_run_id(prefix: str) -> str:
    """A readable per-process run id: a fused-memory restart is a run boundary."""
    return f'{prefix}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{os.getpid()}'


def attach_recording_store(gate: UsageGate, store: CostStore, run_id: str) -> None:
    """Stamp *gate* with *run_id*, then attach *store*.

    Attaching records the gate's reserve_config row, which carries the run key only when the
    stamp came first.
    """
    gate.run_id = run_id
    gate.attach_cost_store(store)
