"""A fused-memory usage gate's per-process run id (fused_memory/utils/gate_recording.py).

That attaching a store after the stamp records the reserve_config row under the run id is
pinned through a real gate in fused-memory/tests/reconciliation/test_recon_usage_gate.py.
"""

from __future__ import annotations

import os
import re

from fused_memory.utils.gate_recording import mint_process_run_id


def test_a_process_run_id_is_its_prefix_the_utc_start_second_and_the_pid():
    assert re.fullmatch(rf'reconciliation-\d{{8}}T\d{{6}}Z-{os.getpid()}', mint_process_run_id('reconciliation'))
