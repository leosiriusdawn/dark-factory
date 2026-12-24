"""Sleep mode reconciliation system."""

from collections.abc import Mapping
from types import MappingProxyType

# Cap-wait sanity bound of the full-cycle stages (cli_stage_runner), which
# cycle_progress_alarm.py's stall floor also adds in. The non-cap reason to narrow the
# 14-day default: an in-flight full cycle holds the project's cycle loop and is what
# /health recon_busy reports. scripts/restart-fused-memory.sh's restart gate waits on
# recon_busy for at most RECON_GATE_TIMEOUT and then kills the cycle anyway, and the stall
# alarm's floor must exceed this bound to tell a parked stage from a wedged one. Expiry is
# a deferral, not a failure: harness.py::ReconciliationHarness._record_deferred_run
# restores the drained events and files no escalation, and a later cycle retries them.
# The judge and the targeted-verify agent loop hold none of that, so they keep
# invoke_with_cap_retry's default patience (task 14768).
RECONCILIATION_STAGE_CAP_WAIT_SANITY_SECS: float = 1800.0

# Recon CLI calls load no settings file, CLAUDE.md or memory index; why each switch
# exists: fused-memory/tests/reconciliation/test_recon_cli_context.py.
RECONCILIATION_CLI_SETTING_SOURCES: tuple[str, ...] = ()
RECONCILIATION_CLI_ENV_OVERRIDES: Mapping[str, str] = MappingProxyType({
    'CLAUDE_CODE_DISABLE_CLAUDE_MDS': '1',  # every CLAUDE.md, ancestor walk included
    'CLAUDE_CODE_DISABLE_AUTO_MEMORY': '1',  # MEMORY.md
    'DISABLE_AUTO_COMPACT': '1',  # compaction off
    'CLAUDE_CODE_FORCE_SESSION_PERSISTENCE': '1',  # transcripts kept
})
