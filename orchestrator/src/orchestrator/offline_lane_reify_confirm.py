"""reify's ``--confirm-failed`` exit statuses, and how the ids its numeric confirm prints become failure records.

The contract's home is reify ``scripts/reify_verify/confirm.py`` (module docstring, reify task 12226).
``offline_lane_runs.py`` reads the printed ids into a run record; ``offline_lane_confirm.py`` reads the
exits, the refusal line and the outcome record.
"""

from __future__ import annotations

from typing import Final

from orchestrator.offline_lane_records import FailureRecord

# 'Still-failing ids printed, one per line.'
NUMERIC_CONFIRM_IDS_EXIT: Final = 100
# A refusal, or a verify.sh usage error: only the ``confirm refused:`` line tells them apart.
NUMERIC_CONFIRM_REFUSED_EXIT: Final = 64
# The first line of a test reify's confirm printed as still failing: its nextest output goes to reify's own log.
UNREPORTED_KIND_LINE: Final = "still failing in reify's confirm, which reports no failure kind"


def printed_failures(text: str, returncode: int) -> tuple[FailureRecord, ...]:
    """One record per id reify's numeric confirm printed in *text*; none unless it ended by NUMERIC_CONFIRM_IDS_EXIT.

    The ids are the non-blank lines, stripped. Each record's first line is UNREPORTED_KIND_LINE,
    which is no harness timeout, so a recovery reproduced by the confirm keeps its debt.
    """
    if returncode != NUMERIC_CONFIRM_IDS_EXIT:
        return ()
    return tuple(
        FailureRecord(line.strip(), 'failed', UNREPORTED_KIND_LINE) for line in text.splitlines() if line.strip()
    )
