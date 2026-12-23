"""What the offline lane and the code it runs agree on (plans/offline-lane-red-path-prd.md D7).

The lane (``orchestrator/src/orchestrator/offline_lane_runs.py``) and the code it runs, a probe
(``fused-memory/scripts/lane_dependency_probe.py``) or a test session (``fused-memory/tests/_fm_falkor_live.py``),
live in packages that cannot import each other.  They agree on the outage probe's exit status, the lane's
role variable, and the no-verdict exit status with the variable that announces the lane reads it.
"""

from collections.abc import Mapping
from typing import Final

OUTAGE_EXIT_STATUS: Final = 75
"""A probe exits this, with a first stdout line naming the dependency, when that dependency is unusable.

75 is sysexits' EX_TEMPFAIL, the codebase's backpressure code
(``orchestrator/scripts/warm-lane/warm-lane-disk-guard.sh``).
"""

LANE_ROLE_VARIABLE: Final = 'DF_VERIFY_ROLE'
OFFLINE_LANE_ROLE: Final = 'offline'
"""The value of ``LANE_ROLE_VARIABLE`` in every run the offline lane launches: detect, confirm and probe."""


def runs_under_offline_lane(environ: Mapping[str, str]) -> bool:
    return environ.get(LANE_ROLE_VARIABLE) == OFFLINE_LANE_ROLE


NO_VERDICT_EXIT_STATUS: Final = 77
"""A generic lane command's detect exits this, naming no test, when it chose not to run, so the pass saw nothing.

77 is the automake and meson test harnesses' skip status.  The lane reads it only from a generic
command's detect (``orchestrator/src/orchestrator/offline_lane_pass.py::run_pass``), and a command exits
it only when :func:`lane_reads_no_verdict` holds.
"""

NO_VERDICT_VARIABLE: Final = 'DF_LANE_READS_NO_VERDICT'
NO_VERDICT_READ: Final = '1'
"""The value of ``NO_VERDICT_VARIABLE`` in the environment of every generic detect run by a lane that reads
``NO_VERDICT_EXIT_STATUS``; every other run the lane launches has the variable removed.

A command therefore never exits that status to a lane, older or a confirm, that would read it as a red.
"""


def lane_reads_no_verdict(environ: Mapping[str, str]) -> bool:
    return environ.get(NO_VERDICT_VARIABLE) == NO_VERDICT_READ
