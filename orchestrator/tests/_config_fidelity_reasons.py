"""Why a config read cannot decide a verify's verdict on any role: the reasons both config-fidelity tables share."""
from __future__ import annotations

FAN_OUT_CAP = 'A fan-out cap: it bounds how many module verifies run at once, never which ones run.'
ADMISSION = 'Verify admission scheduling: it decides when a run starts and at what priority, never what it selects.'
CGROUP_SHAPING = 'cgroup CPU shaping: it weights the run against other work and leaves its commands alone.'
CGROUP_MEMORY_LIMITS = (
    'cgroup memory limits: MemoryHigh only slows a run and a MemoryMax kill leaves a killed leg '
    'with no passing verdict, so no value turns a failing verify green.'
)
