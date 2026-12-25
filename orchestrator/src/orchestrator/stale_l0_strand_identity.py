"""The identities the two stale-L0 strand sweeps file their level-1 records under.

The startup strand sweep (harness.py::Harness._file_stale_l0_strand_escalation)
files under task_id STALE_L0_STRAND_SENTINEL, root_cause
STALE_L0_STRAND_ROOT_CAUSE and agent_role STALE_L0_STRAND_ROLE.

The mid-run surface sweep
(orchestrator/src/orchestrator/stale_l0_strands.py::StaleL0SurfaceSweep) files
under task_id STALE_L0_SURFACE_SENTINEL and agent_role STALE_L0_SURFACE_ROLE.

The auto-watcher's Q6 detector-rule table in skills/escalation-watcher-auto/SKILL.md
keys a rule on each sentinel.
"""

__all__ = [
    'STALE_L0_STRAND_ROLE',
    'STALE_L0_STRAND_ROOT_CAUSE',
    'STALE_L0_STRAND_SENTINEL',
    'STALE_L0_SURFACE_ROLE',
    'STALE_L0_SURFACE_SENTINEL',
]

STALE_L0_STRAND_SENTINEL = '__stale_l0_strand_sweep__'
STALE_L0_STRAND_ROOT_CAUSE = 'stale_l0_strand_sweep'
STALE_L0_STRAND_ROLE = 'harness-stale-l0-strand-sweep'

STALE_L0_SURFACE_SENTINEL = '__stale_l0_strand_surface__'
STALE_L0_SURFACE_ROLE = 'harness-stale-l0-strand-surface'
