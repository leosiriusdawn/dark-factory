"""Constants the ladder-gate test files share: test_ladder_gates.py and test_ladder_gate_wiring.py."""

from __future__ import annotations

# The superseded_main_sweep carve-out class, as tests/test_authority.py shapes it.
SWEEP_EVIDENCE = (
    'Superseded by newer main-sweep escalation esc-main-sweep-b2c3d4e5f6a7-1; '
    'main advanced and verifies clean; swept SHA of this record is-ancestor '
    'of the clean tip.'
)

# An eval fixture task id, as tests/test_server_eval_lane.py names one.
EVAL_FIXTURE_ID = 'df_task_2430_adv_plan'
