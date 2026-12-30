"""The contract of ``merge_lane/gate_measurement.py`` (PRD S7 C1 and C2, task 9136).

What a merge gate measured or why it could not, the one table that says what
an unmeasured arm means, and the reporter that records each one.
"""

from __future__ import annotations

import pytest

from orchestrator.merge_lane.gate_measurement import (
    STDERR_TAIL_CHARS,
    GateId,
    Measured,
    ProbeId,
    Unmeasurable,
)


@pytest.mark.parametrize(('wire_value', 'gate'), [
    ('drop_guard.merge_base', GateId.drop_guard),
    ('equivalence.main_diff', GateId.post_merge_equivalence),
    ('finalize.linearity', GateId.finalize),
    ('pyright.timeout', GateId.post_merge_pyright),
    ('overlap.onto_diff', GateId.rebase_delta_overlap),
    ('already_landed.count', GateId.already_landed),
    ('plan_files.touched_set', GateId.plan_files_touched),
])
def test_a_probe_names_its_gate(wire_value: str, gate: GateId):
    assert ProbeId(wire_value).gate is gate


def test_a_long_stderr_keeps_only_its_tail():
    tail = 'T' * STDERR_TAIL_CHARS

    failed = Unmeasurable(ProbeId.drop_guard_merge_base, 'merge-base failed', 128, 'head ' + tail)

    assert STDERR_TAIL_CHARS == 400
    assert failed.stderr == tail


def test_a_short_stderr_is_kept_without_its_surrounding_whitespace():
    failed = Unmeasurable(
        ProbeId.drop_guard_merge_base, 'merge-base failed', 128, 'fatal: bad\nobject\n',
    )

    assert failed.stderr == 'fatal: bad\nobject'


def test_a_measured_negative_is_not_a_failed_measurement():
    assert Measured(None).measured is True
    assert Unmeasurable(ProbeId.drop_guard_merge_base, 'failed', None, '').measured is False
