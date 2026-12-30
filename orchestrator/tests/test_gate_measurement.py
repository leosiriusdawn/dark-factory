"""The contract of ``merge_lane/gate_measurement.py`` (PRD S7 C1 and C2, task 9136).

What a merge gate measured or why it could not, the one table that says what
an unmeasured arm means, and the reporter that records each one.
"""

from __future__ import annotations

import pytest

from orchestrator.merge_lane.gate_measurement import (
    STDERR_TAIL_CHARS,
    UNMEASURED_POLICY,
    GateId,
    Measured,
    OnUnmeasured,
    ProbeId,
    Unmeasurable,
    validated_policy,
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


def test_a_policy_missing_a_probe_is_refused_by_name():
    policy = {
        probe: row for probe, row in UNMEASURED_POLICY.items()
        if probe is not ProbeId.equivalence_scoped_diff
    }

    with pytest.raises(ValueError, match='equivalence[.]scoped_diff'):
        validated_policy(policy)


def test_a_disposition_the_call_site_cannot_execute_is_refused():
    policy = {**UNMEASURED_POLICY, ProbeId.overlap_merge_base: OnUnmeasured.pass_}

    with pytest.raises(ValueError) as refused:
        validated_policy(policy)

    message = str(refused.value)
    assert 'overlap.merge_base' in message
    assert "'pass'" in message
    assert 'recheck' in message


def test_a_valid_policy_is_returned_as_a_copy():
    source = dict(UNMEASURED_POLICY)

    policy = validated_policy(source)
    assert policy == UNMEASURED_POLICY

    source[ProbeId.drop_guard_merge_base] = OnUnmeasured.flag
    assert policy == UNMEASURED_POLICY


def _probes_answering(disposition: OnUnmeasured) -> set[str]:
    return {probe.value for probe, row in UNMEASURED_POLICY.items() if row is disposition}


def test_the_shipped_directions():
    flag = {
        'drop_guard.delta_survival',
        'equivalence.delta_survival',
        'finalize.linearity',
        'plan_files.ls_tree',
        'plan_files.tree_listing',
        'plan_files.rename_pair',
        'plan_files.history',
        'plan_files.recheck_rev_parse_head',
    }
    recheck = {probe.value for probe in ProbeId if probe.gate is GateId.rebase_delta_overlap}

    assert _probes_answering(OnUnmeasured.flag) == flag
    assert _probes_answering(OnUnmeasured.recheck) == recheck
    assert _probes_answering(OnUnmeasured.pass_) == {p.value for p in ProbeId} - flag - recheck
