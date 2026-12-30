"""The contract of ``merge_lane/gate_measurement.py`` (PRD S7 C1 and C2, task 9136).

What a merge gate measured or why it could not, the one table that says what
an unmeasured arm means, and the reporter that records each one.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any, NoReturn

import pytest
from _merge_lane_fakes import FakeClock
from shared.run_events import EventType

from orchestrator.event_store import EventStore
from orchestrator.merge_lane.gate_measurement import (
    GATE_UNMEASURED_STORM_WINDOW_SECS,
    STDERR_TAIL_CHARS,
    UNMEASURED_POLICY,
    GateId,
    GateUnmeasuredReporter,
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


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', 'run-1')


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


def _reporter(
    store: EventStore | None,
    clock: FakeClock,
    *,
    policy: Mapping[ProbeId, OnUnmeasured] = UNMEASURED_POLICY,
) -> GateUnmeasuredReporter:
    return GateUnmeasuredReporter(event_store=store, policy=policy, clock=clock.monotonic)


def _failed(probe: ProbeId = ProbeId.drop_guard_merge_base) -> Unmeasurable:
    return Unmeasurable(probe, 'git merge-base failed', 1, 'fatal: bad object')


def _rows(store: EventStore) -> list[dict[str, Any]]:
    return store.fetch_events_by_type(EventType.merge_gate_unmeasured)


class _UnwritableStore(EventStore):
    """An event store whose every write raises."""

    def emit(self, *_: Any, **__: Any) -> NoReturn:
        raise OSError('events db unwritable')


@pytest.mark.parametrize('value', [['dropped.py'], None])
def test_a_measured_result_is_unwrapped_and_records_nothing(
    store: EventStore, clock: FakeClock, value: list[str] | None,
):
    assert _reporter(store, clock).settle(Measured(value), task_id='42') is value
    assert _rows(store) == []


def test_an_unmeasured_result_returns_its_disposition_and_writes_one_row(
    store: EventStore, clock: FakeClock,
):
    disposition = _reporter(store, clock).settle(_failed(), task_id='42')

    assert disposition is OnUnmeasured.pass_
    [row] = _rows(store)
    assert row['task_id'] == '42'
    assert row['phase'] == 'merge'
    assert row['data'] == {
        'gate': 'drop_guard',
        'probe': 'drop_guard.merge_base',
        'reason': 'git merge-base failed',
        'rc': 1,
        'stderr_tail': 'fatal: bad object',
        'disposition': 'pass',
        'window_count': 1,
    }


def test_the_window_count_is_per_gate_and_expires(store: EventStore, clock: FakeClock):
    reporter = _reporter(store, clock)

    reporter.settle(_failed(ProbeId.drop_guard_merge_base), task_id='1')
    reporter.settle(_failed(ProbeId.drop_guard_branch_diff), task_id='2')
    reporter.settle(_failed(ProbeId.equivalence_merge_base), task_id='3')
    clock.mono += GATE_UNMEASURED_STORM_WINDOW_SECS
    reporter.settle(_failed(ProbeId.drop_guard_merge_base), task_id='4')

    assert [row['data']['window_count'] for row in _rows(store)] == [1, 2, 1, 1]


def test_an_exception_arm_outside_any_task_is_recorded_with_nulls(
    store: EventStore, clock: FakeClock,
):
    raised = Unmeasurable(ProbeId.already_landed_wrapper, 'the check raised', None, '')

    _reporter(store, clock).settle(raised, task_id=None)

    [row] = _rows(store)
    assert row['task_id'] is None
    assert row['data']['rc'] is None


def test_an_injected_policy_decides_the_disposition(store: EventStore, clock: FakeClock):
    policy = {**UNMEASURED_POLICY, ProbeId.plan_files_touched_set: OnUnmeasured.flag}
    reporter = _reporter(store, clock, policy=policy)

    assert reporter.settle(
        _failed(ProbeId.plan_files_touched_set), task_id='42',
    ) is OnUnmeasured.flag
    [row] = _rows(store)
    assert row['data']['disposition'] == 'flag'


def test_a_reporter_refuses_an_incomplete_policy(store: EventStore, clock: FakeClock):
    with pytest.raises(ValueError, match='has no row'):
        _reporter(store, clock, policy={})


def test_a_failed_write_is_logged_and_the_disposition_still_returned(
    tmp_path: Path, clock: FakeClock, caplog: pytest.LogCaptureFixture,
):
    reporter = _reporter(_UnwritableStore(tmp_path / 'runs.db', 'run-1'), clock)

    with caplog.at_level(logging.WARNING):
        assert reporter.settle(_failed(), task_id='42') is OnUnmeasured.pass_

    assert any(
        record.levelno == logging.WARNING and 'drop_guard.merge_base' in record.getMessage()
        for record in caplog.records
    )


def test_a_reporter_without_an_event_store_still_returns_the_disposition(clock: FakeClock):
    assert _reporter(None, clock).settle(_failed(), task_id='42') is OnUnmeasured.pass_
