"""The contract of ``merge_lane/gate_measurement.py`` (PRD S7 C1 and C2, task 9136).

What a merge gate measured or why it could not, the one table that says what
an unmeasured arm means, and the reporter that records each one.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, NoReturn

import pytest
from _merge_lane_fakes import FakeClock, make_lane
from escalation.categories import EscalationCategory
from escalation.filing import SentinelSubject, subject_for
from escalation.models import Sentinel
from escalation.queue import EscalationQueue
from shared.run_events import EventType

from orchestrator.config import GitConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.gate_measurement import (
    GATE_UNMEASURED_STORM_THRESHOLD,
    GATE_UNMEASURED_STORM_WINDOW_SECS,
    STDERR_TAIL_CHARS,
    UNMEASURED_POLICY,
    GateId,
    GateSettler,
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
    ('already_landed.effect', GateId.already_landed),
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


@pytest.mark.parametrize(('probe', 'refused_row', 'supported'), [
    (ProbeId.overlap_merge_base, OnUnmeasured.pass_, 'recheck'),
    (ProbeId.pyright_timeout, OnUnmeasured.flag, 'pass'),
])
def test_a_disposition_the_call_site_cannot_execute_is_refused(
    probe: ProbeId, refused_row: OnUnmeasured, supported: str,
):
    policy = {**UNMEASURED_POLICY, probe: refused_row}

    with pytest.raises(ValueError) as refused:
        validated_policy(policy)

    message = str(refused.value)
    assert probe.value in message
    assert repr(refused_row.value) in message
    assert repr(supported) in message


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
    escalations: EscalationQueue | None = None,
    policy: Mapping[ProbeId, OnUnmeasured] = UNMEASURED_POLICY,
) -> GateUnmeasuredReporter:
    return GateUnmeasuredReporter(
        event_store=store, escalations=escalations, policy=policy, clock=clock.monotonic,
    )


def _failed(probe: ProbeId = ProbeId.drop_guard_merge_base) -> Unmeasurable:
    return Unmeasurable(probe, 'merge-base failed', 1, 'fatal: bad object')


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
        'reason': 'merge-base failed',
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


def _settler(
    store: EventStore, clock: FakeClock, unmeasured: Sequence[GateId] = (),
) -> GateSettler:
    return GateSettler(_reporter(store, clock), task_id='42', unmeasured=unmeasured)


def test_a_settled_measurement_leaves_no_gate_unmeasured(store: EventStore, clock: FakeClock):
    settler = _settler(store, clock)

    assert settler.settle(Measured(['dropped.py'])) == ['dropped.py']

    assert settler.unmeasured == ()
    assert _rows(store) == []


def test_a_settled_failure_is_recorded_under_the_merges_task_and_remembered(
    store: EventStore, clock: FakeClock,
):
    settler = _settler(store, clock)

    assert settler.settle(_failed(ProbeId.drop_guard_delta_survival)) is OnUnmeasured.flag

    assert settler.unmeasured == (GateId.drop_guard,)
    [row] = _rows(store)
    assert row['task_id'] == '42'
    assert row['data']['probe'] == 'drop_guard.delta_survival'


def test_each_unmeasured_gate_is_listed_once_in_first_failure_order(
    store: EventStore, clock: FakeClock,
):
    settler = _settler(store, clock)

    for probe in (
        ProbeId.pyright_infra,
        ProbeId.drop_guard_merge_base,
        ProbeId.pyright_timeout,
    ):
        settler.settle(_failed(probe))

    assert settler.unmeasured == (GateId.post_merge_pyright, GateId.drop_guard)
    assert len(_rows(store)) == 3


def test_gates_carried_in_come_first_and_are_not_repeated(store: EventStore, clock: FakeClock):
    settler = _settler(store, clock, unmeasured=(GateId.post_merge_pyright,))

    settler.settle(_failed(ProbeId.drop_guard_merge_base))
    settler.settle(_failed(ProbeId.pyright_infra))

    assert settler.unmeasured == (GateId.post_merge_pyright, GateId.drop_guard)


_OVER_THRESHOLD = GATE_UNMEASURED_STORM_THRESHOLD + 1
_DROP_GUARD_STORM = '__merge_gate_unmeasured_storm__:drop_guard'
_EQUIVALENCE_STORM = '__merge_gate_unmeasured_storm__:post_merge_equivalence'


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


class _UnsubmittableQueue(EscalationQueue):
    """An escalation queue that reads but cannot be written."""

    def submit(self, *_: Any, **__: Any) -> NoReturn:
        raise OSError('escalation store unwritable')


class _UnreadableQueue(EscalationQueue):
    """An escalation queue that cannot be read."""

    def has_open_l1(self, *_: Any, **__: Any) -> NoReturn:
        raise OSError('escalation store unreadable')


def _settle_times(
    reporter: GateUnmeasuredReporter, times: int,
    probe: ProbeId = ProbeId.drop_guard_merge_base,
) -> None:
    for number in range(times):
        reporter.settle(_failed(probe), task_id=str(number))


def _pending_ids(queue: EscalationQueue) -> list[str]:
    return sorted(record.task_id for record in queue.get_pending())


def test_exceeding_the_threshold_files_one_l1_per_gate(
    store: EventStore, clock: FakeClock, queue: EscalationQueue,
):
    reporter = _reporter(store, clock, escalations=queue)

    _settle_times(reporter, GATE_UNMEASURED_STORM_THRESHOLD)
    assert queue.get_pending() == []

    latest = Unmeasurable(
        ProbeId.drop_guard_rename_pairs, 'git diff failed', 128, 'fatal: unable to read tree',
    )
    reporter.settle(latest, task_id='42')
    [record] = queue.get_pending()
    assert record.task_id == _DROP_GUARD_STORM
    assert record.level == 1
    assert record.severity == 'blocking'
    assert record.category == EscalationCategory.MERGE_GATE_UNMEASURED_STORM
    assert 'drop_guard.rename_pairs' in record.detail
    assert 'fatal: unable to read tree' in record.detail

    _settle_times(reporter, 1)
    assert _pending_ids(queue) == [_DROP_GUARD_STORM]

    _settle_times(reporter, _OVER_THRESHOLD, ProbeId.equivalence_merge_base)
    assert _pending_ids(queue) == [_DROP_GUARD_STORM, _EQUIVALENCE_STORM]
    assert len(_rows(store)) == _OVER_THRESHOLD + 1 + _OVER_THRESHOLD


def test_the_storm_is_filed_about_a_registered_sentinel(
    store: EventStore, clock: FakeClock, queue: EscalationQueue,
):
    _settle_times(_reporter(store, clock, escalations=queue), _OVER_THRESHOLD)

    [record] = queue.get_pending()
    assert subject_for(record.task_id) == SentinelSubject(
        Sentinel.MERGE_GATE_UNMEASURED_STORM, 'drop_guard',
    )


def test_failures_too_sparse_to_fill_a_window_file_nothing(
    store: EventStore, clock: FakeClock, queue: EscalationQueue,
):
    reporter = _reporter(store, clock, escalations=queue)

    for _ in range(_OVER_THRESHOLD):
        _settle_times(reporter, 1)
        clock.mono += GATE_UNMEASURED_STORM_WINDOW_SECS / GATE_UNMEASURED_STORM_THRESHOLD

    assert len(_rows(store)) == _OVER_THRESHOLD
    assert queue.get_pending() == []


def test_a_storm_outliving_its_resolved_l1_files_another(
    store: EventStore, clock: FakeClock, queue: EscalationQueue,
):
    reporter = _reporter(store, clock, escalations=queue)
    _settle_times(reporter, _OVER_THRESHOLD)
    [first] = queue.get_pending()
    queue.resolve(first.id, 'git repaired')

    _settle_times(reporter, 1)

    [second] = queue.get_pending()
    assert second.task_id == _DROP_GUARD_STORM
    assert second.id != first.id


@pytest.mark.parametrize('broken_queue', [_UnsubmittableQueue, _UnreadableQueue])
def test_a_failed_filing_is_logged_and_the_disposition_still_returned(
    tmp_path: Path, store: EventStore, clock: FakeClock, caplog: pytest.LogCaptureFixture,
    broken_queue: type[EscalationQueue],
):
    reporter = _reporter(store, clock, escalations=broken_queue(tmp_path / 'broken'))
    _settle_times(reporter, GATE_UNMEASURED_STORM_THRESHOLD)

    with caplog.at_level(logging.WARNING):
        assert reporter.settle(_failed(), task_id='42') is OnUnmeasured.pass_

    assert any(
        record.levelno == logging.WARNING and _DROP_GUARD_STORM in record.getMessage()
        for record in caplog.records
    )


def test_a_storm_with_nowhere_to_file_still_returns_the_disposition(
    store: EventStore, clock: FakeClock,
):
    reporter = _reporter(store, clock, escalations=None)
    _settle_times(reporter, GATE_UNMEASURED_STORM_THRESHOLD)

    assert reporter.settle(_failed(), task_id='42') is OnUnmeasured.pass_


def test_a_lane_settles_through_one_reporter_on_its_own_store_queue_and_clock(
    tmp_path: Path, store: EventStore, clock: FakeClock, queue: EscalationQueue,
):
    lane = make_lane(
        GitOps(GitConfig(), tmp_path / 'repo'), asyncio.Queue(),
        event_store=store, escalation_queue=queue, clock=clock,
    )
    reporter = lane.gate_reporter
    assert lane.gate_reporter is reporter

    _settle_times(reporter, GATE_UNMEASURED_STORM_THRESHOLD)
    assert reporter.settle(_failed(), task_id='42') is OnUnmeasured.pass_

    assert len(_rows(store)) == _OVER_THRESHOLD
    assert _pending_ids(queue) == [_DROP_GUARD_STORM]

    clock.mono += GATE_UNMEASURED_STORM_WINDOW_SECS
    _settle_times(reporter, 1)
    assert _rows(store)[-1]['data']['window_count'] == 1


def test_a_lane_without_a_store_or_a_queue_still_settles(tmp_path: Path):
    lane = make_lane(GitOps(GitConfig(), tmp_path / 'repo'), asyncio.Queue())

    assert lane.gate_reporter.settle(_failed(), task_id='42') is OnUnmeasured.pass_
