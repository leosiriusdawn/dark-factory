"""The merge-chain round records: round trip, construction invariants, decode errors.

plans/merge-chain-visibility-prd.md §8.1. A round is minted when a deep chain
is planned and settled once at its exit; every record survives the wire, and a
record that breaks I2-I4 cannot be built, so a decoded record obeys them too.
"""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

import pytest

from shared.merge_chain import (
    ChainAudit,
    ChainFault,
    ChainFinal,
    ChainMember,
    ChainOutcome,
    ChainRecordError,
    ChainRecordRejected,
    ChainRoundSettled,
    ChainRoundStarted,
    ChainStop,
    ChainViolationKind,
    MemberFinal,
    MemberKind,
    audit_round_records,
    check_settle_covers_round,
)
from shared.merge_evidence import NoEvidence

_OWNER = ChainMember('r-0', 't-0', MemberKind.NEW)
_LINKS = (
    ChainMember('r-1', 't-1', MemberKind.NEW),
    ChainMember('r-2', 't-2', MemberKind.CLEARED),
    ChainMember('r-3', 't-3', MemberKind.NEW),
)
_MEMBERS = (_OWNER, *_LINKS)
_IDS = tuple(m.request_id for m in _MEMBERS)


def _started(**changes: Any) -> ChainRoundStarted:
    base = ChainRoundStarted(
        chain_id='ch-1',
        owner=_OWNER,
        members=_MEMBERS,
        tip_budget_deadline_ts=100.0,
        lifetime_deadline_ts=400.0,
    )
    return replace(base, **changes)


def _finals(*finals: MemberFinal, ids: tuple[str, ...] = _IDS) -> tuple[ChainFinal, ...]:
    return tuple(ChainFinal(rid, final) for rid, final in zip(ids, finals, strict=True))


_ALL_RESTORED = _finals(*([MemberFinal.RESTORED] * 4))
_ALL_LANDED = _finals(*([MemberFinal.LANDED] * 4))
_ALL_NOT_BUILT = _finals(*([MemberFinal.NOT_BUILT] * 4))


def _settled(**fields: Any) -> ChainRoundSettled:
    values: dict[str, Any] = {
        'chain_id': 'ch-1',
        'outcome': ChainOutcome.TIP_RED,
        'built': 4,
        'truncated_reason': None,
        'landed': 0,
        'stop': None,
        'cancel_cause': None,
        'fault': None,
        'no_evidence': None,
        'observation_id': 'obs-1',
        'vouched_by': None,
        'finals': _ALL_RESTORED,
    }
    values.update(fields)
    return ChainRoundSettled(**values)


def _over_json(data: dict[str, Any]) -> dict[str, Any]:
    return json.loads(json.dumps(data))


# --- round trip -------------------------------------------------------------


def test_member_round_trips() -> None:
    data = _LINKS[1].to_event_data()
    assert data == {'request_id': 'r-2', 'task_id': 't-2', 'kind': 'cleared'}
    assert ChainMember.from_event_data(_over_json(data)) == _LINKS[1]


def test_round_started_round_trips() -> None:
    started = _started()
    data = started.to_event_data()
    assert data['owner'] == {'request_id': 'r-0', 'task_id': 't-0', 'kind': 'new'}
    assert [m['request_id'] for m in data['members']] == list(_IDS)
    assert ChainRoundStarted.from_event_data(_over_json(data)) == started


def test_final_round_trips() -> None:
    final = ChainFinal('r-1', MemberFinal.NOT_BUILT)
    assert final.to_event_data() == {'request_id': 'r-1', 'final': 'not_built'}
    assert ChainFinal.from_event_data(_over_json(final.to_event_data())) == final


@pytest.mark.parametrize(
    'settled',
    [
        _settled(),
        _settled(
            outcome=ChainOutcome.TIP_NO_EVIDENCE,
            no_evidence=NoEvidence.TIMED_OUT,
            truncated_reason='chain_cap',
            built=3,
            finals=_finals(*([MemberFinal.RESTORED] * 3), MemberFinal.NOT_BUILT),
        ),
        _settled(
            outcome=ChainOutcome.LANDED_PREFIX,
            landed=2,
            stop=ChainStop.CAS_NOT_ADVANCED,
            vouched_by='r-x',
            finals=_finals(
                MemberFinal.LANDED, MemberFinal.LANDED, MemberFinal.RESTORED, MemberFinal.RESTORED
            ),
        ),
        _settled(outcome=ChainOutcome.CANCELLED, cancel_cause='cascade'),
        _settled(outcome=ChainOutcome.HEAD_NOT_LANDED, fault=ChainFault.GATE_RED),
        _settled(outcome=ChainOutcome.VOIDED_AT_ADOPTION, observation_id='obs-2'),
    ],
)
def test_round_settled_round_trips(settled: ChainRoundSettled) -> None:
    data = settled.to_event_data()
    assert data['outcome'] == settled.outcome.value
    assert ChainRoundSettled.from_event_data(_over_json(data)) == settled


def test_settled_wire_values_are_enum_values() -> None:
    data = _settled(
        outcome=ChainOutcome.LANDED_PREFIX,
        landed=1,
        stop=ChainStop.HEAD_LANDED_BY_SUCCESSOR,
        finals=_finals(MemberFinal.LANDED, *([MemberFinal.RESTORED] * 3)),
    ).to_event_data()
    assert data['outcome'] == 'landed_prefix'
    assert data['stop'] == 'head_landed_by_successor'
    assert data['finals'][0] == {'request_id': 'r-0', 'final': 'landed'}
    tip = _settled(outcome=ChainOutcome.TIP_NO_EVIDENCE, no_evidence=NoEvidence.INFRA).to_event_data()
    assert tip['no_evidence'] == 'infra'
    aborted = _settled(outcome=ChainOutcome.ABORTED, fault=ChainFault.VERIFY_RAISED).to_event_data()
    assert aborted['fault'] == 'verify_raised'


def test_record_rejected_round_trips() -> None:
    rejected = ChainRecordRejected(
        record_type='merge_chain_round_settled',
        chain_id='ch-1',
        field='landed',
        value='3',
        error='landed=3: ...',
    )
    data = rejected.to_event_data()
    assert data['field'] == 'landed'
    assert ChainRecordRejected.from_event_data(_over_json(data)) == rejected
    unminted = replace(rejected, chain_id=None)
    assert ChainRecordRejected.from_event_data(_over_json(unminted.to_event_data())) == unminted


# --- construction invariants --------------------------------------------------


def _assert_names(excinfo: pytest.ExceptionInfo[ValueError], field: str, value: str) -> None:
    message = str(excinfo.value)
    assert field in message, message
    assert value in message, message


def test_i2_members_must_start_with_the_owner() -> None:
    with pytest.raises(ValueError) as excinfo:
        _started(members=(_LINKS[0], _OWNER, *_LINKS[1:]))
    _assert_names(excinfo, 'members', 'r-1')


def test_i2_member_request_ids_are_distinct() -> None:
    with pytest.raises(ValueError) as excinfo:
        _started(members=(_OWNER, _LINKS[0], _LINKS[0]))
    _assert_names(excinfo, 'members', 'r-1')


def test_i2_a_round_has_at_least_two_members() -> None:
    with pytest.raises(ValueError) as excinfo:
        _started(members=(_OWNER,))
    _assert_names(excinfo, 'members', '1')


def test_i3_finals_name_each_member_once() -> None:
    twice = (*_ALL_RESTORED, ChainFinal('r-1', MemberFinal.RESTORED))
    with pytest.raises(ValueError) as excinfo:
        _settled(finals=twice)
    _assert_names(excinfo, 'finals', 'r-1')


def test_i3_finals_cover_every_planned_member() -> None:
    settled = _settled(finals=_ALL_RESTORED[:3])
    with pytest.raises(ValueError) as excinfo:
        check_settle_covers_round(_started(), settled)
    _assert_names(excinfo, 'finals', 'r-3')
    check_settle_covers_round(_started(), _settled())


def test_i3_finals_name_no_stranger() -> None:
    stranger = (*_ALL_RESTORED[:3], ChainFinal('r-9', MemberFinal.RESTORED))
    with pytest.raises(ValueError) as excinfo:
        check_settle_covers_round(_started(), _settled(finals=stranger))
    _assert_names(excinfo, 'finals', 'r-9')


def test_i3_landed_counts_landed_finals() -> None:
    with pytest.raises(ValueError) as excinfo:
        _settled(
            outcome=ChainOutcome.LANDED_WHOLE,
            landed=3,
            finals=_ALL_LANDED,
        )
    _assert_names(excinfo, 'landed', '3')


def test_i3_built_is_not_less_than_landed() -> None:
    with pytest.raises(ValueError) as excinfo:
        _settled(
            outcome=ChainOutcome.LANDED_PREFIX,
            built=1,
            landed=2,
            stop=ChainStop.LINK_RAISED,
            finals=_finals(
                MemberFinal.LANDED, MemberFinal.LANDED, MemberFinal.NOT_BUILT, MemberFinal.NOT_BUILT
            ),
        )
    _assert_names(excinfo, 'built', '1')


def _declined(**changes: Any) -> ChainRoundSettled:
    fields: dict[str, Any] = {
        'outcome': ChainOutcome.BUILD_DECLINED,
        'built': None,
        'observation_id': None,
        'finals': _ALL_NOT_BUILT,
    }
    fields.update(changes)
    return _settled(**fields)


def test_i4_build_declined_valid() -> None:
    assert _declined().outcome is ChainOutcome.BUILD_DECLINED


@pytest.mark.parametrize(
    ('changes', 'field', 'value'),
    [
        ({'built': 2}, 'built', '2'),
        (
            {'finals': _finals(MemberFinal.RESTORED, *([MemberFinal.NOT_BUILT] * 3))},
            'finals',
            'restored',
        ),
        ({'observation_id': 'obs-9'}, 'observation_id', 'obs-9'),
    ],
)
def test_i4_build_declined_clauses(changes: dict[str, Any], field: str, value: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        _declined(**changes)
    _assert_names(excinfo, field, value)


def test_i4_landed_whole_lands_everything_built() -> None:
    with pytest.raises(ValueError) as excinfo:
        _settled(
            outcome=ChainOutcome.LANDED_WHOLE,
            landed=3,
            finals=_finals(*([MemberFinal.LANDED] * 3), MemberFinal.RESTORED),
        )
    _assert_names(excinfo, 'landed', '3')


@pytest.mark.parametrize(
    ('landed', 'stop', 'field', 'value'),
    [
        (0, ChainStop.CAS_NOT_ADVANCED, 'landed', '0'),
        (4, ChainStop.CAS_NOT_ADVANCED, 'landed', '4'),
        (2, None, 'stop', 'None'),
    ],
)
def test_i4_landed_prefix_clauses(
    landed: int, stop: ChainStop | None, field: str, value: str
) -> None:
    finals = _finals(
        *([MemberFinal.LANDED] * landed), *([MemberFinal.RESTORED] * (4 - landed))
    )
    with pytest.raises(ValueError) as excinfo:
        _settled(outcome=ChainOutcome.LANDED_PREFIX, landed=landed, stop=stop, finals=finals)
    _assert_names(excinfo, field, value)


_UNLANDED_OUTCOMES = {
    ChainOutcome.TIP_RED: {},
    ChainOutcome.TIP_NO_EVIDENCE: {'no_evidence': NoEvidence.TIMED_OUT},
    ChainOutcome.VOIDED_AT_ADOPTION: {},
    ChainOutcome.HEAD_NOT_LANDED: {'fault': ChainFault.CAS_EXHAUSTED},
    ChainOutcome.CANCELLED: {'cancel_cause': 'cascade'},
    ChainOutcome.ABORTED: {'fault': ChainFault.VERIFY_RAISED},
    ChainOutcome.SHUTDOWN: {},
}


@pytest.mark.parametrize('outcome', list(_UNLANDED_OUTCOMES))
def test_i4_unlanded_outcomes_land_nothing(outcome: ChainOutcome) -> None:
    extra = _UNLANDED_OUTCOMES[outcome]
    assert _settled(outcome=outcome, **extra).landed == 0
    with pytest.raises(ValueError) as excinfo:
        _settled(
            outcome=outcome,
            landed=1,
            finals=_finals(MemberFinal.LANDED, *([MemberFinal.RESTORED] * 3)),
            **extra,
        )
    _assert_names(excinfo, 'landed', '1')


@pytest.mark.parametrize(
    'fields',
    [
        {'outcome': ChainOutcome.CANCELLED},
        {'outcome': ChainOutcome.TIP_RED, 'cancel_cause': 'cascade'},
    ],
)
def test_i4_cancel_cause_iff_cancelled(fields: dict[str, Any]) -> None:
    with pytest.raises(ValueError) as excinfo:
        _settled(**fields)
    _assert_names(excinfo, 'cancel_cause', str(fields.get('cancel_cause')))


@pytest.mark.parametrize(
    'fields',
    [
        {'outcome': ChainOutcome.ABORTED},
        {'outcome': ChainOutcome.HEAD_NOT_LANDED},
        {'outcome': ChainOutcome.SHUTDOWN, 'fault': ChainFault.UNATTRIBUTED},
    ],
)
def test_i4_fault_iff_aborted_or_head_not_landed(fields: dict[str, Any]) -> None:
    with pytest.raises(ValueError) as excinfo:
        _settled(**fields)
    fault = fields.get('fault')
    _assert_names(excinfo, 'fault', 'None' if fault is None else fault.value)


def test_i4_stop_only_with_landed_prefix() -> None:
    with pytest.raises(ValueError) as excinfo:
        _settled(outcome=ChainOutcome.TIP_RED, stop=ChainStop.LINK_RAISED)
    _assert_names(excinfo, 'stop', 'link_raised')


def test_i4_no_evidence_only_with_tip_no_evidence() -> None:
    with pytest.raises(ValueError) as excinfo:
        _settled(outcome=ChainOutcome.TIP_RED, no_evidence=NoEvidence.INFRA)
    _assert_names(excinfo, 'no_evidence', 'infra')


@pytest.mark.parametrize(
    'fields',
    [
        {'outcome': ChainOutcome.CANCELLED, 'cancel_cause': 'operator_halt'},
        {'outcome': ChainOutcome.ABORTED, 'fault': ChainFault.VERIFY_RAISED},
    ],
)
def test_i4_observation_id_kept_on_cancelled_and_aborted(fields: dict[str, Any]) -> None:
    assert _settled(observation_id='obs-7', **fields).observation_id == 'obs-7'


# --- I5: unknown wire values --------------------------------------------------


def _settled_wire() -> dict[str, Any]:
    return _over_json(_settled().to_event_data())


def _with(data: dict[str, Any], path: tuple[str | int, ...], value: str) -> dict[str, Any]:
    target: Any = data
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return data


@pytest.mark.parametrize(
    ('decode', 'data', 'path', 'value', 'field'),
    [
        (ChainRoundSettled.from_event_data, _settled_wire, ('outcome',), 'teleported', 'outcome'),
        (ChainRoundSettled.from_event_data, _settled_wire, ('stop',), 'wandered', 'stop'),
        (ChainRoundSettled.from_event_data, _settled_wire, ('fault',), 'gremlins', 'fault'),
        (
            ChainRoundSettled.from_event_data,
            _settled_wire,
            ('finals', 1, 'final'),
            'evaporated',
            'finals[1].final',
        ),
        (
            ChainRoundStarted.from_event_data,
            lambda: _over_json(_started().to_event_data()),
            ('members', 2, 'kind'),
            'borrowed',
            'members[2].kind',
        ),
    ],
)
def test_i5_unknown_enum_value_raises_chain_record_error(
    decode: Any, data: Any, path: tuple[str | int, ...], value: str, field: str
) -> None:
    with pytest.raises(ChainRecordError) as excinfo:
        decode(_with(data(), path, value))
    assert excinfo.value.field == field
    assert excinfo.value.value == value
    assert isinstance(excinfo.value, ValueError)


# --- audit_round_records -------------------------------------------------------


class _Rows:
    """Event rows shaped as orchestrator.event_store.EventStore's fetches return them."""

    def __init__(self) -> None:
        self._next_id = 0

    def row(self, data: dict[str, Any], *, task_id: str = 't-0', run_id: str = 'run-1') -> dict[str, Any]:
        self._next_id += 1
        return {
            'id': self._next_id,
            'timestamp': f'2026-12-27T00:00:{self._next_id:02d}+00:00',
            'run_id': run_id,
            'task_id': task_id,
            'data': _over_json(data),
        }

    def started(self, chain_id: str = 'ch-1', **kw: Any) -> dict[str, Any]:
        return self.row(_started(chain_id=chain_id).to_event_data(), **kw)

    def settled(self, chain_id: str = 'ch-1', **fields: Any) -> dict[str, Any]:
        return self.row(_settled(chain_id=chain_id, **fields).to_event_data())

    def verify(self, *, chain_items: int, chain_id: str | None, **kw: Any) -> dict[str, Any]:
        return self.row({'chain_items': chain_items, 'chain_id': chain_id, 'passed': False}, **kw)

    def finalized(self, **kw: Any) -> dict[str, Any]:
        return self.row({'outcome': 'done'}, **kw)


def _audit(
    *,
    started: list[dict[str, Any]] | None = None,
    settled: list[dict[str, Any]] | None = None,
    rejected: list[dict[str, Any]] | None = None,
    merge_verify: list[dict[str, Any]] | None = None,
    merge_finalized: list[dict[str, Any]] | None = None,
) -> ChainAudit:
    return audit_round_records(
        started=started or [],
        settled=settled or [],
        rejected=rejected or [],
        merge_verify=merge_verify or [],
        merge_finalized=merge_finalized or [],
    )


def test_audit_clean_window() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    settled = rows.settled()
    audit = _audit(started=[started], settled=[settled], merge_verify=[tip])
    assert (audit.started, audit.settled, audit.rejected, audit.undecodable) == (1, 1, 0, 0)
    assert audit.violations == ()
    assert audit.refusal is None
    assert audit.ok


def test_audit_double_settle_is_a_violation() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    settles = [rows.settled(), rows.settled()]
    audit = _audit(started=[started], settled=settles, merge_verify=[tip])
    assert [(v.kind, v.chain_id) for v in audit.violations] == [(ChainViolationKind.DOUBLE_SETTLE, 'ch-1')]
    assert not audit.ok


def test_audit_unattributed_fault_is_a_violation() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    settled = rows.settled(outcome=ChainOutcome.ABORTED, fault=ChainFault.UNATTRIBUTED)
    audit = _audit(started=[started], settled=[settled], merge_verify=[tip])
    assert [(v.kind, v.chain_id) for v in audit.violations] == [
        (ChainViolationKind.UNATTRIBUTED_FAULT, 'ch-1')
    ]


def test_audit_settle_missing_a_planned_member_is_a_violation() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    settled = rows.settled(finals=_ALL_RESTORED[:3])
    audit = _audit(started=[started], settled=[settled], merge_verify=[tip])
    assert [(v.kind, v.chain_id) for v in audit.violations] == [
        (ChainViolationKind.FINALS_MISMATCH, 'ch-1')
    ]


def test_audit_unsettled_round_whose_owner_finalized_later() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    finalized = rows.finalized()
    audit = _audit(started=[started], merge_verify=[tip], merge_finalized=[finalized])
    assert [(v.kind, v.chain_id) for v in audit.violations] == [
        (ChainViolationKind.OWNER_PROGRESSED_UNSETTLED, 'ch-1')
    ]


def test_audit_unsettled_round_whose_owner_verified_again() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    again = rows.verify(chain_items=1, chain_id=None)
    audit = _audit(started=[started], merge_verify=[tip, again])
    assert [v.kind for v in audit.violations] == [ChainViolationKind.OWNER_PROGRESSED_UNSETTLED]


def test_audit_owner_progress_is_scoped_to_the_run_and_the_round() -> None:
    rows = _Rows()
    elsewhere = rows.finalized(run_id='run-0')
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    other_run = [rows.finalized(run_id='run-2'), rows.verify(chain_items=1, chain_id=None, run_id='run-2')]
    other_task = rows.finalized(task_id='t-9')
    audit = _audit(
        started=[started],
        merge_verify=[tip, other_run[1]],
        merge_finalized=[elsewhere, other_run[0], other_task],
    )
    assert audit.violations == ()
    assert audit.ok


def test_audit_owner_progress_before_the_round_is_not_counted() -> None:
    rows = _Rows()
    earlier = rows.finalized()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    audit = _audit(started=[started], merge_verify=[tip], merge_finalized=[earlier])
    assert audit.violations == ()


def test_audit_deep_verify_without_chain_id_is_a_violation() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    settled = rows.settled()
    stray = rows.verify(chain_items=2, chain_id=None, task_id='t-7')
    audit = _audit(started=[started], settled=[settled], merge_verify=[tip, stray])
    assert [(v.kind, v.row_id) for v in audit.violations] == [
        (ChainViolationKind.DEEP_VERIFY_WITHOUT_ROUND, stray['id'])
    ]


def test_audit_refuses_deep_verifies_with_no_round_records() -> None:
    rows = _Rows()
    deep = rows.verify(chain_items=3, chain_id='ch-1')
    audit = _audit(merge_verify=[deep])
    assert audit.refusal == 'deep verifies but no round records: β not deployed or not recording'
    assert not audit.ok


def test_audit_notes_a_window_with_no_deep_verifies() -> None:
    rows = _Rows()
    solo = rows.verify(chain_items=1, chain_id=None)
    audit = _audit(merge_verify=[solo])
    assert audit.note == 'no deep verifies in window: batching off or every batch of one'
    assert audit.refusal is None
    assert audit.ok


def test_audit_counts_rejected_and_undecodable_rows() -> None:
    rows = _Rows()
    started = rows.started()
    tip = rows.verify(chain_items=4, chain_id='ch-1')
    settled = rows.settled()
    teleported = rows.settled(chain_id='ch-2')
    teleported['data']['outcome'] = 'teleported'
    rejected = rows.row(
        ChainRecordRejected('merge_chain_round_settled', 'ch-3', 'landed', '3', 'landed=3: ...').to_event_data()
    )
    audit = _audit(
        started=[started], settled=[settled, teleported], rejected=[rejected], merge_verify=[tip]
    )
    assert (audit.settled, audit.rejected, audit.undecodable) == (1, 1, 1)
    assert audit.violations == ()
