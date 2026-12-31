"""The C6 seam: one parse of the caller headers, and the channel a record carries.

``escalation/src/escalation/models.py`` is the one home of the capability
header names, the supervised watcher's identity and ``parse_caller_identity``,
the only parse of those headers off a request (PRD
``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε, C6, superseding
S3 κ's raw header reader). The parse answers a frozen ``CallerIdentity``:
the asserted identity, the levels restriction and the ``CallerChannel`` the
call arrived on. ``caller_channel`` is the never-raising half that filings use.
The record side is here too: ``Escalation.filed_via`` / ``resolved_via`` /
``resolver_detail``, and ``Escalation.unidentified_acts``, the append-only list
``EscalationQueue.record_unidentified_act`` alone writes, on behalf of
``escalation/src/escalation/policy_gate.py::note_unidentified_act``.

This module also holds the ONE independent restatement of the external wire
values. Deployed MCP configs and archived ``resolved_by`` values spell them, so
a rename must fail loudly here rather than follow the constant silently.
``test_wire_values_are_pinned`` is the only test allowed to spell the header
names as literals; every other test builds its keys from
``LEVELS_HEADER.lower()`` / ``IDENTITY_HEADER.lower()``.
"""

from __future__ import annotations

import dataclasses
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation

from escalation.authority import IdentityRequired
from escalation.filing import EscalationDraft, EscalationFiler, Filed, FilingPolicy, TaskSubject
from escalation.models import (
    IDENTITY_HEADER,
    LEVELS_HEADER,
    WATCHER_AUTO_IDENTITY,
    BadCapabilityHeader,
    CallerChannel,
    CallerIdentity,
    Escalation,
    UnknownEscalationValue,
    caller_channel,
    parse_caller_identity,
)
from escalation.policy_gate import note_unidentified_act
from escalation.queue import EscalationQueue, MutationResult

_LEVELS = LEVELS_HEADER.lower()
_IDENTITY = IDENTITY_HEADER.lower()


def test_wire_values_are_pinned() -> None:
    """The external wire values, restated independently of the constants."""
    assert LEVELS_HEADER == 'X-Escalation-Levels'
    assert IDENTITY_HEADER == 'X-Escalation-Identity'
    assert WATCHER_AUTO_IDENTITY == 'orchestrator-escalation-watcher-auto'


# ---------------------------------------------------------------------------
# parse_caller_identity / caller_channel
# ---------------------------------------------------------------------------


def test_caller_channel_members_are_exactly_the_three_channels() -> None:
    assert {member.value for member in CallerChannel} == {
        'identified', 'unidentified', 'in_process',
    }


def test_no_headers_out_of_request_is_in_process() -> None:
    assert parse_caller_identity({}, in_request=False) == CallerIdentity(
        identity=None, levels=None, channel=CallerChannel.IN_PROCESS,
    )


def test_no_headers_in_request_is_unidentified() -> None:
    caller = parse_caller_identity({}, in_request=True)
    assert caller.channel is CallerChannel.UNIDENTIFIED
    assert caller.identity is None
    assert caller.levels is None


def test_lowercased_names_are_parsed_in_request() -> None:
    """fastmcp delivers lower-cased names; levels parse to a frozenset."""
    headers = {_LEVELS: '2, 0', _IDENTITY: 'agent:probe'}
    assert parse_caller_identity(headers, in_request=True) == CallerIdentity(
        'agent:probe', frozenset({0, 2}), CallerChannel.IDENTIFIED,
    )


def test_headers_out_of_request_keep_identity_and_levels() -> None:
    """An in-process caller still has its (monkeypatched) headers parsed."""
    headers = {_LEVELS: '2, 0', _IDENTITY: 'agent:probe'}
    assert parse_caller_identity(headers, in_request=False) == CallerIdentity(
        'agent:probe', frozenset({0, 2}), CallerChannel.IN_PROCESS,
    )


@pytest.mark.parametrize('blank', ['', '   '])
def test_empty_identity_counts_as_none(blank: str) -> None:
    """Row 18: an empty identity header counts as none."""
    caller = parse_caller_identity({_IDENTITY: blank}, in_request=True)
    assert caller.identity is None
    assert caller.channel is CallerChannel.UNIDENTIFIED


@pytest.mark.parametrize('raw', ['', ' ', '0,,1', '-1', '1.0', 'x'])
def test_malformed_levels_raise_bad_capability_header(raw: str) -> None:
    with pytest.raises(BadCapabilityHeader) as excinfo:
        parse_caller_identity({_LEVELS: raw}, in_request=True)
    exc = excinfo.value
    assert isinstance(exc, ValueError)
    assert exc.code == 'bad_capability_header'
    assert LEVELS_HEADER in str(exc)
    assert repr(raw) in str(exc)


def test_unrelated_headers_are_ignored() -> None:
    caller = parse_caller_identity({'x-escalation-project': 'df'}, in_request=True)
    assert caller == CallerIdentity(None, None, CallerChannel.UNIDENTIFIED)


def test_caller_identity_is_frozen() -> None:
    caller = CallerIdentity('agent:probe', frozenset({0}), CallerChannel.IDENTIFIED)
    field = 'identity'
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(caller, field, 'agent:other')


def test_caller_channel_never_raises_on_a_malformed_levels_header() -> None:
    """Filings never parse levels, so a header typo never refuses one."""
    assert caller_channel(
        {_LEVELS: '0,,1', _IDENTITY: 'x'}, in_request=True,
    ) is CallerChannel.IDENTIFIED
    assert caller_channel({_LEVELS: '0,,1'}, in_request=True) is CallerChannel.UNIDENTIFIED
    assert caller_channel(
        {_LEVELS: '0,,1', _IDENTITY: 'x'}, in_request=False,
    ) is CallerChannel.IN_PROCESS


# ---------------------------------------------------------------------------
# Escalation.filed_via / resolved_via / resolver_detail
# ---------------------------------------------------------------------------


def _record(**kw: Any) -> Escalation:
    return Escalation(
        id='esc-9760-1',
        task_id='9760',
        agent_role='implementer',
        severity='blocking',
        category='scope_violation',
        summary='caller-identity record test',
        **kw,
    )


def test_record_parses_channels_into_members() -> None:
    esc = _record(filed_via='unidentified', resolved_via='identified')
    assert esc.filed_via is CallerChannel.UNIDENTIFIED
    assert esc.resolved_via is CallerChannel.IDENTIFIED


def test_record_channels_survive_a_json_round_trip() -> None:
    esc = _record(filed_via='unidentified', resolved_via='identified', resolver_detail='d')
    back = Escalation.from_json(esc.to_json())
    assert back.filed_via is CallerChannel.UNIDENTIFIED
    assert back.resolved_via is CallerChannel.IDENTIFIED
    assert back.resolver_detail == 'd'


@pytest.mark.parametrize('field_name', ['filed_via', 'resolved_via'])
def test_unknown_channel_value_names_the_field(field_name: str) -> None:
    with pytest.raises(UnknownEscalationValue) as excinfo:
        _record(**{field_name: 'wifi'})
    assert excinfo.value.field == field_name


def test_channel_fields_default_to_none() -> None:
    esc = _record()
    assert esc.filed_via is None
    assert esc.resolved_via is None
    assert esc.resolver_detail is None


def test_legacy_dict_rehydrates_with_channel_fields_none() -> None:
    data = _record().to_dict()
    for key in ('filed_via', 'resolved_via', 'resolver_detail'):
        data.pop(key)
    esc = Escalation.from_dict(data)
    assert esc.filed_via is None
    assert esc.resolved_via is None
    assert esc.resolver_detail is None


# ---------------------------------------------------------------------------
# Escalation.unidentified_acts
# ---------------------------------------------------------------------------


def _act(**overrides: Any) -> dict[str, Any]:
    return {
        'tool': 'resolve_issue', 'action': 'close_only', 'level': 0,
        'at': '2026-12-31T10:00:00+00:00', **overrides,
    }


def _act_without(key: str) -> dict[str, Any]:
    act = _act()
    del act[key]
    return act


def test_unidentified_acts_default_to_empty() -> None:
    assert _record().unidentified_acts == []


def test_a_legacy_dict_rehydrates_with_no_unidentified_acts() -> None:
    data = _record().to_dict()
    del data['unidentified_acts']
    assert Escalation.from_dict(data).unidentified_acts == []


def test_unidentified_acts_survive_a_json_round_trip() -> None:
    acts = [_act(), _act(tool='promote_to_l2', action=None, level=None)]
    back = Escalation.from_json(_record(unidentified_acts=acts).to_json())
    assert back.unidentified_acts == acts


@pytest.mark.parametrize(
    ('acts', 'field_name'),
    [
        ({'tool': 'resolve_issue'}, 'unidentified_acts'),
        (None, 'unidentified_acts'),
        (['resolve_issue'], 'unidentified_acts[0]'),
        ([_act_without('tool')], 'unidentified_acts[0].tool'),
        ([_act(tool=7)], 'unidentified_acts[0].tool'),
        ([_act(action=7)], 'unidentified_acts[0].action'),
        ([_act(level='1')], 'unidentified_acts[0].level'),
        ([_act(level=True)], 'unidentified_acts[0].level'),
        ([_act_without('at')], 'unidentified_acts[0].at'),
        ([_act(at='yesterday')], 'unidentified_acts[0].at'),
        ([_act(at='2026-12-31T10:00:00')], 'unidentified_acts[0].at'),
        ([_act(), _act(at=7)], 'unidentified_acts[1].at'),
    ],
    ids=[
        'not-a-list', 'null', 'entry-not-a-dict', 'tool-missing', 'tool-not-str', 'action-not-str',
        'level-str', 'level-bool', 'at-missing', 'at-not-iso', 'at-without-offset', 'second-entry',
    ],
)
def test_a_malformed_unidentified_act_names_its_fault(acts: object, field_name: str) -> None:
    with pytest.raises(UnknownEscalationValue) as excinfo:
        _record(unidentified_acts=acts)
    assert excinfo.value.field == field_name


# ---------------------------------------------------------------------------
# The store and the filing door write the channel facts (S2 ε, C6).
# ---------------------------------------------------------------------------


def _seed(queue: EscalationQueue, *, level: int, task_id: str, **kw: Any) -> Escalation:
    """Delegates to ``seed_escalation`` with this module's default summary."""
    kw.setdefault('summary', 'caller-identity store test escalation')
    return seed_escalation(queue, level=level, task_id=task_id, **kw)


def _stored(queue: EscalationQueue, escalation_id: str) -> Escalation:
    record = queue.get(escalation_id)
    assert record is not None, escalation_id
    return record


class TestStoreStampsTheChannel:
    def test_resolve_stamps_resolved_via_and_resolver_detail(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=0, task_id='9760')
        queue.resolve(
            esc.id, 'r', resolved_by='interactive',
            resolved_via=CallerChannel.UNIDENTIFIED, resolver_detail='claude-team-7174-carry',
        )
        record = _stored(queue, esc.id)
        assert record.resolved_via is CallerChannel.UNIDENTIFIED
        assert record.resolver_detail == 'claude-team-7174-carry'

    def test_a_resolve_without_them_leaves_both_none(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=0, task_id='9760')
        queue.resolve(esc.id, 'r', resolved_by='steward')
        record = _stored(queue, esc.id)
        assert record.resolved_via is None
        assert record.resolver_detail is None

    def test_cascade_members_inherit_resolved_via_but_not_resolver_detail(self, tmp_path: Path) -> None:
        """OQ-8: members inherit the channel like resolved_by; the detail stays on the head."""
        queue = EscalationQueue(tmp_path)
        first = _seed(queue, level=1, task_id='97601')
        second = _seed(queue, level=1, task_id='97602')
        l2 = _seed(queue, level=2, task_id='97603', members=[first.id, second.id])
        queue.resolve(
            l2.id, 'r', resolved_by='interactive', resolution_class='actionable',
            resolved_via=CallerChannel.UNIDENTIFIED, resolver_detail='d',
        )
        assert _stored(queue, l2.id).resolver_detail == 'd'
        for member in (first, second):
            record = _stored(queue, member.id)
            assert record.status != 'pending', member.id
            assert record.resolved_via is CallerChannel.UNIDENTIFIED, member.id
            assert record.resolver_detail is None, member.id

    def test_the_late_path_never_moves_resolved_via(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=0, task_id='9760')
        queue.resolve(esc.id, 'r', resolved_by='steward', resolved_via=CallerChannel.UNIDENTIFIED)
        queue.resolve(esc.id, 'again', resolved_by='interactive', resolved_via=CallerChannel.IDENTIFIED)
        assert _stored(queue, esc.id).resolved_via is CallerChannel.UNIDENTIFIED

    def test_park_stamps_resolved_via_and_resolver_detail(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=1, task_id='9760')
        queue.park(esc.id, 'p', resolved_via=CallerChannel.UNIDENTIFIED, resolver_detail='x')
        record = _stored(queue, esc.id)
        assert record.status == 'pending'
        assert record.level == 2
        assert record.resolved_via is CallerChannel.UNIDENTIFIED
        assert record.resolver_detail == 'x'

    def test_a_fold_stamps_resolved_via_only_when_it_writes(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        first = _seed(queue, level=1, task_id='97601')
        second = _seed(queue, level=1, task_id='97602')
        l2 = _seed(queue, level=2, task_id='97603', members=[first.id])
        queue.add_members_to_l2(l2.id, [first.id], resolved_via=CallerChannel.UNIDENTIFIED)
        assert _stored(queue, l2.id).resolved_via is None, 'a fold that adds nothing writes nothing'
        queue.add_members_to_l2(l2.id, [second.id], resolved_via=CallerChannel.UNIDENTIFIED)
        assert _stored(queue, l2.id).resolved_via is CallerChannel.UNIDENTIFIED

    @staticmethod
    def _fold_unidentified_then_close_in_process(
        queue: EscalationQueue,
    ) -> tuple[Escalation, Escalation, Escalation]:
        """A header-less promote folds ``second`` in; an in-process sweep then closes the L2."""
        first = _seed(queue, level=1, task_id='97601')
        second = _seed(queue, level=1, task_id='97602')
        l2 = _seed(queue, level=2, task_id='97603', members=[first.id])
        queue.add_members_to_l2(l2.id, [second.id], resolved_via=CallerChannel.UNIDENTIFIED)
        assert _stored(queue, l2.id).resolved_via is CallerChannel.UNIDENTIFIED, 'precondition'
        queue.resolve(l2.id, 'moot', resolved_by='moot-sweep', resolution_class='benign')
        return first, second, l2

    @pytest.mark.defect('review:9760:94d473a671c9')
    def test_an_in_process_close_of_a_folded_l2_leaves_every_member_unstamped(
        self, tmp_path: Path,
    ) -> None:
        """A close that states no channel hands none to its members, whatever the head held."""
        queue = EscalationQueue(tmp_path)
        first, second, _ = self._fold_unidentified_then_close_in_process(queue)
        for member in (first, second):
            record = _stored(queue, member.id)
            assert record.status != 'pending', member.id
            assert record.resolved_by == 'moot-sweep', member.id
            assert record.resolved_via is None, member.id

    def test_an_in_process_close_clears_the_promote_stamp_on_the_head(self, tmp_path: Path) -> None:
        """The archived head describes the close, and the close stated no channel."""
        queue = EscalationQueue(tmp_path)
        _, _, l2 = self._fold_unidentified_then_close_in_process(queue)
        assert _stored(queue, l2.id).resolved_via is None

    def test_an_in_process_close_clears_a_parks_channel_and_detail(self, tmp_path: Path) -> None:
        """Neither of the park's facts may sit beside the sweep's name."""
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=1, task_id='9760')
        queue.park(
            esc.id, 'p', resolved_by='interactive',
            resolved_via=CallerChannel.UNIDENTIFIED, resolver_detail='claude-team-7174-carry',
        )
        queue.resolve(esc.id, 'moot', resolved_by='moot-sweep', resolution_class='benign')
        record = _stored(queue, esc.id)
        assert record.resolved_by == 'moot-sweep'
        assert record.resolved_via is None
        assert record.resolver_detail is None


class TestStoreRecordsUnidentifiedActs:
    def test_an_act_on_a_pending_record_is_appended_and_nothing_else_moves(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=1, task_id='15754')
        before = _stored(queue, esc.id).to_dict()

        started = datetime.now(UTC)
        result = queue.record_unidentified_act(esc.id, tool='stamp_triage', action=None, level=1)
        ended = datetime.now(UTC)

        assert result.outcome == 'mutated'
        after = _stored(queue, esc.id).to_dict()
        (act,) = after.pop('unidentified_acts')
        at = act.pop('at')
        assert act == {'tool': 'stamp_triage', 'action': None, 'level': 1}
        assert started <= datetime.fromisoformat(at) <= ended
        assert before.pop('unidentified_acts') == []
        assert after == before, 'recording an act must move no other field, updated_at included'

    def test_a_second_act_is_appended_after_the_first(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=1, task_id='15754')
        queue.record_unidentified_act(esc.id, tool='stamp_triage', action=None, level=1)
        (first,) = _stored(queue, esc.id).unidentified_acts
        queue.record_unidentified_act(esc.id, tool='resolve_issue', action='park', level=1)
        acts = _stored(queue, esc.id).unidentified_acts
        assert acts[0] == first
        assert [(act['tool'], act['action'], act['level']) for act in acts] == [
            ('stamp_triage', None, 1), ('resolve_issue', 'park', 1),
        ]

    def test_an_act_on_a_closed_record_lands_on_the_archived_file(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=0, task_id='15754')
        queue.resolve(esc.id, 'r', resolved_by='steward', resolved_via=CallerChannel.UNIDENTIFIED)
        assert not (tmp_path / f'{esc.id}.json').exists(), 'precondition: the close archived it'

        result = queue.record_unidentified_act(
            esc.id, tool='resolve_issue', action='close_only', level=0,
        )

        assert result.outcome == 'mutated'
        assert not (tmp_path / f'{esc.id}.json').exists(), 'archived record resurrected into the root'
        record = _stored(queue, esc.id)
        assert record.status == 'resolved'
        assert [act['action'] for act in record.unidentified_acts] == ['close_only']

    def test_later_identified_writes_keep_the_act(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=1, task_id='15754')
        queue.record_unidentified_act(esc.id, tool='declare_pin', action=None, level=1)
        recorded = _stored(queue, esc.id).unidentified_acts
        assert len(recorded) == 1

        queue.stamp_triage(esc.id, triaged_by='interactive', triage_note='n')
        assert _stored(queue, esc.id).unidentified_acts == recorded
        queue.resolve(
            esc.id, 'r', resolved_by='interactive', resolved_via=CallerChannel.IDENTIFIED,
        )
        assert _stored(queue, esc.id).unidentified_acts == recorded

    def test_an_unknown_id_is_not_found_and_creates_no_record(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        result = queue.record_unidentified_act(
            'esc-absent-1', tool='stamp_triage', action=None, level=1,
        )
        assert result.outcome == 'not_found'
        assert result.record is None
        assert list(tmp_path.rglob('*.json')) == []


_UNIDENTIFIED = CallerIdentity(None, None, CallerChannel.UNIDENTIFIED)
_IDENTIFIED = CallerIdentity('interactive', None, CallerChannel.IDENTIFIED)
_IN_PROCESS = CallerIdentity(None, None, CallerChannel.IN_PROCESS)


class _RaisingActQueue(EscalationQueue):
    def record_unidentified_act(
        self, escalation_id: str, *, tool: str, action: str | None, level: int | None,
    ) -> MutationResult:
        raise OSError('disk gone')


def _messages(caplog: pytest.LogCaptureFixture, level: int, *named: str) -> list[str]:
    """The messages logged at *level* that contain every string in *named*."""
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == level and all(name in record.getMessage() for name in named)
    ]


class TestNoteUnidentifiedAct:
    def test_an_unidentified_success_is_warned_and_recorded_once(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        queue = EscalationQueue(tmp_path)
        payload = _seed(queue, level=1, task_id='15754').to_dict()
        with caplog.at_level(logging.WARNING):
            answer = note_unidentified_act(
                queue, payload, _UNIDENTIFIED, tool='stamp_triage', action=None, level=1,
            )
        assert answer == {
            **payload, 'identity_warning': IdentityRequired('stamp_triage', None, 1).message(),
        }
        (act,) = _stored(queue, payload['id']).unidentified_acts
        assert (act['tool'], act['action'], act['level']) == ('stamp_triage', None, 1)
        assert len(_messages(caplog, logging.WARNING, 'stamp_triage')) == 1, caplog.messages
        assert not _messages(caplog, logging.ERROR), caplog.messages

    @pytest.mark.parametrize(
        'refusal',
        [{'error': 'not found'}, {'status': 'refused', 'code': 'info_only_cluster'}],
        ids=['error', 'code-only'],
    )
    def test_a_refusal_is_returned_unchanged_and_records_nothing(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, refusal: dict[str, Any],
    ) -> None:
        queue = EscalationQueue(tmp_path)
        esc = _seed(queue, level=1, task_id='15754')
        with caplog.at_level(logging.WARNING):
            answer = note_unidentified_act(
                queue, dict(refusal), _UNIDENTIFIED, tool='promote_to_l2', action=None, level=2,
            )
        assert answer == refusal
        assert _stored(queue, esc.id).unidentified_acts == []
        assert caplog.messages == []

    @pytest.mark.parametrize(
        ('caller', 'tool'),
        [
            (_IDENTIFIED, 'stamp_triage'), (_IN_PROCESS, 'stamp_triage'),
            (_UNIDENTIFIED, 'escalate_info'),
        ],
        ids=['identified', 'in-process', 'not-authority-bearing'],
    )
    def test_an_act_that_needs_no_identity_is_returned_unchanged_and_not_recorded(
        self, tmp_path: Path, caller: CallerIdentity, tool: str,
    ) -> None:
        queue = EscalationQueue(tmp_path)
        payload = _seed(queue, level=1, task_id='15754').to_dict()
        answer = note_unidentified_act(queue, dict(payload), caller, tool=tool, action=None, level=1)
        assert answer == payload
        assert _stored(queue, payload['id']).unidentified_acts == []

    @pytest.mark.parametrize(
        ('queue_type', 'escalation_id', 'reason'),
        [
            (EscalationQueue, 'esc-absent-1', 'not_found'),
            (_RaisingActQueue, 'esc-present-1', 'disk gone'),
        ],
        ids=['record-gone', 'write-raises'],
    )
    def test_an_act_that_cannot_be_recorded_is_said_in_the_answer_and_logged(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
        queue_type: type[EscalationQueue], escalation_id: str, reason: str,
    ) -> None:
        """The act is already applied, so the call still succeeds, and says its record is missing."""
        with caplog.at_level(logging.WARNING):
            answer = note_unidentified_act(
                queue_type(tmp_path), {'id': escalation_id}, _UNIDENTIFIED,
                tool='declare_pin', action=None, level=1,
            )
        assert answer['id'] == escalation_id
        assert answer['identity_warning'] == IdentityRequired('declare_pin', None, 1).message()
        assert reason in answer['identity_act_unrecorded']
        assert len(_messages(caplog, logging.ERROR, escalation_id, 'declare_pin')) == 1, caplog.messages


_REQUIRED_DRAFT: dict[str, Any] = {
    'subject': TaskSubject('9760'),
    'agent_role': 'implementer',
    'severity': 'blocking',
    'category': 'task_failure',
    'summary': 'caller-identity door test',
}


def _file(queue: EscalationQueue, draft: EscalationDraft) -> Escalation:
    outcome = EscalationFiler(queue).file_blocking(draft, FilingPolicy.none(0))
    assert isinstance(outcome, Filed), outcome
    return _stored(queue, outcome.id)


class TestFilingDoorWritesTheChannel:
    def test_a_default_draft_is_filed_in_process(self, tmp_path: Path) -> None:
        """C6: an in-process filer keeps the draft default."""
        record = _file(EscalationQueue(tmp_path), EscalationDraft(**_REQUIRED_DRAFT))
        assert record.filed_via is CallerChannel.IN_PROCESS
        assert record.resolved_via is None

    def test_the_draft_channels_reach_the_record_as_members(self, tmp_path: Path) -> None:
        # Strings, as a JSON caller sends them: the draft parses them to members.
        draft = EscalationDraft(**{**_REQUIRED_DRAFT, 'filed_via': 'unidentified', 'resolved_via': 'unidentified'})
        record = _file(EscalationQueue(tmp_path), draft)
        assert record.filed_via is CallerChannel.UNIDENTIFIED
        assert record.resolved_via is CallerChannel.UNIDENTIFIED

    def test_an_unknown_filed_via_is_refused_at_draft_construction(self) -> None:
        with pytest.raises(UnknownEscalationValue) as excinfo:
            EscalationDraft(**{**_REQUIRED_DRAFT, 'filed_via': 'wifi'})
        assert excinfo.value.field == 'filed_via'
