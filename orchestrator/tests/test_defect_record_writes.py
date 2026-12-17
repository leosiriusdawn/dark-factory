"""Delivering defect-record events to the task store through declare_defect / record_defect_outcome."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

import pytest
from _defect_ruling_fixtures import RULED_REF, SECOND_RULED_REF
from _orch_helpers import mcp_tool_envelope
from shared.defects import (
    Declare,
    DeclareClosure,
    DeclareRetirement,
    DefectDeclaration,
    DefectOrigin,
    DefectProof,
    DefectStatus,
    Exemption,
    ExemptionReason,
    NodeId,
    Proof,
    ProofOutcome,
    Retirement,
    RetirementCode,
    RetirementReason,
    Rule,
    RuledBy,
    Ruling,
    RulingSubject,
    SideOutcome,
    SideResult,
    Sighting,
    mint_review_ref,
    parse_declare_event,
    parse_outcome_event,
)
from shared.governed_exceptions import Debt, TicketRef

from orchestrator.defect_record_writes import (
    DECLARE_DEFECT_TOOL,
    RECORD_DEFECT_OUTCOME_TOOL,
    DefectWrite,
    send_defect_events,
)

PROJECT_ROOT = '/srv/project'
TASK_ID = '42'
DECLARED_AT = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
SUCCESS_REPLY = mcp_tool_envelope({'success': True, 'id': TASK_ID, 'message': 'recorded'})
REFUSAL_REPLY = mcp_tool_envelope({
    'success': False, 'error': 'defect_transition_refused', 'task_id': TASK_ID,
    'detail': 'a declare event is refused from open',
})


class _RecordingDispatch:
    """A SchedulerFacade.dispatch_tool double: records each call, answers from *replies* in turn."""

    def __init__(self, *replies: dict | Exception) -> None:
        self.calls: list[tuple[str, dict]] = []
        self._replies = list(replies)

    async def __call__(self, name: str, arguments: dict, *, timeout: float = 15) -> dict:
        self.calls.append((name, arguments))
        reply = self._replies.pop(0) if self._replies else SUCCESS_REPLY
        if isinstance(reply, Exception):
            raise reply
        return reply


def _declare_event(description: str = 'farewell crashes on an empty name') -> Declare:
    return Declare(declaration=DefectDeclaration(
        ref=mint_review_ref(int(TASK_ID), 'lib.py:5', description),
        origin=DefectOrigin.REVIEW,
        summary=description,
        declared_at=DECLARED_AT,
        declared_by='reviewer_comprehensive',
        status=DefectStatus.OPEN,
    ))


def _reviewer_rule(ref: str) -> Rule:
    return Rule(ref=ref, ruling=Ruling(
        subject=RulingSubject.CLOSURE, accepted=True, ruled_by=RuledBy.REVIEWER, verdict_cycle=3,
    ))


def _proof_event(ref: str) -> Proof:
    node = NodeId(module_root='orchestrator', path='tests/test_lib.py', name='test_farewell')
    return Proof(proof=DefectProof(
        ref=ref,
        outcome=ProofOutcome.PROVEN,
        base_sha='a' * 40,
        tip_sha='b' * 40,
        measured_at=DECLARED_AT,
        node_ids=(node,),
        base=(SideResult(node_id=node, outcome=SideOutcome.FAILED),),
        tip=(SideResult(node_id=node, outcome=SideOutcome.PASSED),),
        duration_s=1.0,
    ))


def _ticket_exemption_closure(ref: str) -> DeclareClosure:
    return DeclareClosure(ref=ref, closure=Exemption(
        reason=ExemptionReason.NEEDS_EXTERNAL_SYSTEM,
        owner=Debt(TicketRef('tkt_01ABC')),
    ))


def _retirement_declaration(ref: str) -> DeclareRetirement:
    return DeclareRetirement(retirement=Retirement(
        ref=ref, reason=RetirementReason(reason=RetirementCode.FEATURE_REMOVED),
    ))


async def _send(dispatch: _RecordingDispatch, *events):
    return await send_defect_events(
        dispatch, project_root=PROJECT_ROOT, task_id=TASK_ID, events=events,
    )


def _declare_arguments(event) -> dict:
    return {'project_root': PROJECT_ROOT, 'task_id': TASK_ID, 'event': event.model_dump(mode='json')}


def _outcome_arguments(event, ref: str) -> dict:
    return {
        'project_root': PROJECT_ROOT, 'task_id': TASK_ID, 'ref': ref,
        'event': event.model_dump(mode='json'),
    }


@pytest.mark.asyncio
class TestSendDefectEvents:
    async def test_declarations_and_sightings_go_to_declare_defect(self):
        declare = _declare_event()
        sighting = Sighting(ref=declare.ref)
        dispatch = _RecordingDispatch()

        await _send(dispatch, declare, sighting)

        assert [name for name, _ in dispatch.calls] == ['declare_defect', 'declare_defect']
        for (_, arguments), event in zip(dispatch.calls, (declare, sighting), strict=True):
            assert arguments == _declare_arguments(event)
            assert parse_declare_event(arguments['event']) == event

    async def test_a_declared_closure_goes_to_declare_defect_without_a_ref_argument(self):
        closure = _ticket_exemption_closure(RULED_REF)
        dispatch = _RecordingDispatch()

        await _send(dispatch, closure)

        ((name, arguments),) = dispatch.calls
        assert name == DECLARE_DEFECT_TOOL
        assert arguments == _declare_arguments(closure)
        assert parse_declare_event(arguments['event']) == closure

    async def test_a_declared_retirement_goes_to_declare_defect_without_a_ref_argument(self):
        retirement = _retirement_declaration(SECOND_RULED_REF)
        dispatch = _RecordingDispatch()

        await _send(dispatch, retirement)

        ((name, arguments),) = dispatch.calls
        assert name == DECLARE_DEFECT_TOOL
        assert arguments == _declare_arguments(retirement)
        assert parse_declare_event(arguments['event']) == retirement

    async def test_a_rule_goes_to_record_defect_outcome_with_its_ref(self):
        rule = _reviewer_rule(RULED_REF)
        dispatch = _RecordingDispatch()

        await _send(dispatch, rule)

        ((name, arguments),) = dispatch.calls
        assert name == 'record_defect_outcome'
        assert arguments == _outcome_arguments(rule, RULED_REF)
        assert parse_outcome_event(arguments['event']) == rule

    async def test_a_proof_goes_to_record_defect_outcome_with_its_proofs_ref(self):
        proof = _proof_event(SECOND_RULED_REF)
        dispatch = _RecordingDispatch()

        await _send(dispatch, proof)

        ((name, arguments),) = dispatch.calls
        assert name == RECORD_DEFECT_OUTCOME_TOOL
        assert arguments == _outcome_arguments(proof, SECOND_RULED_REF)
        assert parse_outcome_event(arguments['event']) == proof

    async def test_a_successful_reply_is_a_write_without_failure(self):
        declare = _declare_event()

        writes = await _send(_RecordingDispatch(SUCCESS_REPLY), declare)

        assert writes == (DefectWrite(tool=DECLARE_DEFECT_TOOL, ref=declare.ref, failure=None),)

    async def test_a_refusal_is_a_logged_failure_and_later_events_are_still_sent(self, caplog):
        refused = _declare_event()
        later = _declare_event(description='another defect')
        dispatch = _RecordingDispatch(REFUSAL_REPLY, SUCCESS_REPLY)

        with caplog.at_level(logging.WARNING, logger='orchestrator.defect_record_writes'):
            first, second = await _send(dispatch, refused, later)

        assert first.failure is not None
        assert 'defect_transition_refused' in first.failure
        assert second.failure is None
        assert len(dispatch.calls) == 2
        (record,) = [r for r in caplog.records if r.name == 'orchestrator.defect_record_writes']
        assert record.levelno == logging.WARNING
        assert record.ref == refused.ref
        assert record.tool == DECLARE_DEFECT_TOOL

    async def test_a_dispatch_that_raises_is_a_failure_not_an_exception(self):
        declare = _declare_event()

        (write,) = await _send(_RecordingDispatch(TimeoutError('no reply')), declare)

        assert write.failure is not None
        assert 'no reply' in write.failure

    async def test_a_body_that_is_not_a_tool_reply_is_a_failure(self):
        (write,) = await _send(_RecordingDispatch({'unexpected': 'shape'}), _declare_event())

        assert write.failure is not None
