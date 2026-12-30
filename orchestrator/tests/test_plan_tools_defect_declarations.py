"""The plan-tools defect surface: ``reproduces`` and ``added_at`` on steps, and the plan's defect declarations (task 7052, defect-tests ε)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fastmcp import Client
from shared.defects import (
    DeclareClosure,
    DeclareRetirement,
    Exemption,
    ExemptionReason,
    Retirement,
    RetirementCode,
    RetirementReason,
    Withdrawal,
    WithdrawalCode,
    WithdrawalReason,
    mint_human_ref,
)
from shared.governed_exceptions import Debt, TicketRef

from orchestrator.artifacts import TaskArtifacts
from orchestrator.defect_tests import plan_defect_declarations
from orchestrator.mcp import plan_tools
from orchestrator.mcp.markup_sink import MarkupChannels

REF = mint_human_ref(datetime(2026, 12, 1, 11, 0, tzinfo=UTC), 'farewell crashes')
SECOND_REF = mint_human_ref(datetime(2026, 12, 1, 11, 30, tzinfo=UTC), 'greeting drops a comma')

pytestmark = pytest.mark.asyncio


@pytest.fixture
def artifacts(tmp_path: Path) -> TaskArtifacts:
    artifacts = TaskArtifacts(tmp_path)
    artifacts.init('42', 'X', 'desc', base_commit='base')
    return artifacts


async def _call(
    artifacts: TaskArtifacts, name: str, arguments: dict[str, Any],
    added_at_clock: plan_tools.Clock = plan_tools.utc_now,
) -> dict[str, Any]:
    server = plan_tools.create_server(
        artifacts, added_at_clock=added_at_clock, channels=MarkupChannels.production(),
    )
    async with Client(server) as client:
        result = await client.call_tool(name, arguments, raise_on_error=False)
    assert result.structured_content is not None
    return result.structured_content


async def _create_plan(artifacts: TaskArtifacts) -> None:
    created = await _call(artifacts, 'create_plan', {
        'task_id': '42', 'title': 'X', 'analysis': 'a', 'files': ['x.py'],
    })
    assert created['status'] == 'ok'


async def _add_step(artifacts: TaskArtifacts, step_id: str = 'step-1', **extra: Any) -> dict[str, Any]:
    return await _call(artifacts, 'add_plan_step', {
        'step_id': step_id, 'step_type': 'test', 'description': 'd', **extra,
    })


def _steps(artifacts: TaskArtifacts) -> list[dict[str, Any]]:
    return artifacts.read_plan()['steps']


def _step(artifacts: TaskArtifacts, step_id: str = 'step-1') -> dict[str, Any]:
    (step,) = [step for step in _steps(artifacts) if step['id'] == step_id]
    return step


class TestReproduces:
    async def test_add_plan_step_stores_the_refs(self, artifacts):
        await _create_plan(artifacts)

        assert (await _add_step(artifacts, reproduces=[REF]))['status'] == 'ok'

        assert _step(artifacts)['reproduces'] == [REF]

    async def test_an_omitted_reproduces_is_stored_empty(self, artifacts):
        await _create_plan(artifacts)

        await _add_step(artifacts)

        assert _step(artifacts)['reproduces'] == []

    async def test_duplicates_collapse_in_first_seen_order(self, artifacts):
        await _create_plan(artifacts)

        await _add_step(artifacts, reproduces=[SECOND_REF, REF, SECOND_REF])

        assert _step(artifacts)['reproduces'] == [SECOND_REF, REF]

    async def test_a_malformed_ref_is_refused_and_no_step_is_added(self, artifacts):
        await _create_plan(artifacts)

        result = await _add_step(artifacts, reproduces=[REF, 'not-a-ref'])

        assert result['status'] == 'error'
        assert 'not-a-ref' in result['message']
        assert _steps(artifacts) == []

    async def test_replace_plan_step_overwrites_the_refs(self, artifacts):
        await _create_plan(artifacts)
        await _add_step(artifacts, reproduces=[REF])

        replaced = await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'test', 'description': 'd2', 'reproduces': [SECOND_REF],
        })

        assert replaced['status'] == 'ok'
        assert _step(artifacts)['reproduces'] == [SECOND_REF]

    async def test_a_replacement_without_reproduces_is_a_new_step_with_none(self, artifacts):
        await _create_plan(artifacts)
        await _add_step(artifacts, reproduces=[REF])

        await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'impl', 'description': 'd2',
        })

        assert _step(artifacts)['reproduces'] == []

    async def test_replace_plan_step_refuses_a_malformed_ref_and_keeps_the_step(self, artifacts):
        await _create_plan(artifacts)
        await _add_step(artifacts, reproduces=[REF])

        result = await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'test', 'description': 'd2', 'reproduces': ['bogus'],
        })

        assert result['status'] == 'error'
        assert 'bogus' in result['message']
        assert _step(artifacts)['reproduces'] == [REF]
        assert _step(artifacts)['description'] == 'd'


ADDED_AT = datetime(2026, 12, 2, 9, 0, tzinfo=UTC)
REPLACED_AT = datetime(2026, 12, 2, 10, 0, tzinfo=UTC)


class TestAddedAt:
    async def test_add_plan_step_stamps_the_clock_time(self, artifacts):
        await _create_plan(artifacts)

        await _call(artifacts, 'add_plan_step', {
            'step_id': 'step-1', 'step_type': 'test', 'description': 'd',
        }, added_at_clock=lambda: ADDED_AT)

        assert _step(artifacts)['added_at'] == ADDED_AT.isoformat()

    async def test_replace_plan_step_restamps_it(self, artifacts):
        await _create_plan(artifacts)
        await _call(artifacts, 'add_plan_step', {
            'step_id': 'step-1', 'step_type': 'test', 'description': 'd',
        }, added_at_clock=lambda: ADDED_AT)

        await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'impl', 'description': 'd2',
        }, added_at_clock=lambda: REPLACED_AT)

        assert _step(artifacts)['added_at'] == REPLACED_AT.isoformat()

    async def test_the_default_clock_is_aware_utc(self):
        offset = plan_tools.utc_now().utcoffset()

        assert offset is not None
        assert offset.total_seconds() == 0


TICKET = 'tkt_01ABC'
TICKET_OWNER = {'type': 'ticket', 'id': TICKET}


def _declarations(artifacts: TaskArtifacts) -> tuple[DeclareClosure | DeclareRetirement, ...]:
    return plan_defect_declarations(artifacts.read_plan())


def _exemption_closure(ref: str = REF, reason: ExemptionReason = ExemptionReason.NEEDS_EXTERNAL_SYSTEM):
    return DeclareClosure(ref=ref, closure=Exemption(reason=reason, owner=Debt(TicketRef(TICKET))))


async def _not_reproducible(artifacts: TaskArtifacts, **overrides: Any) -> dict[str, Any]:
    return await _call(artifacts, 'declare_not_reproducible', {
        'ref': REF, 'reason': ExemptionReason.NEEDS_EXTERNAL_SYSTEM.value, 'owner': TICKET_OWNER,
        **overrides,
    })


async def _withdrawn(artifacts: TaskArtifacts, **overrides: Any) -> dict[str, Any]:
    return await _call(artifacts, 'declare_withdrawn', {
        'ref': REF, 'reason': WithdrawalCode.TEST_WAS_WRONG.value, **overrides,
    })


async def _retire(artifacts: TaskArtifacts, **overrides: Any) -> dict[str, Any]:
    return await _call(artifacts, 'retire_defect_test', {
        'ref': REF, 'reason': RetirementCode.FEATURE_REMOVED.value, **overrides,
    })


class TestDeclareNotReproducible:
    async def test_it_records_an_exemption_closure_with_its_reason_and_owner(self, artifacts):
        await _create_plan(artifacts)

        assert (await _not_reproducible(artifacts))['status'] == 'ok'

        assert _declarations(artifacts) == (_exemption_closure(),)

    async def test_an_unknown_reason_is_refused_naming_the_allowed_reasons(self, artifacts):
        await _create_plan(artifacts)

        result = await _not_reproducible(artifacts, reason='too_hard')

        assert result['status'] == 'error'
        for reason in ExemptionReason:
            assert reason.value in result['message']
        assert _declarations(artifacts) == ()

    @pytest.mark.parametrize(
        'owner', [{'type': 'person', 'id': 'leo'}, {'type': 'ticket', 'id': 'not a ticket'}, {}],
        ids=['unknown-type', 'bad-ticket-id', 'empty'],
    )
    async def test_a_malformed_owner_is_refused(self, artifacts, owner):
        await _create_plan(artifacts)

        result = await _not_reproducible(artifacts, owner=owner)

        assert result['status'] == 'error'
        assert 'allowed_reasons' not in result
        assert 'owner' in result['message']
        assert _declarations(artifacts) == ()

    async def test_a_malformed_ref_is_refused(self, artifacts):
        await _create_plan(artifacts)

        result = await _not_reproducible(artifacts, ref='not-a-ref')

        assert result['status'] == 'error'
        assert 'not-a-ref' in result['message']
        assert _declarations(artifacts) == ()


class TestDeclareWithdrawn:
    async def test_it_records_a_withdrawal(self, artifacts):
        await _create_plan(artifacts)

        assert (await _withdrawn(artifacts))['status'] == 'ok'

        assert _declarations(artifacts) == (DeclareClosure(ref=REF, closure=Withdrawal(
            reason=WithdrawalReason(reason=WithdrawalCode.TEST_WAS_WRONG),
        )),)

    async def test_duplicate_of_without_the_duplicated_ref_is_refused(self, artifacts):
        await _create_plan(artifacts)

        result = await _withdrawn(artifacts, reason=WithdrawalCode.DUPLICATE_OF.value)

        assert result['status'] == 'error'
        assert 'allowed_reasons' not in result
        assert 'requires ref' in result['message']
        assert _declarations(artifacts) == ()

    async def test_duplicate_of_records_the_duplicated_ref(self, artifacts):
        await _create_plan(artifacts)

        result = await _withdrawn(
            artifacts, reason=WithdrawalCode.DUPLICATE_OF.value, duplicate_of=SECOND_REF,
        )

        assert result['status'] == 'ok'
        assert _declarations(artifacts) == (DeclareClosure(ref=REF, closure=Withdrawal(
            reason=WithdrawalReason(reason=WithdrawalCode.DUPLICATE_OF, ref=SECOND_REF),
        )),)

    async def test_a_defect_cannot_duplicate_itself(self, artifacts):
        await _create_plan(artifacts)

        result = await _withdrawn(artifacts, reason=WithdrawalCode.DUPLICATE_OF.value, duplicate_of=REF)

        assert result['status'] == 'error'
        assert _declarations(artifacts) == ()

    async def test_an_unknown_reason_is_refused_naming_the_allowed_reasons(self, artifacts):
        await _create_plan(artifacts)

        result = await _withdrawn(artifacts, reason='changed_my_mind')

        assert result['status'] == 'error'
        for code in WithdrawalCode:
            assert code.value in result['message']


class TestRetireDefectTest:
    async def test_it_records_a_retirement(self, artifacts):
        await _create_plan(artifacts)

        assert (await _retire(artifacts))['status'] == 'ok'

        assert _declarations(artifacts) == (DeclareRetirement(retirement=Retirement(
            ref=REF, reason=RetirementReason(reason=RetirementCode.FEATURE_REMOVED),
        )),)

    async def test_superseded_by_needs_the_superseding_ref(self, artifacts):
        await _create_plan(artifacts)

        refused = await _retire(artifacts, reason=RetirementCode.SUPERSEDED_BY.value)
        recorded = await _retire(
            artifacts, reason=RetirementCode.SUPERSEDED_BY.value, superseded_by=SECOND_REF,
        )

        assert refused['status'] == 'error'
        assert recorded['status'] == 'ok'
        assert _declarations(artifacts) == (DeclareRetirement(retirement=Retirement(
            ref=REF, reason=RetirementReason(reason=RetirementCode.SUPERSEDED_BY, ref=SECOND_REF),
        )),)

    async def test_an_unknown_reason_is_refused_naming_the_allowed_reasons(self, artifacts):
        await _create_plan(artifacts)

        result = await _retire(artifacts, reason='bored')

        assert result['status'] == 'error'
        for code in RetirementCode:
            assert code.value in result['message']


class TestDeclarationsOnThePlan:
    async def test_a_second_closure_for_a_ref_replaces_the_first(self, artifacts):
        await _create_plan(artifacts)

        await _not_reproducible(artifacts)
        await _withdrawn(artifacts)

        assert _declarations(artifacts) == (DeclareClosure(ref=REF, closure=Withdrawal(
            reason=WithdrawalReason(reason=WithdrawalCode.TEST_WAS_WRONG),
        )),)

    async def test_a_closure_and_a_retirement_for_one_ref_coexist(self, artifacts):
        await _create_plan(artifacts)

        await _not_reproducible(artifacts)
        await _retire(artifacts)

        assert [type(event) for event in _declarations(artifacts)] == [DeclareClosure, DeclareRetirement]

    @pytest.mark.parametrize(
        'declare', [_not_reproducible, _withdrawn, _retire],
        ids=['not_reproducible', 'withdrawn', 'retire'],
    )
    async def test_each_tool_refuses_without_a_plan(self, artifacts, declare):
        result = await declare(artifacts)

        assert result['status'] == 'error'
        assert 'plan' in result['message'].lower()

    @pytest.mark.parametrize(
        'declare', [_not_reproducible, _withdrawn, _retire],
        ids=['not_reproducible', 'withdrawn', 'retire'],
    )
    async def test_a_declaration_keeps_the_plans_confirmation(self, artifacts, declare):
        await _create_plan(artifacts)
        await _add_step(artifacts)
        assert (await _call(artifacts, 'confirm_plan', {}))['status'] == 'ok'
        confirmed_at = artifacts.read_plan()['_finalized_at']

        assert (await declare(artifacts))['status'] == 'ok'

        assert artifacts.read_plan()['_finalized_at'] == confirmed_at
