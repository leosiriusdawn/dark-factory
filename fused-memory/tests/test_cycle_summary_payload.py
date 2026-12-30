"""Tests for fused_memory/recon_state/cycle_summary_payload.py: what a cycle_summary row's payload records."""

from __future__ import annotations

import json

import pytest

from fused_memory.models.reconciliation import StageAgentOutcome
from fused_memory.recon_state.cycle_summary_payload import decode_cycle_summary_agent_outcome
from fused_memory.recon_state.recon_ledger import ReconLedgerRecord


def _cycle_summary_row(payload_json: str) -> ReconLedgerRecord:
    return ReconLedgerRecord(
        project_id='proj',
        record_kind='cycle_summary',
        payload_json=payload_json,
        state='active',
        created_at='2026-12-30T00:00:00+00:00',
        flag_type='memory_consolidator',
        run_id='run-1',
    )


@pytest.mark.parametrize('outcome', StageAgentOutcome)
def test_a_recorded_outcome_decodes_to_its_member(outcome):
    row = _cycle_summary_row(json.dumps({'agent_outcome': outcome.value}))

    assert decode_cycle_summary_agent_outcome(row) is outcome


@pytest.mark.parametrize(
    'payload_json',
    [
        pytest.param('{"remediation": false}', id='key-absent'),
        pytest.param('{"agent_outcome": null}', id='explicit-null'),
        pytest.param('{"agent_outcome": "exploded"}', id='unknown-value'),
        pytest.param('not json', id='not-json'),
        pytest.param('["completed"]', id='not-an-object'),
    ],
)
def test_a_payload_that_records_no_outcome_decodes_to_none(payload_json):
    assert decode_cycle_summary_agent_outcome(_cycle_summary_row(payload_json)) is None
