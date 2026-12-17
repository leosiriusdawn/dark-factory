"""The reconciliation subsystem's single usage gate, built from its config (task 11783)."""

import asyncio
import contextlib
import json
import sqlite3

import pytest
from shared.config_models import AccountConfig, UsageCapConfig
from shared.cost_store import CostStore
from shared.testing_reserve import DEFAULT_RESERVE_BLOCK, fake_tokens, write_reserve_accounts_file
from shared.usage_gate import UsageGate

from fused_memory.config.schema import ReconciliationConfig
from fused_memory.reconciliation.harness import build_reconciliation_usage_gate


def test_no_gate_when_the_reconciliation_usage_cap_is_disabled():
    config = ReconciliationConfig(usage_cap=UsageCapConfig(enabled=False))

    assert build_reconciliation_usage_gate(config) is None


@pytest.mark.asyncio
async def test_an_enabled_usage_cap_builds_a_gate_over_its_accounts(monkeypatch):
    monkeypatch.setenv('TEST_RECON_TOKEN_A', 'fake-token-acct-a')
    config = ReconciliationConfig(
        usage_cap=UsageCapConfig(
            accounts=[AccountConfig(name='acct-a', oauth_token_env='TEST_RECON_TOKEN_A')],
            wait_for_reset=False,
        ),
    )

    gate = build_reconciliation_usage_gate(config)
    try:
        assert isinstance(gate, UsageGate)
        assert gate.account_count == 1
    finally:
        if gate is not None:
            await gate.shutdown()


def _reserve_config(tmp_path, monkeypatch) -> ReconciliationConfig:
    """A reconciliation config over the testing_reserve pool, its block admitting reconciliation."""
    for name, value in fake_tokens().items():
        monkeypatch.setenv(name, value)
    accounts = write_reserve_accounts_file(
        tmp_path,
        block={**DEFAULT_RESERVE_BLOCK, 'admit_background_roles': ['reconciliation']},
    )
    return ReconciliationConfig(
        usage_cap=UsageCapConfig(
            accounts_file=str(accounts), wait_for_reset=False, auth_reprobe_enabled=False,
        ),
    )


def _account_events(db_path) -> list[tuple[str, str | None, dict]]:
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        rows = conn.execute(
            'SELECT event_type, run_id, details FROM account_events ORDER BY id'
        ).fetchall()
    return [(event_type, run_id, json.loads(details)) for event_type, run_id, details in rows]


async def _landed_account_events(db_path) -> list[tuple[str, str | None, dict]]:
    """The account events once the gate's fire-and-forget write has landed: gate shutdown
    cancels a pending write, so a test must wait for it first. The per-test timeout is the only
    hang backstop."""
    while not (events := _account_events(db_path)):
        await asyncio.sleep(0)
    return events


@pytest.mark.asyncio
async def test_given_a_store_the_gate_records_its_reserve_config_under_its_own_run(
    tmp_path, monkeypatch,
):
    config = _reserve_config(tmp_path, monkeypatch)
    db_path = tmp_path / 'curator_events.db'
    store = CostStore(db_path)
    await store.open()
    try:
        gate = build_reconciliation_usage_gate(config, cost_store=store)
        assert gate is not None
        try:
            [(event_type, run_id, details)] = await _landed_account_events(db_path)
        finally:
            await gate.shutdown()
    finally:
        await store.close()

    assert event_type == 'reserve_config'
    assert details['state'] == 'active'
    assert details['admit_background_roles'] == ['reconciliation']
    assert run_id is not None
    assert run_id == gate.run_id


@pytest.mark.asyncio
async def test_without_a_store_the_gate_records_nothing(tmp_path, monkeypatch):
    gate = build_reconciliation_usage_gate(_reserve_config(tmp_path, monkeypatch))
    try:
        assert isinstance(gate, UsageGate)
        assert gate.run_id is None
    finally:
        if gate is not None:
            await gate.shutdown()
