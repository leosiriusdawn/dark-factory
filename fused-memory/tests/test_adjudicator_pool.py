"""The account pool a maintenance adjudicator's CLI calls run on (task 10768).

Every roster here is a test roster from :mod:`shared.testing_reserve` with fake
tokens set through monkeypatch, so no real credential is ever read.
"""

from __future__ import annotations

import json
import os

import aiosqlite
import pytest
from shared import usage_gate as usage_gate_module
from shared.config_models import UsageCapConfig
from shared.cost_store import CostStore
from shared.testing_reserve import RESERVE_ACCOUNT, fake_tokens, write_reserve_accounts_file

from fused_memory.maintenance import adjudicator_pool
from fused_memory.maintenance.adjudicator_pool import (
    NoPoolAccount,
    load_checkout_env,
    maintenance_pool,
)
from fused_memory.models.invocation_ledger import InvocationLedger, LedgerRole

(_TOKEN_ENV,) = fake_tokens(('max-t',))


def _set_tokens(monkeypatch: pytest.MonkeyPatch, names: tuple[str, ...]) -> None:
    for env, token in fake_tokens(names).items():
        monkeypatch.setenv(env, token)


class TestThePool:
    @pytest.mark.asyncio
    async def test_a_roster_whose_token_resolves_yields_a_gate_over_it(self, tmp_path, monkeypatch):
        roster = write_reserve_accounts_file(tmp_path, ('max-t',), block=None)
        _set_tokens(monkeypatch, ('max-t',))

        async with maintenance_pool(UsageCapConfig(accounts_file=str(roster))) as gate:
            assert gate.account_names == ('max-t',)

    @pytest.mark.asyncio
    async def test_it_never_falls_back_to_the_host_login(self, tmp_path, monkeypatch):
        roster = write_reserve_accounts_file(tmp_path, ('max-t',), block=None)
        monkeypatch.delenv(_TOKEN_ENV, raising=False)
        credentials = tmp_path / '.claude' / '.credentials.json'
        credentials.parent.mkdir()
        credentials.write_text(json.dumps({'claudeAiOauth': {'accessToken': 'host-login-token'}}))
        monkeypatch.setenv('HOME', str(tmp_path))
        # The gate reads the host login from this constant, fixed at import, so
        # a HOME redirect alone would never reach it.
        monkeypatch.setattr(usage_gate_module, 'CREDENTIALS_PATH', credentials)
        opted_in = UsageCapConfig(accounts_file=str(roster), fallback_to_default_credential=True)

        with pytest.raises(NoPoolAccount) as refused:
            async with maintenance_pool(opted_in):
                pytest.fail('a pool with no resolved account was entered')

        message = str(refused.value)
        assert str(roster) in message
        assert 'max-t' in message
        assert _TOKEN_ENV in message
        assert 'never use the host login' in message

    @pytest.mark.asyncio
    async def test_the_refusal_names_the_env_file_it_looked_in_and_that_it_is_missing(
        self, tmp_path, monkeypatch,
    ):
        """A run from a linked worktree's venv looks for a .env the worktree does not carry."""
        roster = write_reserve_accounts_file(tmp_path, ('max-t',), block=None)
        monkeypatch.delenv(_TOKEN_ENV, raising=False)
        missing = tmp_path / 'worktree' / '.env'
        monkeypatch.setattr(adjudicator_pool, 'CHECKOUT_ENV_FILE', missing)

        with pytest.raises(NoPoolAccount) as refused:
            async with maintenance_pool(UsageCapConfig(accounts_file=str(roster))):
                pytest.fail('a pool with no resolved account was entered')

        message = str(refused.value)
        assert f'{missing}, which does not exist' in message

    @pytest.mark.asyncio
    async def test_the_refusal_names_the_env_file_it_loaded(self, tmp_path, monkeypatch):
        roster = write_reserve_accounts_file(tmp_path, ('max-t',), block=None)
        monkeypatch.delenv(_TOKEN_ENV, raising=False)
        present = tmp_path / '.env'
        present.write_text('UNRELATED=1\n')
        monkeypatch.setattr(adjudicator_pool, 'CHECKOUT_ENV_FILE', present)

        with pytest.raises(NoPoolAccount) as refused:
            async with maintenance_pool(UsageCapConfig(accounts_file=str(roster))):
                pytest.fail('a pool with no resolved account was entered')

        message = str(refused.value)
        assert str(present) in message
        assert 'does not exist' not in message

    @pytest.mark.asyncio
    async def test_no_usage_cap_is_refused(self):
        with pytest.raises(NoPoolAccount):
            async with maintenance_pool(None):
                pytest.fail('a pool with no usage_cap was entered')

    @pytest.mark.asyncio
    async def test_a_disabled_usage_cap_is_refused(self, tmp_path, monkeypatch):
        roster = write_reserve_accounts_file(tmp_path, ('max-t',), block=None)
        _set_tokens(monkeypatch, ('max-t',))

        with pytest.raises(NoPoolAccount):
            async with maintenance_pool(UsageCapConfig(enabled=False, accounts_file=str(roster))):
                pytest.fail('a disabled pool was entered')


class TestRecording:
    @pytest.mark.asyncio
    async def test_the_gates_account_events_land_under_the_runs_own_ledger(
        self, tmp_path, monkeypatch,
    ):
        names = ('max-t', RESERVE_ACCOUNT)  # the default reserve block names RESERVE_ACCOUNT
        roster = write_reserve_accounts_file(tmp_path, names)
        _set_tokens(monkeypatch, names)
        db_path = tmp_path / 'curator_events.db'

        async with CostStore(db_path) as store:
            ledger = InvocationLedger(store, LedgerRole.LINK_ADJUDICATOR, 'pool-run', 'proj')
            async with maintenance_pool(UsageCapConfig(accounts_file=str(roster)), ledger) as gate:
                # The body awaits nothing: the row is still owed when the context exits,
                # so only the pool's own teardown can deliver it.
                assert gate.run_id == 'pool-run'

        async with (
            aiosqlite.connect(db_path) as db,
            db.execute('SELECT event_type, run_id FROM account_events') as cursor,
        ):
            events = list(await cursor.fetchall())
        assert ('reserve_config', 'pool-run') in events


class TestTeardown:
    @pytest.mark.asyncio
    async def test_a_failing_shutdown_does_not_mask_the_bodys_exception(
        self, tmp_path, monkeypatch,
    ):
        roster = write_reserve_accounts_file(tmp_path, ('max-t',), block=None)
        _set_tokens(monkeypatch, ('max-t',))

        with pytest.raises(ValueError, match='the body failed'):
            async with maintenance_pool(UsageCapConfig(accounts_file=str(roster))) as gate:
                shut_down = gate.shutdown

                async def failing_shutdown() -> None:
                    await shut_down()
                    raise RuntimeError('the teardown failed')

                monkeypatch.setattr(gate, 'shutdown', failing_shutdown)
                raise ValueError('the body failed')


class TestLoadCheckoutEnv:
    def test_it_sets_what_the_file_defines_and_keeps_what_is_already_set(
        self, tmp_path, monkeypatch,
    ):
        monkeypatch.delenv('PYTHON_DOTENV_DISABLED', raising=False)
        env_file = tmp_path / '.env'
        env_file.write_text('POOL_TEST_FROM_FILE=from-file\nPOOL_TEST_ALREADY_SET=from-file\n')
        # setenv then delenv: the undo removes whatever dotenv sets.
        monkeypatch.setenv('POOL_TEST_FROM_FILE', 'placeholder')
        monkeypatch.delenv('POOL_TEST_FROM_FILE')
        monkeypatch.setenv('POOL_TEST_ALREADY_SET', 'exported')

        load_checkout_env(env_file=env_file)

        assert os.environ['POOL_TEST_FROM_FILE'] == 'from-file'
        assert os.environ['POOL_TEST_ALREADY_SET'] == 'exported'
