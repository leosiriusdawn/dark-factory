"""The account pool a maintenance adjudicator's CLI calls run on.

The link-heal adjudicator and the overtaken-claim judge run on the fleet roster
that ``usage_cap`` names, never on the host's ``~/.claude`` login (task 10768).
The policy is the one ``scripts/legibility/account_pool.py::build_pool`` and
``scripts/sitting/nightly_prepare.py::run`` encode: the tokens come from the
checkout's ``.env``, the default-credential fallback is off, and an empty pool
is refused rather than worked around.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import TYPE_CHECKING

from dotenv import load_dotenv
from shared.project_layout import source_checkout
from shared.usage_gate import UsageGate

from fused_memory.utils.gate_recording import attach_recording_store

if TYPE_CHECKING:
    from shared.config_models import UsageCapConfig

    from fused_memory.models.invocation_ledger import InvocationLedger

CHECKOUT_ENV_FILE = source_checkout() / '.env'

_RULE = 'the maintenance adjudicators never use the host login'


class NoPoolAccount(Exception):
    """No pool account resolved, and a maintenance adjudicator never falls back to the host login."""


@contextlib.asynccontextmanager
async def maintenance_pool(
    usage_cap: UsageCapConfig | None, ledger: InvocationLedger | None = None,
) -> AsyncIterator[UsageGate]:
    """A gate over the *usage_cap* roster, owned for the context's life and always shut down.

    Raises :class:`NoPoolAccount` on entry when there is no enabled roster or no
    account of it resolves a token. With *ledger*, the gate's account events are
    recorded in the run's own store under its run id. Precedent for the owning
    context: ``orchestrator/src/orchestrator/evals/eval_gate.py::owned_usage_gate``.
    """
    if usage_cap is None or not usage_cap.enabled:
        raise NoPoolAccount(f'no enabled usage_cap names an account pool: {_RULE}')
    gate = UsageGate(usage_cap.model_copy(update={'fallback_to_default_credential': False}))
    try:
        if gate.account_count == 0:
            raise NoPoolAccount(_empty_pool_message(usage_cap))
        if ledger is not None:
            attach_recording_store(gate, ledger.cost_store, ledger.run_id)
        yield gate
    finally:
        await gate.shutdown()


def _empty_pool_message(usage_cap: UsageCapConfig) -> str:
    roster = usage_cap.accounts_file or 'inline accounts'
    accounts = ', '.join(
        f'{account.name} (${account.oauth_token_env})' for account in usage_cap.accounts
    ) or 'none'
    return (
        f'no account of the pool in {roster} resolved a token; configured: {accounts}. '
        f'Set the token variables (the checkout .env holds them): {_RULE}'
    )


def load_checkout_env(env_file: Path = CHECKOUT_ENV_FILE) -> None:
    """Load the pool tokens from *env_file*, the checkout's ``.env``; an already-set variable wins.

    The timer wrappers source the same file, so an operator run needs no exported
    token. The path is explicit, never a ``load_dotenv()`` search, for the reason
    ``scripts/legibility/account_pool.py::build_pool`` gives.
    """
    load_dotenv(env_file, override=False)
