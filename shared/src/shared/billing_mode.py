"""Which Anthropic billing an agent invocation runs under: a direct API key, or the OAuth account pool."""

from __future__ import annotations

import enum
import logging
from collections.abc import Mapping

from shared.backends import Backend
from shared.secret_env import ENDPOINT_BASE_URL_VAR

__all__ = ['ANTHROPIC_API_KEY_VAR', 'BillingMode', 'bills_api_key', 'invocation_billing_mode']

logger = logging.getLogger(__name__)

ANTHROPIC_API_KEY_VAR = 'ANTHROPIC_API_KEY'


class BillingMode(enum.StrEnum):
    API = 'api'
    POOL = 'pool'


def bills_api_key(env: Mapping[str, str] | None) -> bool:
    if not env or ENDPOINT_BASE_URL_VAR in env:
        return False
    return bool(env.get(ANTHROPIC_API_KEY_VAR, '').strip())


def invocation_billing_mode(
    declared: BillingMode,
    *,
    backend: str,
    child_env: Mapping[str, str] | None,
    role: str,
) -> BillingMode | None:
    """The billing an invocation's ledger row records: *declared*, narrowed to pool when keyless.

    API only when api was declared and *child_env* carries a direct key; POOL
    for every other claude invocation, including a key-carrying env under a
    declared pool, which the CLI bills to the key (the orchestrator config
    warns about that route at load); None for a non-claude backend.
    """
    if backend != Backend.CLAUDE:
        return None
    if declared is not BillingMode.API:
        return BillingMode.POOL
    if bills_api_key(child_env):
        return BillingMode.API
    logger.warning(
        'billing_mode is api but role %s carries no %s in its child env; '
        'this invocation bills a pool OAuth account',
        role,
        ANTHROPIC_API_KEY_VAR,
    )
    return BillingMode.POOL
