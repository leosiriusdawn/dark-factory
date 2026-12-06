"""How a reconciler records the outcome of an interceptor write."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from shared.mcp_envelope import write_failure_reason

from fused_memory.reconciliation.journal import ReconciliationJournal

__all__ = ['WriteOutcome', 'WriteResult', 'journalled_write', 'write_error_code']

logger = logging.getLogger(__name__)


def write_error_code(resp: object) -> str:
    """The stable aggregation code for an interceptor write classified as
    rejected via ``interceptor_write_succeeded``.

    ``error_type`` (a machine code, e.g. BacklogVerdict's
    ``ReconciliationBacklogExceeded``) is preferred over ``error`` (a
    rendered human message) so operators can aggregate journal rows and
    ``hints_skipped`` actions by equality -- task 1215.  Rejection shapes
    carrying neither key, and the non-dict shapes, collapse to
    ``'unknown'`` so a queryable code is always recorded.

    Sole owner of that precedence and that fallback: every classified
    interceptor write in reconciliation/targeted.py and
    reconciliation/cancel_backstop.py routes through here, and hand-rolled
    copies had already drifted apart on the fallback (task 4977 review).
    """
    code = (resp.get('error_type') or resp.get('error')) if isinstance(resp, dict) else None
    return str(code) if code else 'unknown'


class WriteOutcome(StrEnum):
    LANDED = 'landed'
    REFUSED = 'refused'
    RAISED = 'raised'


@dataclass(frozen=True)
class WriteResult:
    outcome: WriteOutcome
    reply: object = None


async def journalled_write(
    journal: ReconciliationJournal,
    run_id: str,
    *,
    target: str,
    operation: str,
    detail: Mapping[str, Any],
    write: Callable[[], Awaitable[object]],
    describe: str,
    refusable: bool = True,
) -> WriteResult:
    """Run *write*; when it raises, or its reply is a refusal, log it and journal a ``skip``
    row of *detail* plus the ``error``. What a landed write journals is the caller's.

    A refusal is a reply ``shared.mcp_envelope.write_failure_reason`` names a failure, the
    predicate ``interceptor_write_succeeded`` wraps; a write whose reply is not an
    interceptor's (*refusable* false) fails only by raising.
    """
    try:
        reply = await write()
    except Exception as exc:
        logger.warning('%s failed: %s', describe, exc)
        await journal.add_run_action(
            run_id, 'skip', target, operation,
            {**detail, 'error': str(exc)[:200]}, causation_id=run_id,
        )
        return WriteResult(WriteOutcome.RAISED)
    if refusable and write_failure_reason(reply) is not None:
        error_code = write_error_code(reply)
        logger.warning('%s refused: %s', describe, error_code)
        await journal.add_run_action(
            run_id, 'skip', target, operation,
            {**detail, 'error': error_code}, causation_id=run_id,
        )
        return WriteResult(WriteOutcome.REFUSED, reply)
    return WriteResult(WriteOutcome.LANDED, reply)
