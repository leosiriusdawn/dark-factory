"""How a reconciliation failure's sqlite3 classification is logged, and the
best-effort await that logs a bookkeeping operation's failure with it instead of
raising.

The classification itself is
``fused-memory/src/fused_memory/utils/sqlite_classification.py::sqlite_classification``.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Mapping
from typing import TypeVar

from fused_memory.utils.sqlite_classification import sqlite_classification

_T = TypeVar('_T')


def sqlite_log_fields(run_id: str, classified: Mapping[str, object]) -> str:
    """The ``run_id=… sqlite_errorname=… sqlite_errorcode=…`` fields of a
    classified failure line; *classified* is ``sqlite_classification``'s
    dict or a record that embeds it."""
    return (
        f"run_id={run_id} sqlite_errorname={classified['sqlite_errorname']} "
        f"sqlite_errorcode={classified['sqlite_errorcode']}"
    )


async def await_best_effort(
    operation: Awaitable[_T],
    *,
    what: str,
    run_id: str,
    logger: logging.Logger,
    level: int,
) -> _T | None:
    """Await *operation* and return its value; an Exception is logged on
    *logger* at *level* as ``<what> failed: …`` with its classification, and
    None is returned instead. Cancellation propagates."""
    try:
        return await operation
    except Exception as err:
        logger.log(
            level, '%s failed: %r (%s)',
            what, err, sqlite_log_fields(run_id, sqlite_classification(err)),
        )
    return None
