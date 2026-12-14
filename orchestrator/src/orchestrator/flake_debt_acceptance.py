"""Record and read won't-fix acceptances of flake-debt cycles (plans/flake-ledger-prd.md
§5.9's accepted exception, task 13113).

The ledger closes a debt cycle only on a ``done`` owner, so a row whose owner a human
cancelled under a won't-fix ruling stays open for good.  An acceptance records that ruling
against the cycle and owner it covers, ``(test_id, open_count, owner_task_id)``, in its own
table, ``flake_debt_acceptance``, in the ledger's ``runs.db``.  Only :func:`accept_debt`
writes it, through the operator verb ``orchestrator flake-ledger-accept``.

:meth:`DebtAcceptance.holds_for` is the one definition of an acceptance that holds: the row
is still that open cycle with that owner, and the owner reads cancelled or gone.
:func:`accept_debt` checks it at write time against a live owner read; the report and the
class-2 age backstop check it at use.  A recurrence re-points the owner through
``flake_ledger.open_debt``, so the acceptance stops covering the row by construction.

Like the ledger, no entry point raises (§8.3, B12), and nothing here writes task state
(§5.9's coupling rule).
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections.abc import Sequence
from dataclasses import astuple, dataclass, fields
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync
from shared.task_statuses import OwnerLiveness, owner_liveness

from orchestrator.flake_ledger import DebtRow, FlakeLedgerTaskClient, OwnerRead, read_open_debt

logger = logging.getLogger(__name__)

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS flake_debt_acceptance (
    test_id        TEXT    NOT NULL,
    open_count     INTEGER NOT NULL,
    owner_task_id  TEXT    NOT NULL,
    ruling         TEXT    NOT NULL,
    accepted_at    TEXT    NOT NULL,
    PRIMARY KEY (test_id, open_count, owner_task_id)
);
"""


@dataclass(frozen=True)
class DebtAcceptance:
    """A human's won't-fix ruling on one debt cycle and the owner it cancelled."""

    test_id: str
    open_count: int
    owner_task_id: str
    ruling: str
    accepted_at: str

    def covers(self, row: DebtRow) -> bool:
        """*row* is open and is still the cycle and owner this acceptance names."""
        return row.resolved_at is None and (
            (row.test_id, row.open_count, row.owner_task_id)
            == (self.test_id, self.open_count, self.owner_task_id)
        )

    def holds_for(self, row: DebtRow, owner: OwnerLiveness) -> bool:
        """This acceptance covers *row* and *owner*, read live, is cancelled or gone."""
        return self.covers(row) and owner is OwnerLiveness.CLOSED


_COLUMNS = ', '.join(f.name for f in fields(DebtAcceptance))
_SELECT_BY_KEY = (
    f'SELECT {_COLUMNS} FROM flake_debt_acceptance '
    'WHERE test_id = ? AND open_count = ? AND owner_task_id = ?'
)


class AcceptRefusal(StrEnum):
    NO_LEDGER = 'no_ledger'
    NO_OPEN_DEBT = 'no_open_debt'
    UNOWNED = 'unowned'
    OWNER_UNREADABLE = 'owner_unreadable'
    OWNER_NOT_CLOSED = 'owner_not_closed'
    NO_RULING = 'no_ruling'
    LEDGER_FAILED = 'ledger_failed'


@dataclass(frozen=True)
class AcceptRefused:
    """Why :func:`accept_debt` recorded nothing."""

    refusal: AcceptRefusal
    detail: str


def _open(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
        conn.executescript(_SCHEMA)
    except BaseException:
        conn.close()
        raise
    return conn


def _utc_stamp(now: datetime | None) -> str:
    instant = datetime.now(UTC) if now is None else now
    if instant.tzinfo is None:
        instant = instant.replace(tzinfo=UTC)
    return instant.astimezone(UTC).isoformat()


async def accept_debt(
    db_path: Path,
    test_id: str,
    *,
    ruling: str,
    task_client: FlakeLedgerTaskClient,
    owner_read_budget_secs: float,
    now: datetime | None = None,
) -> DebtAcceptance | AcceptRefused:
    """Record *ruling* as a won't-fix acceptance of *test_id*'s open debt cycle.

    Refused unless the ruling is non-blank, the ledger exists and reads, the row is open
    and owned, and a live read of its owner, answered within *owner_read_budget_secs*,
    classifies it cancelled or gone.  Re-accepting a cycle and owner already accepted
    returns the first acceptance unchanged.
    """
    try:
        return await _accept(
            db_path, test_id, ruling=ruling, task_client=task_client,
            owner_read_budget_secs=owner_read_budget_secs, now=now,
        )
    except Exception:
        logger.warning(
            'flake_debt_acceptance: failed to record an acceptance for test_id=%s in %s',
            test_id,
            db_path,
            exc_info=True,
        )
        return AcceptRefused(AcceptRefusal.LEDGER_FAILED, f'the ledger at {db_path} failed')


async def _accept(
    db_path: Path,
    test_id: str,
    *,
    ruling: str,
    task_client: FlakeLedgerTaskClient,
    owner_read_budget_secs: float,
    now: datetime | None,
) -> DebtAcceptance | AcceptRefused:
    cited = ruling.strip()
    if not cited:
        return AcceptRefused(AcceptRefusal.NO_RULING, 'cite who ruled, when, and the item')
    if not db_path.exists():
        return AcceptRefused(AcceptRefusal.NO_LEDGER, f'no ledger at {db_path}')
    open_rows = read_open_debt(db_path)
    if open_rows is None:
        return AcceptRefused(
            AcceptRefusal.LEDGER_FAILED, f'the open debt rows in {db_path} could not be read',
        )
    row = next((open_row for open_row in open_rows if open_row.test_id == test_id), None)
    if row is None:
        return AcceptRefused(AcceptRefusal.NO_OPEN_DEBT, f'{test_id} has no open debt row')
    if row.owner_task_id is None:
        return AcceptRefused(
            AcceptRefusal.UNOWNED, f'{test_id} cycle {row.open_count} has no owner to accept',
        )
    owner = await _read_owner(task_client, row.owner_task_id, budget_secs=owner_read_budget_secs)
    if isinstance(owner, AcceptRefused):
        return owner
    candidate = DebtAcceptance(
        test_id=row.test_id,
        open_count=row.open_count,
        owner_task_id=row.owner_task_id,
        ruling=cited,
        accepted_at=_utc_stamp(now),
    )
    if not candidate.holds_for(row, owner_liveness(owner.status)):
        return AcceptRefused(
            AcceptRefusal.OWNER_NOT_CLOSED,
            f'owner {row.owner_task_id} reads {owner.status}, not cancelled or gone',
        )
    return _record(db_path, candidate)


async def _read_owner(
    task_client: FlakeLedgerTaskClient, owner_task_id: str, *, budget_secs: float,
) -> OwnerRead | AcceptRefused:
    try:
        task, error = await asyncio.wait_for(
            task_client.get_task(owner_task_id), timeout=budget_secs,
        )
    except Exception as exc:
        task, error = None, exc
    if error is not None:
        logger.warning(
            'flake_debt_acceptance: could not read owner %s', owner_task_id, exc_info=error,
        )
        return AcceptRefused(
            AcceptRefusal.OWNER_UNREADABLE, f'owner {owner_task_id} could not be read: {error!r}',
        )
    return OwnerRead(owner_task_id, task)


def _record(db_path: Path, candidate: DebtAcceptance) -> DebtAcceptance:
    key = (candidate.test_id, candidate.open_count, candidate.owner_task_id)
    conn = _open(db_path)
    try:
        with conn:
            conn.execute(
                f'INSERT INTO flake_debt_acceptance ({_COLUMNS}) VALUES (?, ?, ?, ?, ?) '
                'ON CONFLICT DO NOTHING',
                astuple(candidate),
            )
        stored = conn.execute(_SELECT_BY_KEY, key).fetchone()
    finally:
        conn.close()
    return DebtAcceptance(*stored)


def acceptances_covering(
    db_path: Path, rows: Sequence[DebtRow],
) -> dict[str, DebtAcceptance] | None:
    """Each of *rows*' test ids mapped to the acceptance that covers that row, on one
    connection; rows no acceptance covers are left out.  ``None`` when the read failed."""
    owned = [row for row in rows if row.owner_task_id is not None]
    if not owned:
        return {}
    try:
        conn = _open(db_path)
        try:
            found = [
                conn.execute(
                    _SELECT_BY_KEY, (row.test_id, row.open_count, row.owner_task_id),
                ).fetchone()
                for row in owned
            ]
        finally:
            conn.close()
    except Exception:
        logger.warning(
            'flake_debt_acceptance: failed to read acceptances from %s', db_path, exc_info=True,
        )
        return None
    return {
        row.test_id: acceptance
        for row, stored in zip(owned, found, strict=True)
        if stored is not None and (acceptance := DebtAcceptance(*stored)).covers(row)
    }
