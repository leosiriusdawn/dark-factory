"""The Recent verifies list's wire shape.

One purpose: :func:`verifies_wire` turns a
shared/src/shared/runs_read/merge_lane.py::MergeVerifyActivity into the JSON
value the Merge Queue tab's "Recent verifies" panel reads
(``plans/merge-chain-visibility-prd.md`` A-8547). It is pure: the leg that
reads runs.db and stamps the Datum is
dashboard/src/dashboard/data/merge_queue.py::recent_verifies, so this module
holds no Datum, reads no clock and imports nothing from ``merge_queue.py``.

Values are served as stored: ``runner_reason``, ``base_relation``, a cancel's
``cause`` and a void's ``killer_site`` are the orchestrator's vocabularies
(task 8523, ``orchestrator/src/orchestrator/merge_verify_facts.py``,
``merge_lane/verify_cancellation.py``, ``merge_lane/dead_base_ledger.py``),
which the dashboard cannot import. A key the row does not carry is served
null, never a default.
"""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import TypedDict

from shared.runs_read.merge_lane import (
    MergeVerifyActivity,
    MergeVerifyRow,
    VerdictVoidRow,
    VerifyCancelRow,
)

MEMBERS_RECORDED_FROM = datetime(2026, 11, 15, 11, 19, tzinfo=UTC)
"""When task 9908 began recording ``chain_task_ids`` on the merge lane's verify rows."""


class MembersReading(StrEnum):
    """What a row's absent or present member list means."""

    RECORDED = 'recorded'
    BEFORE_9908 = 'before_9908'
    NOT_RECORDED = 'not_recorded'


class VerifyWireRow(TypedDict):
    task_id: str | None
    timestamp: str
    runner: str | None
    passed: bool | None
    duration_ms: int | None
    runner_reason: str | None
    base_relation: str | None
    chain_items: int | None
    deep: bool
    members: list[str] | None
    members_reading: str
    chain_id: str | None


class CancelWireRow(TypedDict):
    task_id: str | None
    timestamp: str
    cause: str
    elapsed_ms: int | None
    fraction: float | None
    host: str | None


class VoidWireRow(TypedDict):
    task_id: str | None
    timestamp: str
    item_commit: str | None
    killer_site: str | None
    verify_elapsed_ms: int | None
    chain_id: str | None


class CancelledWire(TypedDict):
    rows: list[CancelWireRow]
    total: int


class VoidedWire(TypedDict):
    rows: list[VoidWireRow]
    total: int


class VerifiesWire(TypedDict):
    """The panel's value; every row list is newest first."""

    rows: list[VerifyWireRow]
    total: int
    cancelled: CancelledWire
    voided: VoidedWire


def members_reading_of(row: MergeVerifyRow) -> MembersReading:
    """RECORDED when the row names its members; else whether it predates task 9908."""
    if row.chain_task_ids:
        return MembersReading.RECORDED
    if row.timestamp < MEMBERS_RECORDED_FROM:
        return MembersReading.BEFORE_9908
    return MembersReading.NOT_RECORDED


def _verify_wire(row: MergeVerifyRow) -> VerifyWireRow:
    reading = members_reading_of(row)
    return {
        'task_id': row.task_id,
        'timestamp': row.timestamp.isoformat(),
        'runner': row.runner,
        'passed': row.passed,
        'duration_ms': row.duration_ms,
        'runner_reason': row.runner_reason,
        'base_relation': row.base_relation,
        'chain_items': row.chain_items,
        'deep': row.deep,
        'members': list(row.chain_task_ids or ()) if reading is MembersReading.RECORDED else None,
        'members_reading': reading.value,
        'chain_id': row.chain_id,
    }


def _cancel_wire(row: VerifyCancelRow) -> CancelWireRow:
    return {
        'task_id': row.task_id,
        'timestamp': row.timestamp.isoformat(),
        'cause': row.cause,
        'elapsed_ms': row.elapsed_ms,
        'fraction': row.fraction,
        'host': row.host,
    }


def _void_wire(row: VerdictVoidRow) -> VoidWireRow:
    return {
        'task_id': row.task_id,
        'timestamp': row.timestamp.isoformat(),
        'item_commit': row.item_commit,
        'killer_site': row.killer_site,
        'verify_elapsed_ms': row.verify_elapsed_ms,
        'chain_id': row.chain_id,
    }


def verifies_wire(activity: MergeVerifyActivity) -> VerifiesWire:
    """The panel's value: verify rows and total, plus the cancelled and voided sub-lists, newest first."""
    return {
        'rows': [_verify_wire(row) for row in activity.verifies],
        'total': activity.verify_total,
        'cancelled': {
            'rows': [_cancel_wire(row) for row in activity.cancels],
            'total': activity.cancel_total,
        },
        'voided': {
            'rows': [_void_wire(row) for row in activity.voids],
            'total': activity.void_total,
        },
    }
