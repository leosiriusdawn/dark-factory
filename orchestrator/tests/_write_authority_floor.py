"""fused-memory's update_task floor for passthrough-only metadata keys, modelled for orchestrator fakes.

The source is
``fused-memory/src/fused_memory/backends/sqlite_task_backend.py::_PASSTHROUGH_ONLY_REFUSALS``,
enforced by ``::_refuse_passthrough_only_keys`` outside replace and by
``::_assert_passthrough_only_keys`` under replace. Orchestrator does not depend
on fused-memory, so that table is mirrored here, and
``test_fake_metadata_backend.py::test_the_floor_mirrors_the_key_set_fused_memory_refuses``
fails when the two key sets drift.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any

from shared.defects import (
    DEFECT_TEST_RETIREMENTS_METADATA_KEY,
    DEFECTS_METADATA_KEY,
    DefectDeclaration,
    DefectOrigin,
    DefectStatus,
)
from shared.mcp_envelope import McpErrorType
from shared.task_metadata_wire import MetadataMode

from orchestrator.task_write import MetadataWriteFailed

DONE_PROVENANCE_KEY = 'done_provenance'

_DEFECT_RECORDS_REFUSAL = ('defect_records_via_update_task', McpErrorType.DEFECT_RECORDS_WRITE_AUTHORITY)

PASSTHROUGH_ONLY_REFUSALS: Mapping[str, tuple[str, McpErrorType]] = MappingProxyType({
    DONE_PROVENANCE_KEY: ('done_provenance_via_update_task', McpErrorType.DONE_PROVENANCE_WRITE_AUTHORITY),
    DEFECTS_METADATA_KEY: _DEFECT_RECORDS_REFUSAL,
    DEFECT_TEST_RETIREMENTS_METADATA_KEY: _DEFECT_RECORDS_REFUSAL,
})
"""Each passthrough-only key with its refusal's ``error`` code and ``error_type``, in precedence order."""

_ABSENT = object()


def _json_identical(a: object, b: object) -> bool:
    if a is _ABSENT or b is _ABSENT:
        return a is b
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def _moves_key(key: str, stored: Mapping[str, Any], payload: Mapping[str, Any], mode: MetadataMode) -> bool:
    if mode != 'replace':
        return key in payload
    return not _json_identical(stored.get(key, _ABSENT), payload.get(key, _ABSENT))


def write_authority_rejection(
    task_id: str, stored: Mapping[str, Any], payload: Mapping[str, Any], mode: MetadataMode,
) -> dict[str, Any] | None:
    """The reply update_task refuses *payload* with, against the *stored* blob, or None if it lands.

    Outside replace any carried key is refused, an unchanged echo included.
    Under replace a key whose presence or value differs from *stored* is refused.
    """
    for key, (code, error_type) in PASSTHROUGH_ONLY_REFUSALS.items():
        if _moves_key(key, stored, payload, mode):
            return {
                'success': False,
                'error': code,
                'error_type': error_type.value,
                'task_id': task_id,
                'key': key,
            }
    return None


def write_authority_refusal(
    task_id: str, stored: Mapping[str, Any], payload: Mapping[str, Any], mode: MetadataMode,
) -> MetadataWriteFailed | None:
    """``write_authority_rejection``'s reply as the ``MetadataWriteFailed`` Scheduler.update_task raises, or None."""
    reply = write_authority_rejection(task_id, stored, payload, mode)
    return None if reply is None else MetadataWriteFailed.refused(task_id, reply)


def metadata_with_write_authority_records(
    held: Collection[str] = (DEFECTS_METADATA_KEY, DONE_PROVENANCE_KEY),
) -> dict[str, Any]:
    """A fresh task metadata blob carrying the *held* records: one open defect record, a done_provenance, or both."""
    declaration = DefectDeclaration(
        ref='review:11735:ec3e423a17fd',
        origin=DefectOrigin.REVIEW,
        summary='a whole-blob merge write is refused on a task carrying defect records',
        declared_at=datetime(2026, 12, 24, 9, 30, tzinfo=UTC),
        declared_by='claude-task-11735-reviewer',
        status=DefectStatus.OPEN,
    )
    records = {
        DEFECTS_METADATA_KEY: [declaration.model_dump(mode='json')],
        DONE_PROVENANCE_KEY: {'kind': 'merged', 'commit': 'ec3e423a17fd' + '0' * 28},
    }
    unknown = set(held) - records.keys()
    if unknown:
        raise ValueError(f'no seed record for {sorted(unknown)}; held must name keys among {sorted(records)}')
    return {key: value for key, value in records.items() if key in held}
