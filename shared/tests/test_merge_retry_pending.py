"""The ``metadata.merge_retry_pending`` stamp: its key, its model and its builder in one home."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from shared.merge_retry_pending import (
    MERGE_RETRY_PENDING_KEY,
    MergeRetryPending,
    merge_retry_pending_stamp,
)
from shared.task_metadata import parse_metadata, registered_metadata_submodel

_WELL_FORMED_SLICE = {
    'branch_head': 'a' * 40,
    'base_sha': 'b' * 40,
    'resolved_at': '2026-07-20T05:00:00+00:00',
}


def test_the_key_is_registered_with_the_model() -> None:
    assert registered_metadata_submodel(MERGE_RETRY_PENDING_KEY) is MergeRetryPending


def test_the_builder_keeps_the_persisted_key_names() -> None:
    stamp = merge_retry_pending_stamp(
        branch_head='a' * 40,
        base_sha='b' * 40,
        recorded_at=datetime(2026, 7, 20, 5, 0, tzinfo=UTC),
    )
    assert stamp == _WELL_FORMED_SLICE


def test_the_builders_value_passes_the_write_boundary() -> None:
    stamp = merge_retry_pending_stamp(
        branch_head='a' * 40,
        base_sha='b' * 40,
        recorded_at=datetime(2026, 7, 20, 5, 0, tzinfo=UTC),
    )
    model, warnings = parse_metadata(
        {MERGE_RETRY_PENDING_KEY: stamp}, direction='write', enforce=True,
    )
    assert warnings == []
    assert isinstance((model.model_extra or {}).get(MERGE_RETRY_PENDING_KEY), MergeRetryPending)


class TestMergeRetryPendingModel:
    """The MergeRetryPending sub-model in isolation."""

    def test_constructs_with_required_fields(self) -> None:
        m = MergeRetryPending.model_validate(_WELL_FORMED_SLICE)
        assert m.branch_head == 'a' * 40
        assert m.base_sha == 'b' * 40
        assert m.resolved_at == '2026-07-20T05:00:00+00:00'

    def test_missing_branch_head_raises(self) -> None:
        with pytest.raises(ValidationError):
            MergeRetryPending.model_validate(
                {'base_sha': 'b' * 40, 'resolved_at': '2026-07-20T05:00:00+00:00'},
            )

    def test_extra_fields_allowed_and_round_trip(self) -> None:
        # extra='allow' so a newer writer's field survives round-trip.
        m = MergeRetryPending.model_validate({'x_note': 'keep', **_WELL_FORMED_SLICE})
        assert m.model_dump()['x_note'] == 'keep'
