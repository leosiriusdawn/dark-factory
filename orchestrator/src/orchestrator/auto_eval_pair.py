"""Keeps an auto-eval original and its redo from running together, and closes the half whose partner landed.

``orchestrator/src/orchestrator/harness.py::Harness._maybe_auto_eval`` files the
pair: the redo carries ``metadata.auto_eval_redo`` and ``metadata.auto_eval_pair``
naming the original, and the original carries ``metadata.auto_eval_pair`` naming
the redo.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError
from shared.task_metadata import DoneProvenance
from shared.task_statuses import TaskStatus

_IN_FLIGHT: frozenset[str] = frozenset({
    TaskStatus.IN_PROGRESS,
    TaskStatus.REVIEW,
    TaskStatus.MERGE_DEFERRED,
    TaskStatus.INFRA_HOLD,
})


def _metadata_of(row: Mapping[str, Any]) -> Mapping[str, Any] | None:
    metadata = row.get('metadata')
    return metadata if isinstance(metadata, Mapping) else None


@dataclass(frozen=True)
class AutoEvalPair:
    """One half of an auto-eval pair, seen from ``task_id``."""

    task_id: str
    partner_id: str
    is_redo: bool

    @classmethod
    def of(cls, task: Mapping[str, Any]) -> AutoEvalPair | None:
        metadata = _metadata_of(task)
        if metadata is None:
            return None
        raw_partner = metadata.get('auto_eval_pair')
        if raw_partner is None:
            return None
        task_id = str(task.get('id', '')).strip()
        partner_id = str(raw_partner).strip()
        if not partner_id or partner_id == task_id:
            return None
        return cls(task_id=task_id, partner_id=partner_id, is_redo=bool(metadata.get('auto_eval_redo')))

    def partner_blocks(self, partner_status: str | None) -> bool:
        """Whether this half must wait for its partner, whose live status is *partner_status*.

        Either half waits while the other is in flight. The original also waits
        while its redo is pending: the redo is the one meant to run, because the
        original's own branch was set aside when the redo was filed.
        """
        if partner_status in _IN_FLIGHT:
            return True
        return partner_status == TaskStatus.PENDING and not self.is_redo


@dataclass(frozen=True)
class PartnerLanding:
    """The partner's landing on main, read from its ``done_provenance``."""

    partner_id: str
    commit: str
    kind: str

    @classmethod
    def of(cls, partner_id: str, row: Mapping[str, Any] | None) -> PartnerLanding | None:
        if row is None or row.get('status') != TaskStatus.DONE:
            return None
        metadata = _metadata_of(row)
        raw = metadata.get('done_provenance') if metadata is not None else None
        try:
            provenance = DoneProvenance.model_validate(raw)
        except (ValidationError, TypeError):
            return None
        if provenance.kind not in DoneProvenance.COMMIT_REQUIRED_KINDS or not provenance.commit:
            return None
        return cls(partner_id=partner_id, commit=provenance.commit, kind=provenance.kind)

    def note(self, task_id: str) -> str:
        return (
            f'auto-eval pair: partner task {self.partner_id} landed as {self.commit} '
            f'(done_provenance kind={self.kind}); task {task_id}\'s branch adds nothing beyond main'
        )
