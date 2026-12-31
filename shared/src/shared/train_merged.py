"""The ``train_merged`` run event's payload: one landing a merge train produced.

Written through orchestrator/src/orchestrator/event_store.py::emit_train_merged
and read back by :meth:`TrainMerged.from_event_data`. Stdlib only.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum


class TrainLandingKind(StrEnum):
    UNION = 'union'
    """A train's union merge: every member landed in one commit."""
    ATTRIBUTED = 'attributed'
    """A member that passed solo after its train's union verify failed."""


@dataclass(frozen=True)
class TrainMerged:
    train_id: str
    member_task_ids: tuple[str, ...]
    merge_commit_sha: str
    kind: TrainLandingKind
    base_sha: str | None = None

    def __post_init__(self) -> None:
        _require_task_ids(self.member_task_ids, tuple)
        if self.kind is TrainLandingKind.ATTRIBUTED and len(self.member_task_ids) != 1:
            raise ValueError(
                f'an attributed landing has exactly one member, '
                f'got member_task_ids={self.member_task_ids!r}'
            )
        _require_text('merge_commit_sha', self.merge_commit_sha)
        _require_text('train_id', self.train_id)
        if self.base_sha is not None:
            _require_text('base_sha', self.base_sha)

    def to_event_data(self) -> dict[str, object]:
        data: dict[str, object] = {
            'train_id': self.train_id,
            'member_task_ids': list(self.member_task_ids),
            'merge_commit_sha': self.merge_commit_sha,
        }
        if self.base_sha is not None:
            data['base_sha'] = self.base_sha
        if self.kind is TrainLandingKind.ATTRIBUTED:
            data['verdict'] = TrainLandingKind.ATTRIBUTED.value
        return data

    @classmethod
    def from_event_data(cls, data: Mapping[str, object], *, task_id: str | None) -> TrainMerged:
        """Parse a row's payload; ValueError names its first defective key.

        A pre-8597 attributed row is ``{train_id, verdict, merge_sha}``, its one member the row's *task_id*.
        """
        kind = _kind(data)
        if kind is TrainLandingKind.ATTRIBUTED and 'member_task_ids' not in data:
            members = (_require_text('task_id', task_id),)
            sha = _require_text('merge_sha', data.get('merge_sha'))
        else:
            members = _require_task_ids(data.get('member_task_ids'), list)
            sha = _require_text('merge_commit_sha', data.get('merge_commit_sha'))
        train_id = _require_text('train_id', data.get('train_id'))
        base_sha = data.get('base_sha')
        return cls(
            train_id=train_id,
            member_task_ids=members,
            merge_commit_sha=sha,
            kind=kind,
            base_sha=None if base_sha is None else _require_text('base_sha', base_sha),
        )


def _kind(data: Mapping[str, object]) -> TrainLandingKind:
    if 'verdict' not in data:
        return TrainLandingKind.UNION
    if data['verdict'] == TrainLandingKind.ATTRIBUTED.value:
        return TrainLandingKind.ATTRIBUTED
    raise ValueError(f"verdict must be absent or 'attributed', got verdict={data['verdict']!r}")


def _require_text(name: str, value: object) -> str:
    if isinstance(value, str) and value.strip():
        return value
    raise ValueError(f'{name} must be a non-blank str, got {name}={value!r}')


def _require_task_ids(value: object, container: type[list] | type[tuple]) -> tuple[str, ...]:
    if not isinstance(value, container) or not value:
        raise ValueError(
            f'member_task_ids must be a non-empty {container.__name__} of task ids, '
            f'got member_task_ids={value!r}'
        )
    return tuple(_require_text('member_task_ids item', member) for member in value)
