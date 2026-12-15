"""Premises an architect refuted while planning, and the task-text amendment that records them.

The write-back contract (when it runs, what the task record keeps) is in
``docs/task-authoring.md`` §9, "Correcting a refuted premise".
"""
from __future__ import annotations

import dataclasses
import logging
from collections.abc import Iterable, Mapping
from types import MappingProxyType
from typing import Any

from shared.task_text_fingerprint import task_text_fingerprint

__all__ = [
    'PREMISE_CORRECTIONS_PLAN_KEY',
    'PREMISE_CORRECTION_METADATA_KEY',
    'InvalidPremiseCorrection',
    'PremiseCorrection',
    'TaskTextAmendment',
    'amendment_for',
    'corrections_in',
    'with_correction',
]

logger = logging.getLogger(__name__)

PREMISE_CORRECTIONS_PLAN_KEY = 'premise_corrections'
PREMISE_CORRECTION_METADATA_KEY = 'premise_correction'

_CORRECTIONS = 'corrections'
_TITLE_BEFORE = 'title_before'
_APPLIED_AT = 'applied_at'
_PLAN_SESSION_ID = 'plan_session_id'

CorrectionKey = tuple[str, str, str]


class InvalidPremiseCorrection(ValueError):
    def __init__(self, field: str, value: object, requirement: str) -> None:
        self.field = field
        self.value = value
        super().__init__(f'premise correction field {field!r} {requirement}; got {value!r}')


def _non_blank_str(field: str, value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise InvalidPremiseCorrection(field, value, 'must be a non-blank string')
    return value


@dataclasses.dataclass(frozen=True, kw_only=True)
class PremiseCorrection:
    """One refuted premise of the task text: what it claimed, the evidence, and the truth."""

    premise: str
    evidence: str
    correction: str
    corrected_task_title: str = ''

    def __post_init__(self) -> None:
        for field in ('premise', 'evidence', 'correction'):
            _non_blank_str(field, getattr(self, field))
        if not isinstance(self.corrected_task_title, str):
            raise InvalidPremiseCorrection(
                'corrected_task_title', self.corrected_task_title, 'must be a string',
            )

    @classmethod
    def from_mapping(cls, obj: object) -> PremiseCorrection:
        if not isinstance(obj, Mapping):
            raise InvalidPremiseCorrection('record', obj, 'must be a mapping')
        return cls(
            premise=_non_blank_str('premise', obj.get('premise')),
            evidence=_non_blank_str('evidence', obj.get('evidence')),
            correction=_non_blank_str('correction', obj.get('correction')),
            corrected_task_title=obj.get('corrected_task_title', ''),
        )

    @property
    def key(self) -> CorrectionKey:
        return (self.premise, self.evidence, self.correction)

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class TaskTextAmendment:
    """The compare-and-swap task write that applies a plan's new premise corrections."""

    description: str
    title: str | None
    metadata: Mapping[str, Any]
    expected_text_fp: str


def corrections_in(plan: Mapping) -> tuple[PremiseCorrection, ...]:
    """The plan's valid ``premise_corrections`` entries in order; a malformed one is skipped."""
    entries = plan.get(PREMISE_CORRECTIONS_PLAN_KEY)
    if not isinstance(entries, list):
        return ()
    corrections: list[PremiseCorrection] = []
    for index, entry in enumerate(entries):
        try:
            corrections.append(PremiseCorrection.from_mapping(entry))
        except InvalidPremiseCorrection as exc:
            logger.warning('skipping %s[%d]: %s', PREMISE_CORRECTIONS_PLAN_KEY, index, exc)
    return tuple(corrections)


def with_correction(entries: object, correction: PremiseCorrection) -> list[dict]:
    """``entries`` with ``correction`` replacing the entry of the same key, else appended."""
    current = list(entries) if isinstance(entries, list) else []
    if all(_entry_key(entry) != correction.key for entry in current):
        return [*current, correction.to_dict()]
    return [
        correction.to_dict() if _entry_key(entry) == correction.key else entry
        for entry in current
    ]


def amendment_for(
    task: Mapping, plan: Mapping, *, at: str, session_id: str, retitle: bool = True,
) -> TaskTextAmendment | None:
    """The write that applies the plan's corrections not yet recorded on ``task``, if any.

    With *retitle* False it replaces no title: the compare-and-swap guards
    only description and details, so a caller that sees the stored title
    moved since ``task`` was read passes False and lets that retitle stand.
    """
    record = _prior_record(task)
    recorded = [entry for entry in record.get(_CORRECTIONS) or [] if isinstance(entry, Mapping)]
    plan_corrections = corrections_in(plan)
    new = _unrecorded(plan_corrections, {_entry_key(entry) for entry in recorded})
    current_title = str(task.get('title') or '')
    title = _corrected_title(plan_corrections, current_title, recorded) if retitle else None
    if not new and title is None:
        return None
    description = str(task.get('description') or '')
    if new:
        block = _render_block(new, task_id=str(task.get('id', '')), at=at)
        description = f'{block}\n\n{description}' if description else block
    merged: dict[str, Any] = {
        _CORRECTIONS: [
            *(dict(entry) for entry in recorded),
            *({**c.to_dict(), _APPLIED_AT: at, _PLAN_SESSION_ID: session_id} for c in new),
        ],
    }
    title_before = record.get(_TITLE_BEFORE) or (current_title if title is not None else None)
    if title_before:
        merged[_TITLE_BEFORE] = title_before
    return TaskTextAmendment(
        description=description,
        title=title,
        metadata=MappingProxyType({PREMISE_CORRECTION_METADATA_KEY: merged}),
        expected_text_fp=task_text_fingerprint(task.get('description'), task.get('details')),
    )


def _entry_key(entry: object) -> tuple[object, ...] | None:
    if not isinstance(entry, Mapping):
        return None
    return (entry.get('premise'), entry.get('evidence'), entry.get('correction'))


def _prior_record(task: Mapping) -> Mapping:
    metadata = task.get('metadata')
    record = metadata.get(PREMISE_CORRECTION_METADATA_KEY) if isinstance(metadata, Mapping) else None
    return record if isinstance(record, Mapping) else {}


def _unrecorded(
    corrections: Iterable[PremiseCorrection], recorded_keys: set[tuple[object, ...] | None],
) -> list[PremiseCorrection]:
    seen: set[tuple[object, ...] | None] = set(recorded_keys)
    new: list[PremiseCorrection] = []
    for correction in corrections:
        if correction.key not in seen:
            seen.add(correction.key)
            new.append(correction)
    return new


def _corrected_title(
    corrections: Iterable[PremiseCorrection], current_title: str, recorded: Iterable[Mapping],
) -> str | None:
    titles = [c.corrected_task_title for c in corrections if c.corrected_task_title.strip()]
    if not titles or titles[-1] == current_title:
        return None
    if titles[-1] in {entry.get('corrected_task_title') for entry in recorded}:
        return None
    return titles[-1]


def _render_block(corrections: Iterable[PremiseCorrection], *, task_id: str, at: str) -> str:
    lines = [
        f'PREMISE CORRECTION (task {task_id}, recorded by its planning architect at {at}).',
        'The task text below states a premise that planning refuted:',
    ]
    for number, correction in enumerate(corrections, start=1):
        lines += [
            f'{number}. Premise: {correction.premise}',
            f'   Evidence: {correction.evidence}',
            f'   Correction: {correction.correction}',
        ]
    return '\n'.join(lines)
