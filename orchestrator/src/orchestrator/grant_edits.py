"""Turn resolved resume scope grants whose files the branch never touched into the plan steps that make those edits (task 10298)."""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from orchestrator.artifacts import Plan, TaskArtifacts

if TYPE_CHECKING:
    from escalation.models import Escalation

GRANT_STEP_ID_PREFIX = 'grant-'


def _resolved(records: Iterable[Escalation]) -> list[Escalation]:
    return [esc for esc in records if esc.status == 'resolved']


def granted_files(records: Iterable[Escalation]) -> list[str]:
    """The ordered union of ``granted_files`` over the resolved records."""
    return list(dict.fromkeys(path for esc in _resolved(records) for path in esc.granted_files))


@dataclass(frozen=True)
class UnmadeGrantEdit:
    escalation_id: str
    files: tuple[str, ...]
    resolution: str

    @property
    def step_id(self) -> str:
        return GRANT_STEP_ID_PREFIX + self.escalation_id

    def as_step(self) -> dict[str, Any]:
        return {
            'id': self.step_id,
            'type': 'impl',
            'status': 'pending',
            'description': (
                f'Make the edit escalation {self.escalation_id} granted this task scope for '
                f'({", ".join(self.files)}). No other plan step asks for it, and the merge gate '
                f'refuses a branch that leaves a plan file untouched. The resolution reads: {self.resolution}'
            ),
            'commit': None,
            'files': list(self.files),
            'escalation_id': self.escalation_id,
        }


def unmade_grant_edits(records: Iterable[Escalation], *, untouched: Collection[str]) -> tuple[UnmadeGrantEdit, ...]:
    """One edit per resolved record granting a file in *untouched*, oldest resolution first."""
    edits = []
    for esc in sorted(_resolved(records), key=lambda esc: (esc.resolved_at or '', esc.id)):
        files = tuple(path for path in dict.fromkeys(esc.granted_files) if path in untouched)
        if files:
            edits.append(UnmadeGrantEdit(escalation_id=esc.id, files=files, resolution=esc.resolution or ''))
    return tuple(edits)


def append_grant_steps(artifacts: TaskArtifacts, edits: Iterable[UnmadeGrantEdit]) -> tuple[str, ...]:
    """Append each edit's step the plan does not already hold; return the ids added.

    Unlike an architect's step-set edit (``mcp/plan_tools.py::_step_set_edit``), this keeps the
    plan's confirmation: the step carries out a ruling already resolved, so no re-confirm is due,
    and the implementer's rulings window (since confirmation) still shows the granting resolution.
    """
    with artifacts.plan_mutex():
        plan = artifacts.read_plan_model()
        if plan is None:
            return ()
        document = plan.to_json()
        steps = document.setdefault('steps', [])
        existing = {
            item.get('id')
            for column in ('prerequisites', 'steps')
            for item in document.get(column) or []
            if isinstance(item, dict)
        }
        added = [edit.as_step() for edit in edits if edit.step_id not in existing]
        if not added:
            return ()
        steps.extend(added)
        artifacts.write_plan_model(Plan.from_json(document), mutex_held=True)
        return tuple(step['id'] for step in added)
