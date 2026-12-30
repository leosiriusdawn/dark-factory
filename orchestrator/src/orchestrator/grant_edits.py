"""Resolved scope grants whose files the branch never touched: the plan steps that make those edits, and the rule for closing one without an edit (tasks 10298, 13175)."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from orchestrator.artifacts import Plan, TaskArtifacts
from orchestrator.plan_riders import with_step_placed
from orchestrator.plan_step_vocabulary import StepStatus

if TYPE_CHECKING:
    from escalation.models import Escalation

GRANT_STEP_ID_PREFIX = 'grant-'
CLOSE_UNCHANGED_TOOL = 'close_grant_step_unchanged'
_STEP_COLUMNS = ('prerequisites', 'steps')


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
                f'refuses a branch that leaves a plan file untouched. If a done plan step already confirmed '
                f'these files need no change, close this step with {CLOSE_UNCHANGED_TOOL}(step_id, '
                f'confirmed_by_step, reason) citing that step instead of making an edit. '
                f'The resolution reads: {self.resolution}'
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
    """Add each edit's step the plan does not already hold, before any pending rider step; return the ids added.

    Unlike an architect's step-set edit (``mcp/plan_tools.py::_step_set_edit``), this keeps the
    plan's confirmation: the step carries out a ruling already resolved, so no re-confirm is due,
    and the implementer's rulings window (since confirmation) still shows the granting resolution.
    """
    with artifacts.plan_mutex():
        plan = artifacts.read_plan_model()
        if plan is None:
            return ()
        document = plan.to_json()
        existing = {
            item.get('id')
            for column in _STEP_COLUMNS
            for item in document.get(column) or []
            if isinstance(item, dict)
        }
        added = [edit.as_step() for edit in edits if edit.step_id not in existing]
        if not added:
            return ()
        for step in added:
            document['steps'] = with_step_placed(document.get('steps') or [], step)
        artifacts.write_plan_model(Plan.from_json(document), mutex_held=True)
        return tuple(step['id'] for step in added)


class GrantClosureRefused(ValueError):
    """A grant step cannot be closed without an edit; the message names the broken rule."""


@dataclass(frozen=True)
class GrantClosure:
    step_id: str
    confirmed_by_step: str
    commit: str
    files: tuple[str, ...]


def _plan_item(plan: Mapping[str, Any], item_id: str) -> dict[str, Any] | None:
    for column in _STEP_COLUMNS:
        for item in plan.get(column) or []:
            if isinstance(item, dict) and item.get('id') == item_id:
                return item
    return None


def _is_grant_step(item: Mapping[str, Any]) -> bool:
    return str(item.get('id') or '').startswith(GRANT_STEP_ID_PREFIX) and bool(item.get('escalation_id'))


def grant_closure(plan: Mapping[str, Any], *, step_id: str, confirmed_by_step: str, reason: str) -> GrantClosure:
    """Close pending grant step *step_id* at the commit of done step *confirmed_by_step*, or refuse.

    The closure drops the grant step's files the plan still declares; *reason* is mandatory.
    """
    if not reason.strip():
        raise GrantClosureRefused('A reason is required to close a grant step without an edit.')
    grant = _plan_item(plan, step_id)
    if grant is None:
        raise GrantClosureRefused(f'No plan step has id {step_id!r}.')
    if not _is_grant_step(grant):
        raise GrantClosureRefused(
            f'Step {step_id!r} is not a grant step (a {GRANT_STEP_ID_PREFIX}<escalation id> step carrying '
            'its escalation_id); only a grant step closes without an edit.'
        )
    if grant.get('status') != StepStatus.PENDING:
        raise GrantClosureRefused(f'Grant step {step_id!r} is {grant.get("status")!r}; only a pending one closes.')
    confirming = _plan_item(plan, confirmed_by_step)
    if confirming is None:
        raise GrantClosureRefused(f'No plan step has id {confirmed_by_step!r} to confirm the grant.')
    if _is_grant_step(confirming):
        raise GrantClosureRefused(
            f'Step {confirmed_by_step!r} is a grant step; a grant step cannot confirm another grant step.'
        )
    if confirming.get('status') != StepStatus.DONE:
        raise GrantClosureRefused(
            f'Confirming step {confirmed_by_step!r} is {confirming.get("status")!r}; it must be done.'
        )
    commit = confirming.get('commit')
    if not commit:
        raise GrantClosureRefused(f'Confirming step {confirmed_by_step!r} records no commit.')
    declared = set(plan.get('files') or [])
    files = tuple(path for path in dict.fromkeys(grant.get('files') or []) if path in declared)
    return GrantClosure(step_id=step_id, confirmed_by_step=confirmed_by_step, commit=str(commit), files=files)


def close_grant_step(plan: dict[str, Any], closure: GrantClosure) -> None:
    """Mark *closure*'s grant step in *plan* done at the confirming step's commit."""
    grant = _plan_item(plan, closure.step_id)
    if grant is None:
        raise GrantClosureRefused(f'No plan step has id {closure.step_id!r}.')
    grant['status'] = 'done'
    grant['commit'] = closure.commit


def _dropped_paths(plan: Mapping[str, Any]) -> frozenset[str]:
    drops = plan.get('dropped_files')
    if not isinstance(drops, list):
        return frozenset()
    return frozenset(
        entry['path'] for entry in drops if isinstance(entry, Mapping) and isinstance(entry.get('path'), str)
    )


@dataclass(frozen=True)
class ScopeGrants:
    granted: tuple[str, ...]
    regranted: tuple[str, ...]

    def to_fold(self, plan: Mapping[str, Any]) -> list[str]:
        """The granted paths a fold adds to *plan*'s files: not declared, and not recorded as dropped
        unless a resolving ruling re-grants them (that ruling is newer than any drop on disk)."""
        excluded = set(plan.get('files') or []) | (_dropped_paths(plan) - set(self.regranted))
        return [path for path in self.granted if path not in excluded]


def scope_grants(records: Iterable[Escalation], *, resolving: Collection[str]) -> ScopeGrants:
    """Every resolved grant on *records*, and the ones the records in *resolving* make."""
    records = list(records)
    return ScopeGrants(
        granted=tuple(granted_files(records)),
        regranted=tuple(granted_files(esc for esc in records if esc.id in resolving)),
    )
