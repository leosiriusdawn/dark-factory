"""A task dependency as a value, so two spellings of one dependency compare equal."""

from __future__ import annotations

from dataclasses import dataclass

from shared.project_id import normalize_project_id

__all__ = ['DependencyRef']


@dataclass(frozen=True)
class DependencyRef:
    """A dependency on task *task_id*, in project *project_id* or, when None, in this project.

    parse folds a spelling the way the task store's add_dependency stores it
    (fused-memory/src/fused_memory/backends/sqlite_task_backend.py::_parse_qualified_dep):
    'Dark-Factory:013' and 'dark_factory:13' are one dependency, '042' and '42' another.
    """

    task_id: int
    project_id: str | None = None

    @classmethod
    def parse(cls, spelling: str) -> DependencyRef | None:
        """The dependency *spelling* names, or None unless its task id is a positive decimal."""
        project_text, colon, task_text = spelling.rpartition(':')
        task_id = _positive_task_id(task_text)
        if task_id is None:
            return None
        if not colon:
            return cls(task_id=task_id)
        project_text = project_text.strip()
        if not project_text or ':' in project_text:
            return None
        return cls(task_id=task_id, project_id=normalize_project_id(project_text))


def _positive_task_id(text: str) -> int | None:
    digits = text.strip()
    if not digits.isdecimal():
        return None
    return int(digits) or None
