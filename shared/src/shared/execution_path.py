"""THE definition of a task author declaring the leaf-owner execution path.

``metadata.execution_path`` is the author's choice of pipeline SHAPE, an axis
independent of ``metadata.complexity`` (the author's claim about the size of
the change, see ``shared/task_complexity.py``). Authors may declare only
``'leaf_owner'``; the other :class:`ExecutionPath` members name the outcomes
the orchestrator's dispatch-time selector can reach, and are recorded on the
``execution_path_selected`` event rather than written by authors.
"""
from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Final

__all__ = ['EXECUTION_PATH_KEY', 'ExecutionPath', 'declared_execution_path', 'declares_leaf_owner']

EXECUTION_PATH_KEY: Final = 'execution_path'


class ExecutionPath(StrEnum):
    """Every path a dispatch can take."""

    PIPELINE = 'pipeline'
    SIMPLE_TASK = 'simple_task'
    LEAF_OWNER = 'leaf_owner'


def declared_execution_path(metadata: object) -> str | None:
    """The normalised ``metadata.execution_path`` value *metadata* declares, or None.

    The value is stripped and lower-cased, the same normalisation as
    ``shared.task_complexity.is_simple_complexity``, and is returned whether or
    not it names an :class:`ExecutionPath` member, so a misspelt declaration
    stays visible to whoever records it. Missing or non-Mapping metadata and a
    non-``str`` value declare nothing.
    """
    if not isinstance(metadata, Mapping):
        return None
    value = metadata.get(EXECUTION_PATH_KEY)
    if not isinstance(value, str):
        return None
    return value.strip().lower()


def declares_leaf_owner(metadata: object) -> bool:
    """True iff *metadata* declares ``execution_path: leaf_owner`` (see :func:`declared_execution_path`)."""
    return declared_execution_path(metadata) == ExecutionPath.LEAF_OWNER
