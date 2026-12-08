"""Shared stage construction fixtures for unit tests across ``tests/``.

A plain module, imported as ``from reconciliation.stage_fixtures import ...``,
so no test module imports a builder from another test module. It follows the
``reconciliation/consolidator_fixtures.py`` precedent, including its reasons
for not being a conftest fixture.
"""

from __future__ import annotations

from fused_memory.models.reconciliation import StageId
from fused_memory.models.scope import ProjectId, ProjectRoot, ProjectScope
from fused_memory.reconciliation.stages.task_knowledge_sync import TaskKnowledgeSync

__all__ = ['make_configured_task_knowledge_sync_stage']


def make_configured_task_knowledge_sync_stage(
    deps: dict, *, project_id: str, project_root: str, run_id: str = 'test-run'
) -> TaskKnowledgeSync:
    """A TaskKnowledgeSync over *deps*, scoped to the given project, with a run id set.

    The run id is always set so the stage's missing-run-id RuntimeError guard
    never fires unexpectedly. The default ``'test-run'`` matches the run id the
    test flag objects carry, so the run-partition filter keeps them; pass
    another to exercise partition boundaries.
    """
    stage = TaskKnowledgeSync(StageId.task_knowledge_sync, **deps)
    stage.scope = ProjectScope(ProjectId(project_id), ProjectRoot(project_root))
    stage._current_run_id = run_id
    return stage
