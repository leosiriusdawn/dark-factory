"""The task-role verify pipeline over this checkout's tree, for tests that pin what it plans on the shipped config.

How the dispatcher scopes a task-role verify (one :func:`task_screen`, then
:func:`with_demanded_modules`), how it plans, and what a verify host plans
from the spec it is sent each have one test-side home here. A change to that
pipeline, such as a new argument or an extra widening step, is made once
rather than mirrored in every test file that drives it.
"""

from __future__ import annotations

from pathlib import Path

from _shipped_config import REPO_ROOT

from orchestrator.config import MergeScreenConfig, ModuleConfig, OrchestratorConfig
from orchestrator.task_verify_spec import (
    apply_task_verify_spec,
    build_task_verify_spec,
    task_spec_from_json,
    task_spec_to_json,
)
from orchestrator.verify import worktree_py_lister
from orchestrator.verify_plan import (
    TaskScreen,
    VerifyPlan,
    derive_verify_plan,
    task_screen,
    with_demanded_modules,
)


def read_repo(path: str) -> str | None:
    """*path*'s text in this checkout, or None when it cannot be read: the worktree reader of a task-role verify of this tree."""
    try:
        return (REPO_ROOT / path).read_text()
    except (OSError, UnicodeDecodeError):
        return None


def task_role_scope(
    config: OrchestratorConfig, module_configs: list[ModuleConfig], files: list[str],
) -> tuple[TaskScreen, list[ModuleConfig]]:
    """The dispatcher's scope of a task-role verify of *files* over *module_configs*: its one screen and its widened module set."""
    screen = task_screen(config, module_configs, files, 'task', read_repo)
    return screen, with_demanded_modules(config, module_configs, files, 'task', screen)


def task_role_plan(
    config: OrchestratorConfig, module_configs: list[ModuleConfig], files: list[str], screen: TaskScreen,
) -> VerifyPlan:
    """The task-role plan of *files* over the already-scoped *module_configs*, sharing that scope's *screen*."""
    return derive_verify_plan(
        files, module_configs, config, read_repo, 'task',
        list_py_under=worktree_py_lister(REPO_ROOT), screen=screen,
    )


def verify_host_plan(
    dispatcher_config: OrchestratorConfig,
    widened: list[ModuleConfig],
    files: list[str],
    host_root: Path,
    *,
    task_id: str,
) -> VerifyPlan:
    """What a verify host plans from the spec the dispatcher sends for its scoped *widened* set.

    The spec crosses a JSON round trip, as on the wire. The host has no module
    registry of its own and the merge screen's kill switch set, so all it
    knows arrives in the spec; it then scopes and plans as the dispatcher did.
    """
    spec = build_task_verify_spec(
        dispatcher_config, widened, files,
        force_workspace=False, attempt_id=1, task_id=task_id, tip_sha='a' * 40,
    )
    received = task_spec_from_json(task_spec_to_json(spec))
    host = OrchestratorConfig(project_root=host_root, merge_screen=MergeScreenConfig())
    applied, modules = apply_task_verify_spec(host, received)
    host_screen, host_modules = task_role_scope(applied, modules, files)
    return task_role_plan(applied, host_modules, files, host_screen)
