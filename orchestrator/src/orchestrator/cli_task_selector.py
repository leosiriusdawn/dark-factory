"""``orchestrator task-selector``: the task-role selector's reverse-import index, and the resume after a demotion.

``index`` builds the index at one commit. The harness's ``task-selector-index``
service runs it as a subprocess
(orchestrator/src/orchestrator/task_selector_reach.py::build_index_in_subprocess); an operator may
run it by hand. ``resume`` clears the governor's demotion
(orchestrator/src/orchestrator/task_selector_governor.py::DemotionStore.resume).
Contract: docs/task-role-pytest-floor.md.
"""
from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path

import click

#: The niceness the index build runs at: it parses the whole tree, so it yields to verifies and agents.
INDEX_NICENESS = 10


@click.group('task-selector')
def task_selector_group() -> None:
    """The task-role test selector (task 8396): its reverse-import index and its governor's demotion."""


@task_selector_group.command('index')
@click.option('--project-root', type=click.Path(file_okay=False, path_type=Path), default=Path('.'),
              help='The project checkout whose index is built; the current directory when omitted.')
@click.option('--commit', required=True, help='The commit, or a ref naming it, to index.')
def task_selector_index_cmd(project_root: Path, commit: str) -> None:
    """Build the reverse-import index of --commit, store it as the newest and prune the oldest.

    It runs niced and parses through the part store of the project's main checkout, which the
    verify cache shares, so only files no earlier build parsed are parsed again.
    """
    # Deferred: the graph build pulls in the verify cache, which ``orchestrator.cli`` must not load at
    # import time (tests/repo_guards/test_deferred_import_gate.py).
    from shared.project_layout import CheckoutRootError

    from orchestrator.merge_test_schedule.git_reads import GitCli
    from orchestrator.task_selector_reach import INDEX_KEEP, build_reach_index, prune, write_index
    from orchestrator.verify_cache.graph_parts import MemoizedParts, parts_store_for

    _lower_priority_to(INDEX_NICENESS)
    root = project_root.resolve()
    git = GitCli(root)
    resolved = git.resolve_commit(commit)
    if resolved is None:
        raise click.ClickException(f'--commit {commit!r} names no commit in {root}')
    try:
        parts = MemoizedParts(parts_store_for(root))
    except CheckoutRootError as exc:
        raise click.ClickException(f'no main checkout holds {root}, so there is no part store: {exc}') from exc
    index = build_reach_index(git, resolved, parts, datetime.now(UTC))
    written = write_index(root, index)
    pruned = prune(root, keep=INDEX_KEEP)
    click.echo(f'{written}: {len(index.files)} files, {len(index.tests)} tests; pruned {pruned}')


@task_selector_group.command('resume')
@click.option('--project-root', type=click.Path(file_okay=False, path_type=Path), default=Path('.'),
              help='The project checkout whose selector is resumed; the current directory when omitted.')
@click.option('--config', 'config_path', type=click.Path(dir_okay=False, path_type=Path), default=None,
              help="The project's orchestrator config; <project-root>/dark-factory-orchestrator.yaml when omitted.")
def task_selector_resume_cmd(project_root: Path, config_path: Path | None) -> None:
    """Clear the governor's demotion, so a selector configured on runs on again.

    It is refused until the demotion is task_test_selector.governor.resume_after_days old.
    """
    from shared.project_layout import runs_db

    from orchestrator.config import PROJECT_CONFIG_FILENAME, ConfigRequiredError, load_config
    from orchestrator.task_selector_governor import DemotionStore, ResumeRefused

    root = project_root.resolve()
    try:
        config = load_config(config_path or root / PROJECT_CONFIG_FILENAME)
    except ConfigRequiredError as exc:
        raise click.ClickException(str(exc)) from exc
    resumed = DemotionStore(runs_db(root)).resume(
        datetime.now(UTC), config.task_test_selector.governor.resume_after_days,
    )
    if isinstance(resumed, ResumeRefused):
        raise click.ClickException(str(resumed))
    if not resumed:
        raise click.ClickException(f'the demotion in {runs_db(root)} could not be cleared; see the log')
    click.echo(f'the task selector of {root} is not demoted')


def _lower_priority_to(niceness: int) -> None:
    current = os.nice(0)
    if current < niceness:
        os.nice(niceness - current)
