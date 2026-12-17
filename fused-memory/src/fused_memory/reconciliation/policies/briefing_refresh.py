"""Reify's briefing known-gaps refresh hook, run at the head of Stage 2."""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING

from fused_memory.backends.task_backend_errors import (
    DuplicateCandidateKeyError,
    LeakedEnvelopeMarkupError,
)
from fused_memory.models.scope import ProjectRoot, ProjectScope
from fused_memory.reconciliation.task_filter import FilteredTaskTree, available_tree

if TYPE_CHECKING:
    from fused_memory.backends.task_backend_protocol import TaskBackendProtocol

logger = logging.getLogger(__name__)


# Projects allowed to use the briefing-refresh hook.  This is a reify-specific
# feature; gating on project_id prevents accidental triggering by other projects
# that happen to have the same file layout.  Extend when needed.
_BRIEFING_REFRESH_PROJECT_ALLOWLIST: frozenset[str] = frozenset({'reify'})

BriefingGapSource = Callable[[ProjectRoot], Awaitable[list[dict] | None]]


async def run_briefing_known_gaps_script(project_root: ProjectRoot) -> list[dict] | None:
    """Run reify's refresh_briefing_known_gaps.py in --json mode.

    Returns a list of mismatch dicts when mismatches are present, an empty list
    when none are found, or None when the script is absent (non-reify project),
    the briefing file is missing, or the subprocess fails.

    Exit codes:
    - 0: no mismatches → return []
    - 1: mismatches present → return parsed JSON list
    - 2+: script error → log WARNING, return None
    """
    script_path = Path(project_root) / 'scripts' / 'refresh_briefing_known_gaps.py'
    if not await asyncio.to_thread(script_path.exists):
        return None

    briefing_path = Path(project_root) / 'review' / 'briefing.yaml'
    if not await asyncio.to_thread(briefing_path.exists):
        return None

    tasks_path = Path(project_root) / '.taskmaster' / 'tasks' / 'tasks.json'

    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(script_path),
            '--briefing',
            str(briefing_path),
            '--tasks',
            str(tasks_path),
            '--json',
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        except TimeoutError:
            proc.kill()
            logger.warning(
                'briefing_known_gaps_script_timeout',
                extra={'project_root': project_root},
            )
            return None
    except FileNotFoundError:
        logger.warning(
            'briefing_known_gaps_script_not_found',
            extra={'project_root': project_root},
        )
        return None
    except Exception as exc:
        logger.warning(
            'briefing_known_gaps_script_error',
            extra={'project_root': project_root, 'error': str(exc)},
        )
        return None

    if proc.returncode not in (0, 1):
        logger.warning(
            'briefing_known_gaps_script_failed',
            extra={
                'project_root': project_root,
                'returncode': proc.returncode,
                'stderr': stderr.decode('utf-8', errors='replace')[:500],
            },
        )
        return None

    try:
        return json.loads(stdout.decode('utf-8', errors='replace'))
    except json.JSONDecodeError as exc:
        logger.warning(
            'briefing_known_gaps_script_bad_json',
            extra={'project_root': project_root, 'error': str(exc)},
        )
        return None


async def queue_briefing_refresh_tasks(
    taskmaster: TaskBackendProtocol,
    project_root: ProjectRoot,
    mismatches: list[dict],
    existing_tasks: list[dict] | None = None,
    run_id: str = '',
) -> dict:
    """Create 'Refresh briefing: remove task N from known_gaps' tasks for each mismatch.

    Each mismatch is a dict carrying the ``task_id`` still listed in a
    briefing's known_gaps, its ``subproject``, its ``title``, and the gap
    text ``what``; one refresh task is filed per mismatch.

    Skips creation when a task with status 'pending' and the same canonical title
    already exists (exact-title de-dup, case-sensitive string equality).

    ``existing_tasks`` may be pre-supplied by the caller (e.g. derived from
    the harness-injected ``filtered_task_tree``) to avoid a redundant
    ``get_tasks`` round-trip.  When ``None``, the function fetches the tree
    itself.

    ``run_id`` is written into task metadata as ``_causation_id`` so the
    created tasks are traceable back to the reconciliation run that filed them.

    Returns ``{"created": [task_ids], "skipped": [task_ids], "failed": [task_ids]}``.
    """
    if existing_tasks is None:
        existing_raw = await taskmaster.get_tasks(project_root=project_root)
        existing_tasks = existing_raw.get('tasks', []) if isinstance(existing_raw, dict) else []
    pending_titles = {t.get('title', '') for t in existing_tasks if t.get('status') == 'pending'}

    created: list[str] = []
    skipped: list[str] = []
    failed: list[str] = []

    task_metadata: str | None = (
        json.dumps({'_causation_id': run_id, 'agent_id': 'recon-stage-task_knowledge_sync'})
        if run_id
        else None
    )

    for mismatch in mismatches:
        task_id = str(mismatch.get('task_id', ''))
        title = f'Refresh briefing: remove task {task_id} from known_gaps'

        if title in pending_titles:
            skipped.append(task_id)
            continue

        subproject = mismatch.get('subproject', '')
        task_title = mismatch.get('title', '')
        what = mismatch.get('what', '')
        description = f'Subproject: {subproject}\nTask title: {task_title}\nGap: {what}'
        try:
            result = await taskmaster.add_task(
                project_root=project_root,
                title=title,
                description=description,
                metadata=task_metadata,
            )
            id_val = result.get('id') if isinstance(result, dict) else None
            if isinstance(id_val, str) and id_val and id_val.strip() == id_val:
                created.append(id_val)
            else:
                logger.warning(
                    'briefing_refresh_add_task_unexpected_shape',
                    extra={
                        'project_root': project_root,
                        'task_id': task_id,
                        'result_type': type(result).__name__,
                    },
                )
                failed.append(task_id)
        except DuplicateCandidateKeyError as exc:
            # The store's index-independent dedup guard (or, when the
            # partial UNIQUE index is present, the index itself) rejected
            # this insert as a duplicate of an existing non-cancelled row.
            # PRD decision #3: a candidate_key collision is a successful
            # dedup, not a failure -- fold it into `skipped` rather than
            # `failed` so this direct add_task path (bypassing the curator
            # entirely) matches the interceptor's combined resolution.
            logger.info(
                'briefing_refresh_add_task_deduped',
                extra={
                    'project_root': project_root,
                    'task_id': task_id,
                    'existing_id': exc.existing_id,
                },
            )
            skipped.append(task_id)
        except LeakedEnvelopeMarkupError as exc:
            logger.warning(
                'briefing_refresh_add_task_refused_leaked_markup',
                extra={
                    'project_root': project_root,
                    'task_id': task_id,
                    'column': exc.column,
                    'fragment': exc.fragment,
                    'recovered': exc.recovered,
                },
            )
            failed.append(task_id)
        except Exception:
            logger.warning(
                'briefing_refresh_add_task_failed',
                exc_info=True,
                extra={'project_root': project_root, 'task_id': task_id},
            )
            failed.append(task_id)

    return {'created': created, 'skipped': skipped, 'failed': failed}


async def run_briefing_refresh(
    taskmaster: TaskBackendProtocol | None,
    scope: ProjectScope,
    *,
    filtered_task_tree: FilteredTaskTree | None,
    run_id: str = '',
    briefing_gap_source: BriefingGapSource = run_briefing_known_gaps_script,
) -> None:
    """Best-effort: queue 'Refresh briefing' tasks for each briefing-known-gaps mismatch.

    Silently skips if taskmaster is absent, or if project_id is not in
    ``_BRIEFING_REFRESH_PROJECT_ALLOWLIST`` (reify-specific feature). Any
    exception is caught and logged as a WARNING so a broken script can
    never abort Stage 2.

    The mismatches come from *briefing_gap_source*, awaited with
    ``scope.project_root``; by default it runs reify's known-gaps script.
    """
    if not taskmaster:
        return
    if scope.project_id not in _BRIEFING_REFRESH_PROJECT_ALLOWLIST:
        return
    try:
        mismatches = await briefing_gap_source(scope.project_root)
        if not mismatches:
            return
        # Avoid a redundant get_tasks round-trip when the harness has
        # already injected a FETCHED task tree into filtered_task_tree.
        existing_tasks: list[dict] | None = None
        tree = available_tree(filtered_task_tree)
        if tree is not None:
            existing_tasks = list(
                itertools.chain(tree.active_tasks, tree.done_tasks, tree.cancelled_tasks)
            )
        summary = await queue_briefing_refresh_tasks(
            taskmaster,
            scope.project_root,
            mismatches,
            existing_tasks=existing_tasks,
            run_id=run_id,
        )
        # Extract values inside the try/except so a contract violation
        # (e.g. summary being None due to a future refactor) is caught
        # here rather than propagating out of this function.
        created_ids = summary.get('created', [])
        skipped_ids = summary.get('skipped', [])
        failed_ids = summary.get('failed', [])
    except Exception:
        logger.warning(
            'briefing_refresh_hook_failed',
            exc_info=True,
            extra={'project_root': scope.project_root},
        )
        return
    # Logging is intentionally outside the try/except above so a logging
    # bug (e.g. a reserved-name collision in `extra`) surfaces as a real
    # error rather than being swallowed as a misleading
    # 'briefing_refresh_hook_failed' WARNING. Note: 'created' is a
    # reserved LogRecord attribute (the timestamp), so we use
    # 'created_ids'/'skipped_ids'/'failed_ids' here.
    logger.info(
        'briefing_refresh_tasks_queued',
        extra={
            'project_root': scope.project_root,
            'created_ids': created_ids,
            'skipped_ids': skipped_ids,
            'failed_ids': failed_ids,
        },
    )
