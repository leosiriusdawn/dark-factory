"""Degenerate "tasks N" placeholder Graphiti node sweep — task 2107.

Stage 1 (``MemoryConsolidator``) has no deterministic sweep that keeps
"tasks N" placeholder entity nodes in sync for terminal tasks. Those nodes
("tasks 142", "tasks 144", "tasks 148", ...) are an unintended byproduct of
graphiti-core's LLM-driven entity extraction (``GraphitiBackend.add_episode``)
rather than anything this codebase names or creates deliberately — a
repo-wide search for ``tasks \\d+`` / ``f"tasks`` node-naming returns zero
source matches. When such a node ends up with zero valid edges (no facts
were ever attached, or its facts were all invalidated), it is a pure
placeholder with nothing to backfill from: the real rationale for a
task's completion or cancellation already lives in Mem0 (task evidence
written elsewhere). This module's helpers DELETE those degenerate
placeholders rather than attempting to backfill them.

Design decisions (captured in plan.json):

- Sweep covers BOTH done and cancelled terminal tasks — cancelled is the
  newly-required coverage; done closes the same class of degenerate node.
  Active tasks are never swept: their nodes may be legitimately mid-ingestion
  (edge_count could be transiently 0).
- Detection uses ``MemoryService.find_duplicate_entity_nodes(name)``, which
  surfaces ``edge_count`` for every exact-name node. A returned node is
  degenerate iff ``edge_count == 0``; a node with >= 1 valid edge is NEVER
  touched (safety invariant, pinned by tests).
- Deletion goes through ``MemoryService.delete_entity`` (never forced), so
  every delete is journaled and taken under the project's bounded identity
  lock, and the backend re-checks the node's active edges under that lock.
  A delete it refuses (``ActiveEdgesError`` / ``NodeNotFoundError``) is the
  corroboration working and is counted as ``refused``; a busy lock is counted
  as ``lock_busy_skipped``. Neither needs retry state: every cycle re-scans
  every terminal task's name. A per-project streak of lock-busy cycles
  escalates (``DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD``, owned by the harness).
- Node-name template defaults to ``("tasks {id}",)`` — lowercase plural,
  matching the evidence exactly — and is matched case-sensitively via
  ``find_duplicate_entity_nodes``'s exact ``{name: $name}`` Cypher match, so
  legitimate canonical "Task {id}"-style nodes are never touched. Templates
  are parameterized so future observed casings/singular forms can be added
  without a code change.
- Best-effort throughout (modelled on
  ``services/episode_identity.py::EpisodeIdentityReconciler._dedup_episode_nodes``): a
  transient backend error scanning or deleting one task id/name must not
  abort the sweep for the remaining ids — it is tallied into
  ``stats['errors']`` and the loop continues.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from fused_memory.backends.graphiti_client import (
    ActiveEdgesError,
    NodeNotFoundError,
)
from fused_memory.backends.identity_lock import IdentityLockBusy
from fused_memory.reconciliation.task_filter import FilteredTaskTree

try:
    from escalation.dedupe import file_or_fold_l1
except ImportError:
    file_or_fold_l1 = None

logger = logging.getLogger(__name__)

# Node-name templates checked per terminal task id. Lowercase plural "tasks
# {id}" matches the observed degenerate-node evidence exactly ("tasks 142",
# "tasks 144", "tasks 148"). Parameterized (rather than hardcoded in the sweep
# loop) so a future observed casing/singular form can be added without
# touching the sweep logic itself.
DEFAULT_TASK_NODE_NAME_TEMPLATES: tuple[str, ...] = ('tasks {id}',)

# Consecutive cycles with at least one lock-busy skip before a project's
# streak escalates.
DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD = 3

CATEGORY_DEGENERATE_SWEEP_LOCK_BUSY = 'reconciliation_degenerate_sweep_lock_busy'
_AGENT_ROLE = 'reconciliation-stage1'
_LOG_LABEL = 'degenerate sweep lock-busy streak'


# --------------------------------------------------------------------------- #
# Pure helpers
# --------------------------------------------------------------------------- #


def extract_terminal_task_ids(tree: FilteredTaskTree | None) -> list[str]:
    """Return deduped str task ids from tree.done_tasks + tree.cancelled_tasks.

    active_tasks is never a source — only terminal (done/cancelled) tasks are
    swept for degenerate placeholder nodes. Ids are coerced to str via the
    same int-parse rule as ``task_filter.id_key``, but — unlike ``id_key``,
    which defaults unparseable/missing ids to ``0`` for sorting — a dict that
    is non-dict, missing its ``'id'`` key, or carries an unparseable ``'id'``
    is silently SKIPPED rather than contributing a spurious ``'0'``: an
    accidental "task 0" id could cause the sweep to delete an unrelated node.

    Order is done_tasks first, then cancelled_tasks, each in list order;
    duplicates (an id appearing more than once across both lists) are
    dropped, keeping the first-seen occurrence.

    Returns [] when tree is None or neither done_tasks nor cancelled_tasks
    contains a task with a parseable id.

    Pure: no I/O, no side effects.
    """
    if tree is None:
        return []

    seen: set[str] = set()
    result: list[str] = []
    for task in (*tree.done_tasks, *tree.cancelled_tasks):
        if not isinstance(task, dict):
            continue
        if 'id' not in task:
            continue
        try:
            tid = str(int(task['id']))
        except (TypeError, ValueError):
            continue
        if tid not in seen:
            seen.add(tid)
            result.append(tid)
    return result


# --------------------------------------------------------------------------- #
# Async I/O helpers
# --------------------------------------------------------------------------- #


async def sweep_degenerate_task_nodes(
    memory_service,
    project_id: str,
    task_ids: list[str],
    *,
    name_templates: tuple[str, ...] = DEFAULT_TASK_NODE_NAME_TEMPLATES,
    log: logging.Logger = logger,
) -> dict:
    """Delete degenerate (edge_count == 0) "tasks {id}" placeholder nodes.

    For each ``task_id`` in *task_ids*, and each template in
    *name_templates*, looks up every exact-name node via
    ``memory_service.find_duplicate_entity_nodes`` and deletes any match whose
    ``edge_count`` is exactly 0 via ``memory_service.delete_entity`` (journaled,
    identity-locked, never forced). A node with >= 1 valid edge is NEVER
    deleted — this is a safety invariant, not a tuning knob.

    Args:
        memory_service: The MemoryService (or a double exposing
            ``find_duplicate_entity_nodes(name, *, project_id)`` and
            ``delete_entity(uuid, *, project_id, _source)``).
        project_id: Project whose graph is scanned and deleted from.
        task_ids: Str task ids to check (typically from
            ``extract_terminal_task_ids``).
        name_templates: Node-name templates formatted with ``id=task_id``
            (default: ``DEFAULT_TASK_NODE_NAME_TEMPLATES``).
        log: Logger to use (default: this module's logger).

    Per-node delete outcomes: success → ``deleted``; ``IdentityLockBusy`` →
    ``lock_busy_skipped``, and so is every later degenerate match in the same
    sweep without another delete attempt: the lock is per project, so each
    attempt would wait out its own acquire timeout and be skipped anyway.
    ``NodeNotFoundError`` / ``ActiveEdgesError`` →
    ``refused``; any other exception → ``errors``. A failed lookup, or a match
    with a missing/``None``/unparseable ``edge_count`` (uncertain is never
    treated as degenerate), is also an ``errors`` tally. Best-effort: no
    single failure aborts the sweep. ``asyncio.CancelledError``/
    ``KeyboardInterrupt``/``SystemExit`` are re-raised unchanged.

    Returns:
        dict with int counts: ``scanned``, ``degenerate``, ``deleted``,
        ``errors``, ``lock_busy_skipped`` and ``refused``.

    Empty *task_ids* short-circuits to all-zero stats with no store calls.
    """
    stats = {
        'scanned': 0, 'degenerate': 0, 'deleted': 0, 'errors': 0,
        'lock_busy_skipped': 0, 'refused': 0,
    }

    if not task_ids:
        return stats

    lock_busy = False
    for task_id in task_ids:
        for template in name_templates:
            name = template.format(id=task_id)
            try:
                matches = await memory_service.find_duplicate_entity_nodes(
                    name, project_id=project_id,
                )
            except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                raise
            except Exception:
                log.exception(
                    'degenerate_task_node_sweep: find_duplicate_entity_nodes failed '
                    'for name=%s project_id=%s',
                    name, project_id,
                )
                stats['errors'] += 1
                continue

            for match in matches:
                stats['scanned'] += 1
                try:
                    is_degenerate = int(match['edge_count']) == 0
                except (KeyError, TypeError, ValueError):
                    # A match with a missing/None/unparseable edge_count is
                    # uncertain, not degenerate — never assume 0 and delete.
                    # Tally as best-effort error and move on, mirroring every
                    # other failure mode in this loop.
                    log.exception(
                        'degenerate_task_node_sweep: match with missing/malformed '
                        'edge_count for name=%s project_id=%s: %r',
                        name, project_id, match,
                    )
                    stats['errors'] += 1
                    continue
                if not is_degenerate:
                    continue
                stats['degenerate'] += 1
                if lock_busy:
                    stats['lock_busy_skipped'] += 1
                    continue
                outcome = await _delete_one(memory_service, match['uuid'], project_id, log)
                lock_busy = outcome == 'lock_busy_skipped'
                stats[outcome] += 1

    return stats


async def _delete_one(memory_service, node_uuid: str, project_id: str, log: logging.Logger) -> str:
    """Delete one degenerate node; return the stats key its outcome counts under."""
    try:
        await memory_service.delete_entity(
            node_uuid, project_id=project_id, _source='reconciliation',
        )
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        raise
    except IdentityLockBusy:
        log.info(
            'degenerate_task_node_sweep: identity lock busy; uuid=%s project_id=%s '
            'is retried next cycle',
            node_uuid, project_id,
        )
        return 'lock_busy_skipped'
    except (NodeNotFoundError, ActiveEdgesError) as exc:
        log.info(
            'degenerate_task_node_sweep: delete refused for uuid=%s project_id=%s: %s',
            node_uuid, project_id, exc,
        )
        return 'refused'
    except Exception:
        log.exception(
            'degenerate_task_node_sweep: delete_entity failed for uuid=%s project_id=%s',
            node_uuid, project_id,
        )
        return 'errors'
    return 'deleted'


def escalate_lock_busy_streak(
    escalation_queue: Any, project_id: str, run_id: str, *, streak: int, skipped: int,
) -> bool:
    """File (or fold) the L1 for a project whose sweep hit a busy identity lock *streak* cycles running.

    Best-effort through ``escalation/dedupe.py::file_or_fold_l1``: never raises.
    Returns True iff a new record was minted.
    """
    if file_or_fold_l1 is None or escalation_queue is None:
        return False
    return file_or_fold_l1(
        escalation_queue,
        project_id=project_id,
        subject=project_id,
        category=CATEGORY_DEGENERATE_SWEEP_LOCK_BUSY,
        finding_category=CATEGORY_DEGENERATE_SWEEP_LOCK_BUSY,
        agent_role=_AGENT_ROLE,
        summary=(
            f'Degenerate task-node sweep in {project_id} skipped nodes for a busy identity '
            f'lock {streak} consecutive cycles'
        ),
        detail='\n'.join([
            f'project_id: {project_id}',
            f'run_id: {run_id}',
            f'streak: {streak}',
            f'threshold: {DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD}',
            f'lock_busy_skipped_this_cycle: {skipped}',
            'remedy: a long-held identity lock (durable-queue LLM extraction) starves the '
            'sweep; inspect the write queue, or raise identity_lock.acquire_timeout_seconds',
        ]),
        log=logger,
        log_label=_LOG_LABEL,
    )
