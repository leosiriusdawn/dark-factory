"""Resolve cross-project ``"<project_id>:<task_id>"`` dependency strings to task statuses or sentinels."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping

from shared.project_id import normalize_project_id

MALFORMED = 'malformed'
UNKNOWN_PROJECT = 'unknown_project'
UNKNOWN_TASK = 'unknown_task'


async def resolve_external_statuses(
    deps: Iterable[str],
    *,
    root_for_project: Callable[[str], str | None],
    read_statuses: Callable[[str, list[str]], Awaitable[Mapping[str, str]]],
) -> dict[str, str]:
    """Map each verbatim dep string to its task's status, or to a sentinel.

    ``root_for_project`` takes a normalised project_id and returns its root, or
    ``None`` for an unknown project. ``read_statuses(root, ids)`` is issued once
    per distinct known project. A raising read propagates: sentinels mean
    "unresolvable", never "couldn't answer".
    """
    result: dict[str, str] = {}
    # norm_project_id -> (root, [(verbatim_dep, task_id), ...])
    project_batches: dict[str, tuple[str, list[tuple[str, str]]]] = {}

    for dep in deps:
        project_id, sep, task_id = dep.partition(':')
        # Malformed: no colon, an empty half, or a task id that is not a plain
        # non-negative integer (rejects dotted subtask forms like "15.2", signs
        # and non-numerics, mirroring add_dependency's subtask rejection).
        if not sep or not project_id or not task_id or not task_id.isdigit():
            result[dep] = MALFORMED
            continue
        # The raise-free normalize_project_id, not canonicalize_project_id: the
        # contract is sentinel-only, so a path-shaped project_id falls through
        # to UNKNOWN_PROJECT rather than raising.
        norm_project_id = normalize_project_id(project_id)
        if norm_project_id in project_batches:
            project_batches[norm_project_id][1].append((dep, task_id))
            continue
        root = root_for_project(norm_project_id)
        if root is None:
            result[dep] = UNKNOWN_PROJECT
            continue
        project_batches[norm_project_id] = (root, [(dep, task_id)])

    for root, dep_pairs in project_batches.values():
        statuses = await read_statuses(root, [tid for _, tid in dep_pairs])
        for dep, task_id in dep_pairs:
            result[dep] = statuses.get(task_id, UNKNOWN_TASK)

    return result
