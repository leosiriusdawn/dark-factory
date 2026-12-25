"""The write-path delivered_check polarity gate (task 6035).

The single home of turning a write's ``metadata.delivered_checks`` into a
polarity rejection or warnings, at every write that introduces or changes
them: ``commit_planning``, ``submit_task`` (curator path), ``update_task``
and a ``set_task_status`` deferred->pending release. The rules are
``shared.delivered_check_polarity``'s; the author-facing guide is
``docs/task-authoring.md`` §3.3.

A rejection is the ``DeliveredCheckPolarityViolation`` payload, returned to
the caller before anything is written. ``warn`` and ``errored`` findings
never block: they are attached to the result as ``delivered_check_warnings``
entries ``{task_id, name, code, severity, message}``.

Stateless: each entry point reads the store only through the callable it is
handed. ``commit_planning`` also supplies the removal claims of the project's
other open tasks (:func:`read_sibling_claims`); the other entry points judge
without them.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from shared.delivered_check_polarity import (
    GATE_REF,
    extract_delivered_checks,
    lint_delivered_checks,
    polarity_error,
)
from shared.delivered_check_siblings import NO_SIBLINGS, SiblingClaims, sibling_claims
from shared.mcp_envelope import write_failure_reason
from shared.task_statuses import TERMINAL, TaskStatus

from fused_memory.backends.metadata_lookup import DEFAULT_LOOKUP_LIMIT
from fused_memory.middleware.lock_charter_guard import extract_files
from fused_memory.middleware.metadata_dict import raw_metadata_dict

__all__ = [
    'PolarityVerdict',
    'gate_release',
    'gate_submission',
    'gate_update',
    'lint_checks',
    'read_sibling_claims',
    'with_polarity_warnings',
]

logger = logging.getLogger(__name__)

_SOURCE = 'delivered_check_polarity_gate'
_WARNINGS_KEY = 'delivered_check_warnings'


@dataclass(frozen=True)
class PolarityVerdict:
    """A write's polarity outcome: a payload to return instead of writing,
    or the non-blocking findings to attach to the write's result."""

    rejection: dict[str, Any] | None = None
    warnings: tuple[dict[str, Any], ...] = ()


async def lint_checks(
    checks: Sequence[dict[str, Any]],
    *,
    files: Sequence[str],
    project_root: str,
    task_id: str | None,
    siblings: SiblingClaims = NO_SIBLINGS,
) -> PolarityVerdict:
    """Lint *checks* against ``main`` of *project_root*. Never raises.

    The lint shells out to git, so it runs off the event loop. *siblings*
    are other open tasks' removal claims; *task_id*'s own are dropped, since
    a task is never its own sibling.
    """
    if not checks:
        return PolarityVerdict()
    findings = await asyncio.to_thread(
        lint_delivered_checks,
        checks,
        files=files,
        repo_root=project_root,
        ref=GATE_REF,
        siblings=siblings.without(task_id) if task_id else siblings,
    )
    if any(f.severity == 'reject' for f in findings):
        return PolarityVerdict(rejection=polarity_error(findings, task_id=task_id))
    return PolarityVerdict(
        warnings=tuple(
            {
                'task_id': task_id,
                'name': f.check_name,
                'code': f.code,
                'severity': f.severity,
                'message': f.message,
            }
            for f in findings
        )
    )


async def read_sibling_claims(
    lookup_page: Callable[[int, int], Awaitable[object]],
) -> SiblingClaims:
    """The removal claims in every task *lookup_page* returns. Never raises.

    *lookup_page(limit, offset)* answers one ``find_tasks_by_metadata`` page
    (``{results, total}``, rows carrying ``matched_value``); it is paged on
    ``total`` like ``cancel_children_gate.py::find_all``, which is typed to a
    backend and so cannot be reused here. The claims only feed WARN findings,
    so a failed read or a malformed reply logs and returns no claims: an
    availability failure must never block planning.
    """
    rows: list[tuple[object, object]] = []
    read = 0
    try:
        while True:
            page = await lookup_page(DEFAULT_LOOKUP_LIMIT, read)
            if not isinstance(page, Mapping):
                raise TypeError(f'malformed lookup reply: {type(page).__name__}')
            results = page['results']
            total = page['total']
            if not isinstance(results, list) or not isinstance(total, int):
                raise TypeError(f'malformed lookup reply: {type(results).__name__} results')
            read += len(results)
            rows.extend(
                (row['task_id'], row.get('matched_value'))
                for row in results
                if isinstance(row, Mapping) and row.get('task_id') is not None
            )
            if not results or read >= total:
                # Compiling every sibling ERE is CPU work that grows with the
                # open-task count: keep it off the shared server's event loop.
                return await asyncio.to_thread(sibling_claims, rows)
    except Exception:
        logger.warning(
            'delivered_check polarity gate: could not read sibling delivered_checks; '
            'judging without siblings',
            exc_info=True,
        )
        return NO_SIBLINGS


async def gate_submission(
    metadata: str | dict[str, Any] | None, *, project_root: str, planning_mode: bool
) -> PolarityVerdict:
    """Judge a ``submit_task`` on the curator path.

    A ``planning_mode`` task is created deferred and is judged when it is
    released, by ``commit_planning`` or :func:`gate_release`.
    """
    if planning_mode:
        return PolarityVerdict()
    return await lint_checks(
        extract_delivered_checks(metadata),
        files=extract_files(metadata),
        project_root=project_root,
        task_id=None,
    )


async def gate_update(
    metadata: str | dict[str, Any] | None,
    *,
    task_id: str,
    project_root: str,
    read_task: Callable[[], Awaitable[object]],
) -> PolarityVerdict:
    """Judge an ``update_task`` write: only the entries it introduces or changes.

    An incoming entry equal to a stored one is an echo under any metadata
    mode and is never re-judged. A done or cancelled task is not judged at
    all: for a landed producer ``main`` is no longer the pre-task tree, so
    a correct repair is green there. Declared files are the write's own
    ``metadata.files`` when it carries that key, else the stored ones.
    """
    incoming = extract_delivered_checks(metadata)
    if not incoming:
        return PolarityVerdict()
    status, stored_metadata = await _stored(read_task)
    if isinstance(status, str) and status in TERMINAL:
        return PolarityVerdict()
    stored_checks = extract_delivered_checks(stored_metadata)
    introduced = [entry for entry in incoming if entry not in stored_checks]
    written = raw_metadata_dict(metadata, source=_SOURCE)
    return await lint_checks(
        introduced,
        files=extract_files(written if 'files' in written else stored_metadata),
        project_root=project_root,
        task_id=task_id,
    )


async def gate_release(
    task_ids: Sequence[str],
    *,
    status: str,
    project_root: str,
    read_task: Callable[[str], Awaitable[object]],
) -> PolarityVerdict:
    """Judge a ``set_task_status`` to ``pending`` of tasks stored ``deferred``.

    All-or-nothing over the batch: the first rejection is returned before
    anything is flipped. Tasks in any other stored status are not judged.
    """
    if status != TaskStatus.PENDING:
        return PolarityVerdict()
    stored = await asyncio.gather(
        *(_stored(functools.partial(read_task, task_id)) for task_id in task_ids)
    )
    warnings: list[dict[str, Any]] = []
    for task_id, (stored_status, stored_metadata) in zip(task_ids, stored, strict=True):
        if stored_status != TaskStatus.DEFERRED:
            continue
        verdict = await lint_checks(
            extract_delivered_checks(stored_metadata),
            files=extract_files(stored_metadata),
            project_root=project_root,
            task_id=task_id,
        )
        if verdict.rejection is not None:
            return verdict
        warnings.extend(verdict.warnings)
    return PolarityVerdict(warnings=tuple(warnings))


async def _stored(read: Callable[[], Awaitable[object]]) -> tuple[object, dict[str, Any]]:
    """The stored task's ``(status, metadata)``; ``(None, {})`` when the read
    fails or returns no task dict, so the write is judged on its own."""
    try:
        task = await read()
    except Exception:
        logger.warning(
            'delivered_check polarity gate: could not read the stored task; '
            'judging the write alone',
            exc_info=True,
        )
        return None, {}
    if not isinstance(task, dict):
        return None, {}
    return task.get('status'), raw_metadata_dict(task.get('metadata'), source=_SOURCE)


def with_polarity_warnings(result: Any, verdict: PolarityVerdict) -> Any:
    """*result* plus the verdict's warnings, when there are any and *result*
    is a successful write's reply by ``shared.mcp_envelope.write_failure_reason``;
    otherwise *result* itself."""
    if not verdict.warnings or write_failure_reason(result) is not None:
        return result
    return {**result, _WARNINGS_KEY: list(verdict.warnings)}
