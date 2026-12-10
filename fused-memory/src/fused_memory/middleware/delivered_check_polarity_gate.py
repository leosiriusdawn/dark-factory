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
handed.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from shared.delivered_check_polarity import (
    GATE_REF,
    extract_delivered_checks,
    lint_delivered_checks,
    polarity_error,
)

from fused_memory.middleware.lock_charter_guard import extract_files

__all__ = [
    'PolarityVerdict',
    'gate_submission',
    'lint_checks',
    'with_polarity_warnings',
]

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
) -> PolarityVerdict:
    """Lint *checks* against ``main`` of *project_root*. Never raises.

    The lint shells out to git, so it runs off the event loop.
    """
    if not checks:
        return PolarityVerdict()
    findings = await asyncio.to_thread(
        lint_delivered_checks, checks, files=files, repo_root=project_root, ref=GATE_REF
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


def with_polarity_warnings(result: Any, verdict: PolarityVerdict) -> Any:
    """*result* plus the verdict's warnings, when there are any and *result*
    is a dict that does not report an error; otherwise *result* itself."""
    if not verdict.warnings or not isinstance(result, dict) or 'error' in result:
        return result
    return {**result, _WARNINGS_KEY: list(verdict.warnings)}
