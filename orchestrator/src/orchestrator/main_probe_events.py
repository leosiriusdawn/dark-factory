"""The caller side of the contagion guard's record: measure what only a caller can, then emit.

A caller binds :func:`main_probe_sink` and hands it to
``verify.py::verify_failure_is_preexisting_on_main`` as ``record_sink``. The
sink adds main's tip age and whether every failing file is new on the branch
(both from git), and whether another task failed alike recently (from runs.db's
own ``main_probe`` rows), then writes one row and logs one INFO line, plus one
row and one WARNING when an audit disagrees. It never raises. Fields and
queries: OPERATIONS.md, "The contagion guard's main_probe events".
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

from shared.git_async import run_git

from orchestrator.event_store import EventType
from orchestrator.main_probe_record import (
    MAIN_PROBE_INFO_FORMAT,
    AuditOutcome,
    Corroboration,
    CorroborationMatch,
    MainProbeEvent,
    MainProbeRecord,
    MainProbeSink,
    ProbeCallContext,
    ProbedFailure,
)
from orchestrator.verify import node_id_module_candidates

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig
    from orchestrator.event_store import EventStore

__all__ = [
    'CORROBORATION_WINDOWS',
    'corroboration',
    'failing_files_all_task_added',
    'main_probe_sink',
    'main_tip_age_secs',
]

logger = logging.getLogger(__name__)

#: The look-back windows of shadow.corroborated, shortest first.
CORROBORATION_WINDOWS: Final = (timedelta(hours=6), timedelta(hours=24), timedelta(hours=72))

_GIT_TIMEOUT_SECS: Final = 15.0


def _alike(data: Mapping[str, Any], failure: ProbedFailure) -> bool:
    if failure.tests.ids:
        return set(failure.tests.ids) <= set(data.get('failing_ids') or ())
    return data.get('category') == failure.category and data.get('hint_digest') == failure.hint_digest


def corroboration(
    rows: Iterable[Mapping[str, Any]], failure: ProbedFailure, task_id: str, now: datetime,
) -> Corroboration:
    """Did another task's ``main_probe`` row in *rows* fail alike within each window before *now*.

    Alike is test-id containment when *failure* has ids (every one of them in
    the row's failing_ids), else equal category and hint_digest. A row of
    *task_id* itself never counts, whatever its role.
    """
    hits = [False] * len(CORROBORATION_WINDOWS)
    for row in rows:
        if row.get('task_id') == task_id or not _alike(row.get('data') or {}, failure):
            continue
        age = now - datetime.fromisoformat(row['timestamp'])
        for index, window in enumerate(CORROBORATION_WINDOWS):
            hits[index] = hits[index] or age <= window
    match = CorroborationMatch.TEST_IDS if failure.tests.ids else CorroborationMatch.CATEGORY_HINT
    return Corroboration(*hits, match=match)


async def main_tip_age_secs(project_root: Path, main_sha: str) -> float | None:
    """Seconds since *main_sha* was committed; None when git cannot say."""
    try:
        result = await run_git(
            ['git', 'show', '-s', '--format=%ct', main_sha], cwd=project_root, timeout=_GIT_TIMEOUT_SECS,
        )
        if not result.ok:
            return None
        return datetime.now(UTC).timestamp() - int(result.stdout.strip())
    except Exception:
        logger.warning('main_probe_events: main tip age unreadable', exc_info=True)
        return None


def _repo_path(task_tree: Path, modules: Mapping[str, ModuleConfig], file: str) -> str | None:
    """*file*, a failing node id's file, as one repo path in *task_tree*; None when unresolved or ambiguous."""
    paths = {qualified.split('::', 1)[0] for _, qualified in node_id_module_candidates(task_tree, modules, f'{file}::_')}
    if len(paths) == 1:
        return paths.pop()
    if not paths and (task_tree / file).is_file():
        return file
    return None


async def failing_files_all_task_added(
    project_root: Path,
    task_tree: Path,
    module_configs: Iterable[ModuleConfig],
    main_sha: str,
    files: Sequence[str],
) -> bool | None:
    """True iff every failing file is absent at *main_sha*, False iff any exists there; None when unknown.

    Unknown: no file, a file that resolves to no repo path or to several, or git failing.
    """
    try:
        if not files:
            return None
        modules = {mc.prefix: mc for mc in module_configs}
        paths = [_repo_path(task_tree, modules, file) for file in files]
        if any(path is None for path in paths):
            return None
        result = await run_git(
            ['git', 'cat-file', '--batch-check'], cwd=project_root,
            input_text=''.join(f'{main_sha}:{path}\n' for path in paths), timeout=_GIT_TIMEOUT_SECS,
        )
        lines = result.stdout.splitlines()
        if not result.ok or len(lines) != len(paths):
            return None
        return all(line.endswith(' missing') for line in lines)
    except Exception:
        logger.warning('main_probe_events: failing files unreadable', exc_info=True)
        return None


async def _corroborated(
    event_store: EventStore, record: MainProbeRecord, task_id: str, now: datetime,
) -> Corroboration | None:
    """Corroboration from the store's earlier rows; None when they cannot be read.

    The read runs off the event loop, and the task's own rows are dropped in SQL.
    """
    try:
        rows = await asyncio.to_thread(
            event_store.fetch_events_since,
            EventType.main_probe, now - CORROBORATION_WINDOWS[-1], exclude_task_id=task_id, fire_safe=False,
        )
        return corroboration(rows, record.failure, task_id, now)
    except Exception:
        logger.warning('main_probe_events: reading earlier main_probe rows failed', exc_info=True)
        return None


async def _event(
    ctx: ProbeCallContext,
    record: MainProbeRecord,
    event_store: EventStore | None,
    project_root: Path,
    task_tree: Path,
    module_configs: Sequence[ModuleConfig],
    registry: Mapping[str, ModuleConfig],
) -> MainProbeEvent:
    if event_store is None:
        # The git facts and corroboration live only in the row, so without a
        # store there is nothing to measure them for.
        return MainProbeEvent(ctx, record)
    corroborated = await _corroborated(event_store, record, ctx.task_id, datetime.now(UTC))
    if record.main_sha is None:
        return MainProbeEvent(ctx, record, corroborated=corroborated)
    return MainProbeEvent(
        ctx, record,
        main_tip_age_secs=await main_tip_age_secs(project_root, record.main_sha),
        # The registry widens the task's modules: a merge gate at breadth='full'
        # fails in modules the task never touched. The task's own config wins a prefix.
        failing_files_all_task_added=await failing_files_all_task_added(
            project_root, task_tree, [*registry.values(), *module_configs],
            record.main_sha, record.failure.tests.files,
        ),
        corroborated=corroborated,
    )


def _report_disagreement(event: MainProbeEvent, event_store: EventStore | None) -> None:
    ctx = event.context
    logger.warning(
        'main_probe audit: task %s attempt %d: probing main %.10s found it red where its merge gate pass had '
        'cleared the failure; the probe answers, and that pass clears nothing more',
        ctx.task_id, ctx.attempt, event.record.main_sha,
    )
    if event_store is None:
        return
    try:
        event_store.emit(
            EventType.main_probe_audit_disagreement, task_id=ctx.task_id, phase='verify', role=ctx.role,
            data=event.audit_disagreement_data(),
        )
    except Exception:
        logger.warning('main_probe_events: writing the disagreement row failed', exc_info=True)


def main_probe_sink(
    ctx: ProbeCallContext,
    *,
    event_store: EventStore | None,
    project_root: Path,
    task_tree: Path,
    module_configs: Iterable[ModuleConfig],
    registry: Mapping[str, ModuleConfig],
) -> MainProbeSink:
    """The ``record_sink`` for one guard call: one ``main_probe`` row (when *event_store* is given) and one INFO line.

    A disagreeing audit adds a ``main_probe_audit_disagreement`` row and a WARNING.
    A failing file resolves against *module_configs* (the caller's) widened by
    *registry* (``config.module_configs_or_empty``), the same widening the
    guard's own shadow facts use (``verify.py::_entry_shadows``).
    Corroboration is read before this call's row is written. With no store no
    git runs, since only the row carries what git measures. A failure at any
    stage leaves its fields null or skips the row, and the INFO line is still logged.
    """
    modules = tuple(module_configs)

    async def _sink(record: MainProbeRecord) -> None:
        try:
            event = await _event(ctx, record, event_store, project_root, task_tree, modules, registry)
        except Exception:
            logger.warning('main_probe_events: measuring the caller facts failed', exc_info=True)
            event = MainProbeEvent(ctx, record)
        if event_store is not None:
            try:
                event_store.emit(
                    EventType.main_probe, task_id=ctx.task_id, phase='verify', role=ctx.role,
                    data=event.event_data(), duration_ms=event.duration_ms,
                )
            except Exception:
                logger.warning('main_probe_events: writing the main_probe row failed', exc_info=True)
        if record.audit is AuditOutcome.DISAGREED:
            _report_disagreement(event, event_store)
        try:
            logger.info(MAIN_PROBE_INFO_FORMAT, *event.log_args())
        except Exception:
            logger.warning('main_probe_events: rendering the INFO line failed', exc_info=True)

    return _sink
