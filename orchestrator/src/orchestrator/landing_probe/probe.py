"""One landing test probe pass: for each recent unprobed landing, run its pre-edit tests against its landed source.

A pass reads the project's landings from runs.db
(``shared/src/shared/quality_series/landings.py::landings``), groups them by
``Landing.unit_id`` (a train's members share one) and drops late claims: a late
claim names a sha an earlier landing already claimed, so the sha's change and
its row are that earlier landing's, and the late task id is not recorded on it.
It keeps the units landed within ``lookback_days`` that the store has not
settled, and probes the oldest ``max_landings_per_pass`` of them. Per unit:

- no base sha (a sha off main's first-parent line): an UNMEASURABLE row;
- no modified test function (``landing_diff``): a NO_MODIFIED_TESTS row, with
  the count of test-support files the landing changed;
- otherwise the landing's merged tree is checked out in the pass's one scratch
  checkout, the modified test files are put back to their pre-landing text at
  their landed paths, the modified functions run in one nested pytest per
  pytest root, and each function's outcome is a result row under a PROBED row.

A failure of one landing (git, the provision command, a pytest run that leaves
no outcome file, a file error) is an ERROR row with a detail line, retried by
later passes until it has ``max_attempts`` attempts; the pass goes on with the
next landing. A pass holds a non-blocking ``flock`` on ``probe_lock_path`` for
its whole run and is skipped (``PassSkip.IN_FLIGHT``) when another holds it; a
pass whose landings cannot be read is skipped (``PassSkip.LANDINGS_UNREADABLE``,
the error in ``skipped_detail``), logged at WARNING. Both children, the
provision command and the nested pytest, start from one environment scrubbed of
the orchestrator's interpreter selection and account pool (``child_environment``).

Every blocking call (sqlite, files, git, the lock) runs in ``asyncio.to_thread`` (INV-8);
the lock is taken and released through cancels, so a cancelled pass never keeps it.
What a row means, and what it does not, is docs/landing-test-probe.md.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hashlib
import logging
import os
import sqlite3
import tempfile
import time
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path

from shared.asyncio_tasks import await_all_through_cancels
from shared.project_layout import landing_test_probe_db, runs_db
from shared.python_env import without_python_env_selection
from shared.quality_series.git_lines import GitObjectMissing, GitTimeout, GitUnavailable
from shared.quality_series.landings import Landing, UnrecognisedTrainEvent, landings
from shared.runs_read.query import open_runs_db
from shared.secret_env import without_account_pool
from shared.tasks_db_readonly import TaskDbUnreadable

from orchestrator.landing_probe.landing_diff import LandingTestDiff, landing_test_diff
from orchestrator.landing_probe.outcomes import MalformedPluginOutcomes, function_result
from orchestrator.landing_probe.pytest_run import nodeid_for, run_root_for, run_test_functions
from orchestrator.landing_probe.scratch import (
    ProvisionFailed,
    ScratchCheckout,
    ScratchGitFailed,
    remove_tree_through_cancels,
    scratch_checkout,
)
from orchestrator.landing_probe.settings import LandingTestProbeConfig
from orchestrator.landing_probe.store import (
    FunctionRecord,
    LandingProbeStatus,
    LandingProbeStore,
    LandingRecord,
)

__all__ = [
    'PassSkip',
    'ProbePassReport',
    'ProbeRunFailed',
    'child_environment',
    'default_scratch_parent',
    'probe_lock_path',
    'run_landing_probe_pass',
]

logger = logging.getLogger(__name__)

_GIT_TIMEOUT_S = 120.0


class PassSkip(StrEnum):
    """Why a pass recorded nothing; each member IS the reported value."""

    IN_FLIGHT = 'in_flight'
    LANDINGS_UNREADABLE = 'landings_unreadable'

#: The read of a project's landings fails with these; the pass is then skipped.
_LANDINGS_UNREADABLE = (
    TaskDbUnreadable, sqlite3.Error, UnrecognisedTrainEvent, GitTimeout, GitUnavailable, GitObjectMissing,
)


class ProbeRunFailed(Exception):
    """A nested pytest run left no usable outcome file."""


#: One landing's probe fails with these; it is then an ERROR row and the pass goes on.
_UNIT_FAILURES = (
    GitTimeout,
    GitUnavailable,
    GitObjectMissing,
    ScratchGitFailed,
    ProvisionFailed,
    ProbeRunFailed,
    MalformedPluginOutcomes,
    OSError,
)


@dataclass(frozen=True)
class ProbePassReport:
    """What one pass recorded, by landing status; ``skipped_reason`` set when the pass did not run."""

    probed: int = 0
    no_modified_tests: int = 0
    unmeasurable: int = 0
    errors: int = 0
    deferred_over_limit: int = 0
    skipped_reason: PassSkip | None = None
    skipped_detail: str | None = None


@dataclass(frozen=True)
class _Unit:
    """One landing: a merge sha and every task that landed under it."""

    merge_sha: str
    base_sha: str | None
    task_ids: tuple[str, ...]
    landed_at: datetime


def default_scratch_parent(project_root: Path) -> Path:
    """Where a pass over *project_root* makes its scratch checkout when the caller names no parent.

    One directory per project: a pass clears the leftovers of its default parent
    under its own project's lock, which says nothing about another project's pass.
    """
    key = hashlib.sha256(str(project_root.resolve()).encode()).hexdigest()[:16]
    return Path(tempfile.gettempdir()) / f'df-landing-probe-{os.getuid()}' / key


def child_environment(environ: Mapping[str, str]) -> dict[str, str]:
    """*environ* without the interpreter selection and account pool a probe child must not inherit.

    The provision command and the nested pytest run the landed tree's code, so
    neither may see the orchestrator's own venv (a ``uv pip install`` or a bare
    ``pip`` would install into it) or its account-pool tokens.
    """
    return without_account_pool(without_python_env_selection(environ))


def probe_lock_path(project_root: Path) -> Path:
    """The single-flight lock file of *project_root*'s probe passes, beside its store."""
    return landing_test_probe_db(project_root).with_name('landing_test_probe.lock')


def _try_lock(path: Path) -> int | None:
    """An fd holding an exclusive flock on *path*, or None when another descriptor holds it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except BaseException:
        os.close(fd)
        raise
    return fd


def _unlock(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


async def _acquire_lock(path: Path) -> int | None:
    """``_try_lock`` in a thread, awaited through cancels; a cancel arriving meanwhile releases what it took."""
    acquiring = asyncio.ensure_future(asyncio.to_thread(_try_lock, path))
    try:
        await await_all_through_cancels([acquiring])
    except asyncio.CancelledError:
        if acquiring.exception() is None and (fd := acquiring.result()) is not None:
            await _release_lock(fd)
        raise
    return acquiring.result()


async def _release_lock(fd: int) -> None:
    await await_all_through_cancels([asyncio.ensure_future(asyncio.to_thread(_unlock, fd))])


async def run_landing_probe_pass(
    project_root: Path,
    settings: LandingTestProbeConfig,
    *,
    main_branch: str,
    now: datetime,
    scratch_parent: Path | None = None,
    limit: int | None = None,
) -> ProbePassReport:
    """Probe the oldest eligible landings of *project_root* landed after ``now - lookback_days``."""
    lock = await _acquire_lock(probe_lock_path(project_root))
    if lock is None:
        logger.info('landing-test-probe: another pass holds %s; skipping', probe_lock_path(project_root))
        return ProbePassReport(skipped_reason=PassSkip.IN_FLIGHT)
    try:
        return await _locked_pass(project_root, settings, main_branch, now, scratch_parent, limit)
    finally:
        await _release_lock(lock)


async def _locked_pass(
    project_root: Path,
    settings: LandingTestProbeConfig,
    main_branch: str,
    now: datetime,
    scratch_parent: Path | None,
    limit: int | None,
) -> ProbePassReport:
    try:
        units = await asyncio.to_thread(_read_units, project_root, main_branch)
    except _LANDINGS_UNREADABLE as exc:
        detail = f'{runs_db(project_root)}: {type(exc).__name__}: {exc}'
        logger.warning('landing-test-probe: skipping the pass, landings unreadable from %s', detail)
        return ProbePassReport(skipped_reason=PassSkip.LANDINGS_UNREADABLE, skipped_detail=detail)
    store = await asyncio.to_thread(LandingProbeStore, landing_test_probe_db(project_root))
    settled = await asyncio.to_thread(store.settled_shas, settings.max_attempts)
    cutoff = now - timedelta(days=settings.lookback_days)
    eligible = sorted(
        (unit for unit in units if unit.landed_at >= cutoff and unit.merge_sha not in settled),
        key=lambda unit: (unit.landed_at, unit.merge_sha),
    )
    cap = limit if limit is not None else settings.max_landings_per_pass
    chosen = eligible[:cap]
    counts: dict[LandingProbeStatus, int] = defaultdict(int)
    parent = scratch_parent or default_scratch_parent(project_root)
    env = child_environment(os.environ)
    async with _LazyScratch(project_root, settings, parent, env, clear_leftovers=scratch_parent is None) as scratch:
        for unit in chosen:
            status = await _probe_unit(project_root, settings, store, scratch, unit, env)
            counts[status] += 1
    return ProbePassReport(
        probed=counts[LandingProbeStatus.PROBED],
        no_modified_tests=counts[LandingProbeStatus.NO_MODIFIED_TESTS],
        unmeasurable=counts[LandingProbeStatus.UNMEASURABLE],
        errors=counts[LandingProbeStatus.ERROR],
        deferred_over_limit=len(eligible) - len(chosen),
    )


def _read_units(project_root: Path, main_branch: str) -> list[_Unit]:
    conn = open_runs_db(runs_db(project_root))
    try:
        rows = landings(conn, project_root, None, main_ref=main_branch).landings
    finally:
        conn.close()
    return _units(rows)


def _units(rows: tuple[Landing, ...]) -> list[_Unit]:
    """One unit per ``unit_id`` of the first claims; a first claim's unit_id is its merge_sha."""
    by_unit: dict[str, list[Landing]] = defaultdict(list)
    for row in rows:
        if not row.late_claim:
            by_unit[row.unit_id].append(row)
    return [
        _Unit(
            merge_sha=members[0].merge_sha,
            base_sha=members[0].base_sha,
            task_ids=tuple(dict.fromkeys(member.task_id for member in members)),
            landed_at=min(member.landed_at for member in members),
        )
        for members in by_unit.values()
    ]


class _LazyScratch:
    """The pass's one scratch checkout, opened by the first landing that needs it and closed with the pass."""

    def __init__(
        self,
        project_root: Path,
        settings: LandingTestProbeConfig,
        parent: Path,
        env: Mapping[str, str],
        *,
        clear_leftovers: bool,
    ) -> None:
        self._project_root = project_root
        self._settings = settings
        self._parent = parent
        self._env = env
        self._clear_leftovers = clear_leftovers
        self._stack = contextlib.AsyncExitStack()
        self._checkout: ScratchCheckout | None = None

    async def __aenter__(self) -> _LazyScratch:
        await self._stack.__aenter__()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self._stack.aclose()

    async def get(self) -> ScratchCheckout:
        if self._checkout is None:
            if self._clear_leftovers:
                await self._remove_leftovers()
            self._checkout = await self._stack.enter_async_context(
                scratch_checkout(
                    self._project_root,
                    parent=self._parent,
                    provision_command=self._settings.provision_command,
                    env=self._env,
                    timeout_s=self._settings.run_timeout_secs,
                )
            )
        return self._checkout

    async def _remove_leftovers(self) -> None:
        """Remove what a killed pass left in the default parent; safe because the pass lock is held."""
        leftovers = await asyncio.to_thread(_entries, self._parent)
        for path in leftovers:
            logger.info('landing-test-probe: removing a leftover scratch checkout %s', path)
            await remove_tree_through_cancels(path)


def _entries(directory: Path) -> list[Path]:
    try:
        return sorted(directory.iterdir())
    except FileNotFoundError:
        return []


async def _probe_unit(
    project_root: Path,
    settings: LandingTestProbeConfig,
    store: LandingProbeStore,
    scratch: _LazyScratch,
    unit: _Unit,
    env: Mapping[str, str],
) -> LandingProbeStatus:
    started = time.monotonic()
    previous = await asyncio.to_thread(store.landing, unit.merge_sha)
    attempts = (previous.landing.attempts if previous is not None else 0) + 1

    async def record(
        status: LandingProbeStatus,
        detail: str | None,
        diff: LandingTestDiff | None = None,
        results: tuple[FunctionRecord, ...] = (),
    ) -> LandingProbeStatus:
        landing = LandingRecord(
            merge_sha=unit.merge_sha,
            base_sha=unit.base_sha,
            task_ids=unit.task_ids,
            landed_at=unit.landed_at,
            probed_at=datetime.now(UTC),
            status=status,
            detail=detail,
            modified_functions=diff.modified_function_count if diff is not None else 0,
            support_files_changed=diff.support_files_changed if diff is not None else 0,
            wall_secs=time.monotonic() - started,
            attempts=attempts,
        )
        await asyncio.to_thread(store.record_landing, landing, results)
        return status

    if unit.base_sha is None:
        return await record(LandingProbeStatus.UNMEASURABLE, "no base: a sha off main's first-parent line")
    base_sha = unit.base_sha
    diff: LandingTestDiff | None = None
    try:
        diff = await asyncio.to_thread(
            landing_test_diff, project_root, base_sha, unit.merge_sha, timeout_s=_GIT_TIMEOUT_S,
        )
        detail = f'unparsable test files: {", ".join(diff.unparsable_files)}' if diff.unparsable_files else None
        if diff.modified_function_count == 0:
            return await record(LandingProbeStatus.NO_MODIFIED_TESTS, detail, diff)
        checkout = await scratch.get()
        await checkout.check_out(unit.merge_sha)
        await checkout.restore_base_versions(base_sha, diff.modified_files)
        results = await _run_functions(checkout, settings, diff, env)
    except _UNIT_FAILURES as exc:
        failure = f'{type(exc).__name__}: {exc}'
        logger.warning(
            'landing-test-probe: landing %s (tasks %s) failed on attempt %d: %s',
            unit.merge_sha, ', '.join(unit.task_ids), attempts, failure,
        )
        return await record(LandingProbeStatus.ERROR, failure, diff)
    return await record(LandingProbeStatus.PROBED, detail, diff, results)


async def _run_functions(
    checkout: ScratchCheckout, settings: LandingTestProbeConfig, diff: LandingTestDiff, env: Mapping[str, str],
) -> tuple[FunctionRecord, ...]:
    """Run every modified function, one nested pytest per pytest root, and map each to its record."""
    by_run_root: dict[Path, list[tuple[str, str, str, str]]] = defaultdict(list)
    for entry in diff.modified_files:
        run_root = await asyncio.to_thread(run_root_for, checkout.root, entry.new_path)
        run_root_rel = run_root.relative_to(checkout.root).as_posix()
        for qualname in entry.functions:
            nodeid = nodeid_for(run_root_rel, entry.new_path, qualname)
            by_run_root[run_root].append((entry.new_path, entry.old_path, qualname, nodeid))
    results: list[FunctionRecord] = []
    for run_root, functions in by_run_root.items():
        run = await run_test_functions(
            run_root,
            [nodeid for *_, nodeid in functions],
            pytest_command=settings.pytest_command,
            timeout_s=settings.run_timeout_secs,
            base_env=env,
            work_parent=checkout.work_dir,
        )
        if run.timed_out:
            raise ProbeRunFailed(f'pytest in {run_root.relative_to(checkout.root)} timed out after {settings.run_timeout_secs}s')
        if run.records is None:
            raise ProbeRunFailed(
                f'pytest in {run_root.relative_to(checkout.root)} exited {run.returncode} and wrote no outcome file; '
                f'output tail: {run.output_tail[-500:]}'
            )
        records = run.records
        results.extend(
            FunctionRecord.for_function(
                file_path=new_path, old_path=old_path, qualname=qualname, result=function_result(nodeid, records),
            )
            for new_path, old_path, qualname, nodeid in functions
        )
    return tuple(sorted(results, key=lambda record: record.function_id))
