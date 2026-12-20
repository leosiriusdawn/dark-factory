"""One landing test probe pass: for each recent unprobed landing, run its pre-edit tests against its landed source.

A pass reads the project's landings from runs.db
(``shared/src/shared/quality_series/landings.py::landings``), groups train
members that share a merge sha into one unit, keeps the units landed within
``lookback_days`` that the store has not settled, and probes the oldest
``max_landings_per_pass`` of them. Per unit:

- no base sha (a late claim, or a sha off main's first-parent line):
  an UNMEASURABLE row;
- no modified test function (``landing_diff``): a NO_MODIFIED_TESTS row, with
  the count of test-support files the landing changed;
- otherwise the landing's merged tree is checked out in the pass's one scratch
  checkout, the modified test files are put back to their pre-landing text at
  their landed paths, the modified functions run in one nested pytest per
  pytest root, and each function's outcome is a result row under a PROBED row.

Every blocking call (sqlite, files, git) runs in ``asyncio.to_thread`` (INV-8).
What a row means, and what it does not, is docs/landing-test-probe.md.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import tempfile
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from shared.project_layout import landing_test_probe_db, runs_db
from shared.quality_series.landings import Landing, landings
from shared.runs_read.query import open_runs_db

from orchestrator.landing_probe.landing_diff import LandingTestDiff, landing_test_diff
from orchestrator.landing_probe.outcomes import function_result
from orchestrator.landing_probe.pytest_run import nodeid_for, run_root_for, run_test_functions
from orchestrator.landing_probe.scratch import ScratchCheckout, scratch_checkout
from orchestrator.landing_probe.settings import LandingTestProbeConfig
from orchestrator.landing_probe.store import (
    FunctionRecord,
    LandingProbeStatus,
    LandingProbeStore,
    LandingRecord,
)

__all__ = ['ProbePassReport', 'ProbeRunFailed', 'default_scratch_parent', 'run_landing_probe_pass']

logger = logging.getLogger(__name__)

_GIT_TIMEOUT_S = 120.0


class ProbeRunFailed(Exception):
    """A nested pytest run left no usable outcome file."""


@dataclass(frozen=True)
class ProbePassReport:
    """What one pass recorded, by landing status; ``skipped_reason`` set when the pass did not run."""

    probed: int = 0
    no_modified_tests: int = 0
    unmeasurable: int = 0
    errors: int = 0
    deferred_over_limit: int = 0
    skipped_reason: str | None = None


@dataclass(frozen=True)
class _Unit:
    """One landing: a merge sha and every task that landed under it."""

    merge_sha: str
    base_sha: str | None
    task_ids: tuple[str, ...]
    landed_at: datetime


def default_scratch_parent() -> Path:
    """Where a pass makes its scratch checkout when the caller names no parent."""
    return Path(tempfile.gettempdir()) / f'df-landing-probe-{os.getuid()}'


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
    store = await asyncio.to_thread(LandingProbeStore, landing_test_probe_db(project_root))
    units = await asyncio.to_thread(_read_units, project_root, main_branch)
    settled = await asyncio.to_thread(store.settled_shas, settings.max_attempts)
    cutoff = now - timedelta(days=settings.lookback_days)
    eligible = sorted(
        (unit for unit in units if unit.landed_at >= cutoff and unit.merge_sha not in settled),
        key=lambda unit: (unit.landed_at, unit.merge_sha),
    )
    cap = limit if limit is not None else settings.max_landings_per_pass
    chosen = eligible[:cap]
    counts: dict[LandingProbeStatus, int] = defaultdict(int)
    async with _LazyScratch(project_root, settings, scratch_parent or default_scratch_parent()) as scratch:
        for unit in chosen:
            status = await _probe_unit(project_root, settings, store, scratch, unit)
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
    by_sha: dict[str, list[Landing]] = defaultdict(list)
    for row in rows:
        by_sha[row.merge_sha].append(row)
    return [
        _Unit(
            merge_sha=sha,
            base_sha=members[0].base_sha,
            task_ids=tuple(dict.fromkeys(member.task_id for member in members)),
            landed_at=min(member.landed_at for member in members),
        )
        for sha, members in by_sha.items()
    ]


class _LazyScratch:
    """The pass's one scratch checkout, opened by the first landing that needs it and closed with the pass."""

    def __init__(self, project_root: Path, settings: LandingTestProbeConfig, parent: Path) -> None:
        self._project_root = project_root
        self._settings = settings
        self._parent = parent
        self._stack = contextlib.AsyncExitStack()
        self._checkout: ScratchCheckout | None = None

    async def __aenter__(self) -> _LazyScratch:
        await self._stack.__aenter__()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self._stack.aclose()

    async def get(self) -> ScratchCheckout:
        if self._checkout is None:
            self._checkout = await self._stack.enter_async_context(
                scratch_checkout(
                    self._project_root,
                    parent=self._parent,
                    provision_command=self._settings.provision_command,
                    env=dict(os.environ),
                    timeout_s=self._settings.run_timeout_secs,
                )
            )
        return self._checkout


async def _probe_unit(
    project_root: Path,
    settings: LandingTestProbeConfig,
    store: LandingProbeStore,
    scratch: _LazyScratch,
    unit: _Unit,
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
        return await record(LandingProbeStatus.UNMEASURABLE, "no base: a late claim or a sha off main's first-parent line")
    base_sha = unit.base_sha
    diff = await asyncio.to_thread(
        landing_test_diff, project_root, base_sha, unit.merge_sha, timeout_s=_GIT_TIMEOUT_S,
    )
    detail = f'unparsable test files: {", ".join(diff.unparsable_files)}' if diff.unparsable_files else None
    if diff.modified_function_count == 0:
        return await record(LandingProbeStatus.NO_MODIFIED_TESTS, detail, diff)
    checkout = await scratch.get()
    await checkout.check_out(unit.merge_sha)
    await checkout.restore_base_versions(base_sha, diff.modified_files)
    results = await _run_functions(checkout, settings, diff)
    return await record(LandingProbeStatus.PROBED, detail, diff, results)


async def _run_functions(
    checkout: ScratchCheckout, settings: LandingTestProbeConfig, diff: LandingTestDiff,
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
            base_env=dict(os.environ),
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
