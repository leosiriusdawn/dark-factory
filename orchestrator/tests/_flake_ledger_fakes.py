"""Shared fakes for the flake ledger's task-filing seam and escalation queue.

``FakeLedgerTaskClient`` stands in for ``flake_ledger.FlakeLedgerTaskClient``;
``RecordingQueue`` is the real ``EscalationQueue`` that also keeps what it was handed.
They live here, not in a test file, so every flake-ledger suite can share them
without one test file importing another.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from pathlib import Path

from escalation.queue import EscalationQueue
from shared.task_submit import SubmitFailed, SubmitOutcome, SubmittedTask

from orchestrator.flake_debt_drain import (
    REGRESSED_AFTER_RESOLUTION,
    STALE_DUE_ESCALATION_SENTINEL,
)


class FakeLedgerTaskClient:
    """The ``flake_ledger.FlakeLedgerTaskClient`` seam, recorded, minting a DISTINCT id
    per filing (``deflake-N``), so "each test got its own owner" is testable.

    An id handed out by ``submit_task`` is registered as *status_after_submit*;
    *statuses* pre-seeds or overrides that per id.  ``get_task`` reads the SAME status
    map, and a ``done`` task carries ``metadata.done_provenance`` naming its entry in
    *commits*.  An unknown id is a corroborated absence, ``(None, None)``.
    :meth:`finish` and :meth:`cancel` are the orchestrator completing or cancelling a
    task: the live state changes and the ledger is never told.

    ``get_statuses`` returns the ``(statuses, error)`` PAIR the Protocol declares — a
    bare dict would make every corroboration raise into the ledger's degrade branch and
    the live-owner dedup branch would never run.

    *submit_raises* (toggleable) makes ``submit_task`` raise it.  *planning_commits*
    (toggleable): ``commit_planning`` releases a ``deferred`` task to
    ``pending``; ``False`` records the call and leaves it ``deferred``, the silent
    failure.  *unreachable* (toggleable): fused-memory is down — ``submit_task``
    answers ``SubmitFailed``, the reads answer an error half, ``commit_planning`` does
    nothing.  *submit_hangs* / *commit_hangs* (toggleable) never answer, setting
    :attr:`submit_entered` / :attr:`commit_entered` first.  *on_call* runs at the start
    of every method (a test's clock advance).  *folds_titles* (toggleable) is the task
    store's candidate key: a submission whose title matches an existing task that is not
    cancelled is answered as COMBINED into that task, a ``done`` one included.
    *get_task_hangs* (toggleable) makes ``get_task`` never answer, setting
    :attr:`get_task_entered` first.  *deferrals* (toggleable) maps an id to the
    ``metadata.deferral`` its ``get_task`` carries.
    """

    def __init__(
        self,
        *,
        submit_raises: BaseException | None = None,
        status_after_submit: str = 'pending',
        statuses: dict[str, str] | None = None,
        commits: dict[str, str] | None = None,
        statuses_error: Exception | None = None,
        statuses_raises: BaseException | None = None,
        order: list[str] | None = None,
        planning_commits: bool = True,
        unreachable: bool = False,
        submit_hangs: bool = False,
        commit_hangs: bool = False,
        on_call: Callable[[], None] | None = None,
        folds_titles: bool = False,
        get_task_hangs: bool = False,
        deferrals: dict[str, dict] | None = None,
    ) -> None:
        self.folds_titles = folds_titles
        self.deferrals: dict[str, dict] = dict(deferrals or {})
        self.get_task_hangs = get_task_hangs
        self._titles: dict[str, str] = {}
        self.submit_calls: list[dict] = []
        self.statuses_calls: list[list[str]] = []
        self.task_calls: list[str] = []
        self.commit_calls: list[list[str]] = []
        self.filed: list[str] = []
        self.order: list[str] = order if order is not None else []
        self.planning_commits = planning_commits
        self.unreachable = unreachable
        self.submit_hangs = submit_hangs
        self.commit_hangs = commit_hangs
        self.submit_entered = asyncio.Event()
        self.commit_entered = asyncio.Event()
        self.get_task_entered = asyncio.Event()
        self._on_call = on_call
        self.submit_raises = submit_raises
        self._status_after_submit = status_after_submit
        self._statuses: dict[str, str] = dict(statuses or {})
        self._commits: dict[str, str] = dict(commits or {})
        self._statuses_error = statuses_error
        self._statuses_raises = statuses_raises

    def _enter(self, name: str) -> None:
        self.order.append(name)
        if self._on_call is not None:
            self._on_call()

    async def submit_task(self, arguments: dict) -> SubmitOutcome:
        self._enter('submit_task')
        self.submit_calls.append(arguments)
        if self.submit_hangs:
            self.submit_entered.set()
            await asyncio.Event().wait()
        if self.submit_raises is not None:
            raise self.submit_raises
        if self.unreachable:
            return SubmitFailed('unreachable')
        if self.folds_titles:
            for task_id, title in self._titles.items():
                if title == arguments['title'] and self._statuses.get(task_id) != 'cancelled':
                    return SubmittedTask(task_id, self._statuses.get(task_id), combined=True)
        new_id = f'deflake-{len(self.filed) + 1}'
        self._titles[new_id] = arguments['title']
        self.filed.append(new_id)
        self._statuses.setdefault(new_id, self._status_after_submit)
        return SubmittedTask(new_id, self._status_after_submit)

    async def get_statuses(
        self, ids: list[str],
    ) -> tuple[dict[str, str], Exception | None]:
        self._enter('get_statuses')
        self.statuses_calls.append(list(ids))
        if self._statuses_raises is not None:
            raise self._statuses_raises
        if self.unreachable:
            return {}, ConnectionError('unreachable')
        return (
            {i: self._statuses[i] for i in ids if i in self._statuses},
            self._statuses_error,
        )

    async def get_task(self, task_id: str) -> tuple[dict | None, Exception | None]:
        self._enter('get_task')
        self.task_calls.append(task_id)
        if self.get_task_hangs:
            self.get_task_entered.set()
            await asyncio.Event().wait()
        if self.unreachable:
            return None, ConnectionError('unreachable')
        if task_id not in self._statuses:
            return None, None
        status = self._statuses[task_id]
        metadata: dict = {}
        if status == 'done' and task_id in self._commits:
            metadata = {
                'done_provenance': {'kind': 'merged', 'commit': self._commits[task_id]},
            }
        if task_id in self.deferrals:
            metadata['deferral'] = self.deferrals[task_id]
        return {'id': task_id, 'status': status, 'metadata': metadata}, None

    async def commit_planning(self, task_ids: list[str]) -> None:
        self._enter('commit_planning')
        self.commit_calls.append(list(task_ids))
        if self.commit_hangs:
            self.commit_entered.set()
            await asyncio.Event().wait()
        if self.unreachable or not self.planning_commits:
            return
        for task_id in task_ids:
            if self._statuses.get(task_id) == 'deferred':
                self._statuses[task_id] = 'pending'

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]:
        """The owner index, empty: every filing here is the ledger's own."""
        return [], None

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None:
        return None

    def finish(self, task_id: str, *, commit: str | None = None) -> None:
        """*task_id* goes ``done``, its fix merged at *commit* when one is recorded."""
        self._statuses[task_id] = 'done'
        if commit is not None:
            self._commits[task_id] = commit

    def cancel(self, task_id: str) -> None:
        """*task_id* goes ``cancelled``, as the orchestrator cancels a task: the ledger is
        never told."""
        self._statuses[task_id] = 'cancelled'

    def status(self, task_id: str) -> str | None:
        return self._statuses.get(task_id)


class RecordingQueue(EscalationQueue):
    """The real queue, with every submitted record also kept in :attr:`submitted`."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.submitted: list = []

    def submit(self, escalation) -> str:
        self.submitted.append(escalation)
        return super().submit(escalation)

    def regressions(self) -> list:
        return [e for e in self.submitted if e.category == REGRESSED_AFTER_RESOLUTION]

    def stale_records(self) -> list:
        return self.get_by_task(STALE_DUE_ESCALATION_SENTINEL, status='pending')
