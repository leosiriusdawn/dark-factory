"""Protocol that codifies the task-backend surface used by ``TaskInterceptor``.

:class:`fused_memory.backends.sqlite_task_backend.SqliteTaskBackend`
implements this protocol; new task backends slot in by satisfying the same
surface so the interceptor can be typed against a single shape.

``parse_prd`` and ``expand_task`` are intentionally absent —
orchestrator-side PRD decomposition goes through ``planning_mode`` + the
curator instead.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from shared.defects import DeclareEvent, OutcomeEvent
from shared.task_metadata_wire import MetadataMode, TextMode
from shared.task_transitions import ActorClass

from fused_memory.backends.edge_drop import EdgeDrop
from fused_memory.backends.landed_files_index import (
    LandedFilesQuery,
    LandedFilesResult,
    Landing,
    MergedCompletion,
)
from fused_memory.backends.metadata_lookup import DEFAULT_LOOKUP_LIMIT
from fused_memory.backends.row_patch import RowPatch
from fused_memory.backends.task_backend_types import (
    AddTaskResult,
    DefectWriteResult,
    DependencyResult,
    GetTasksResult,
    MetadataLookupResult,
    RemoveTaskResult,
    SetTaskStatusResult,
    StatusWriteNotPersistedResult,
    TaskFactsRow,
    TaskPageResult,
    UpdateTaskResult,
    ValidateDependenciesResult,
)
from fused_memory.backends.task_order import TaskOrder


@runtime_checkable
class TaskBackendProtocol(Protocol):
    """The public task-store surface every task backend implements."""

    # ── Lifecycle ──────────────────────────────────────────────────────

    @property
    def connected(self) -> bool:
        """Whether the backend is currently usable."""
        ...

    @property
    def restart_count(self) -> int:
        """Number of successful (re)connects. SQLite backends may pin this at 1."""
        ...

    async def start(self) -> None:
        """Bring the backend up. Idempotent — repeated calls are no-ops."""
        ...

    async def close(self) -> None:
        """Tear the backend down. Idempotent."""
        ...

    async def ensure_connected(self) -> None:
        """Wait briefly until the backend is usable, or raise."""
        ...

    async def is_alive(self) -> tuple[bool, str | None]:
        """``(alive, error_message)`` — read-only health probe."""
        ...

    # ── Reads ──────────────────────────────────────────────────────────

    async def get_tasks(
        self, project_root: str, tag: str | None = None,
        statuses: list[str] | None = None,
        fields: Sequence[str] | None = None,
        *,
        ids: Sequence[str] | None = None,
        order_by: TaskOrder = TaskOrder.ID,
    ) -> GetTasksResult:
        """``fields`` projects each row; the contract is ``fused_memory/backends/task_projection.py``.

        ``ids`` narrows to those tasks, an unknown or non-numeric id omitted;
        ``order_by`` is ``fused_memory/backends/task_order.py::TaskOrder``.
        """
        ...

    async def get_task_page(
        self, project_root: str, tag: str | None = None,
        statuses: list[str] | None = None,
        fields: Sequence[str] | None = None,
        *,
        limit: int,
        offset: int,
        ids: Sequence[str] | None = None,
        order_by: TaskOrder = TaskOrder.ID,
    ) -> TaskPageResult:
        """One window of ``get_tasks``' rows plus their total; the statement is ``fused_memory/backends/task_rows_sql.py``.

        ``ids`` and ``order_by`` are as for :meth:`get_tasks`.
        """
        ...

    async def get_task(
        self, task_id: str, project_root: str, tag: str | None = None
    ) -> dict: ...

    async def find_tasks_by_metadata(
        self,
        project_root: str,
        key: str,
        value: str | int | None = None,
        *,
        statuses: list[str] | None = None,
        limit: int = DEFAULT_LOOKUP_LIMIT,
        offset: int = 0,
        tag: str | None = None,
        include_value: bool = False,
        include_rows: bool = False,
    ) -> MetadataLookupResult:
        """One page of tasks whose top-level ``metadata[key]`` matches; see plans/task-metadata-lookup-prd.md."""
        ...

    async def get_statuses_raw(
        self,
        project_root: str,
        tag: str | None = None,
        ids: list[str] | None = None,
    ) -> dict[str, str]:
        """Return ``{id_str: status_str}`` without decoding metadata columns."""
        ...

    async def get_status_counts(
        self, project_root: str, tag: str | None = None,
    ) -> dict[str, int]:
        """Return ``{status: n}`` per-status task counts from one read; ``NULL`` counts as ``'unknown'``."""
        ...

    async def get_task_facts(
        self, ids: Sequence[str], project_root: str,
    ) -> dict[str, TaskFactsRow]:
        """Status, title, dependencies and done provenance of *ids*; see plans/live-task-facts-at-recall-prd.md C1."""
        ...

    async def find_tasks_by_landed_files(
        self, project_root: str, query: LandedFilesQuery,
    ) -> LandedFilesResult:
        """Tasks whose merges landed on *query*'s paths, ranked; see plans/fused-recall-relations-and-routes-prd.md C5."""
        ...

    async def unindexed_merged_completions(
        self, project_root: str,
    ) -> list[MergedCompletion]:
        """Merged done tasks whose completion's landing is not recorded; see plans/fused-recall-relations-and-routes-prd.md C5."""
        ...

    async def get_statuses(
        self,
        project_root: str,
        ids: list[str] | None = None,
        tag: str | None = None,
    ) -> dict[str, str]:
        """Return ``{id_str: status_str}`` for all tasks in *project_root*.

        Higher-level counterpart to ``get_statuses_raw`` — implementations may
        apply additional coercion (e.g. mapping ``NULL`` → ``'unknown'``).
        """
        ...

    async def get_statuses_fresh(
        self,
        project_root: str,
        *,
        ids: list[str] | None = None,
        tag: str | None = None,
    ) -> dict[str, str]:
        """Return a snapshot-fresh ``{id_str: status_str}`` census (task 2388).

        Unlike ``get_statuses``/``get_statuses_raw``, which may be served
        from a cached connection that can pin a stale WAL read-snapshot,
        this method must read state that is current as of the call — it is
        the authoritative-census read used by reconciliation's
        ``cross_verify_task_counts`` cross-check, and a stale result there
        can mask real drift instead of surfacing it.

        Raises ``task_backend_errors.py::StatusCensusUnavailable`` when the
        store is absent or unreadable, never answering an empty census.
        """
        ...

    async def list_tags(self, project_root: str) -> list[str]:
        """Return every distinct tag with at least one task in *project_root*.

        ``get_tasks``/``get_statuses`` default to a single tag
        (``DEFAULT_TAG``) when none is given — a caller that needs a
        cross-tag-complete view (e.g. ``BackfillManager.prune``, task 2603)
        must enumerate every tag first via this method, then call
        ``get_tasks(project_root, tag=t)`` per tag and aggregate.
        """
        ...

    # ── Mutations ──────────────────────────────────────────────────────

    async def record_landed_files(self, project_root: str, landing: Landing) -> int:
        """Record *landing* and its paths (a landing with no path is still recorded), returning the path rows new to the index; see plans/fused-recall-relations-and-routes-prd.md C5."""
        ...

    async def set_task_status(
        self,
        task_id: str,
        status: str,
        project_root: str,
        tag: str | None = None,
        *,
        actor: ActorClass,
        reopen_reason: str | None = None,
        claimant_run_id: str | None = None,
        heartbeat_at: str | None = None,
        pending_since_now: str | None = None,
    ) -> SetTaskStatusResult | StatusWriteNotPersistedResult:
        """Update ``status``, optionally stamping the claimant columns.

        ``actor`` (required) is the writer the backend's transition verdict
        judges, and ``reopen_reason`` is what lets a write leave a terminal
        status; a refused verdict raises
        ``fused_memory/backends/task_backend_errors.py::IllegalTransitionError``
        and writes nothing (task 9248).

        ``claimant_run_id``/``heartbeat_at`` (task 2182, PRD C4/D4) are
        optional keyword-only params. Implementations treat them as tri-state
        (a sentinel default leaves the column untouched); the protocol exposes
        them as ``None``-defaulted so callers may supply them and backends stay
        assignable to this shape.

        ``pending_since_now`` supplies the clock for the ``metadata.pending_since``
        stamp (task 3816); ``None`` means the backend reads its own clock. A
        string is used verbatim and must be shaped like
        ``fused_memory/backends/sqlite_task_backend.py::task_timestamp_now``,
        never a ``datetime.isoformat()`` string. It supplies only the clock:
        whether a stamp is owed is still the backend's transition table.

        Returns :class:`StatusWriteNotPersistedResult` instead of a fabricated
        success (task 2649) when a post-write read-back shows the status
        column did not actually take the requested value.
        """
        ...

    async def set_task_claimant(
        self,
        task_id: str,
        project_root: str,
        *,
        claimant_run_id: str | None = None,
        heartbeat_at: str | None = None,
        tag: str | None = None,
    ) -> dict:
        """Stamp/refresh/clear claimant_run_id/heartbeat_at without touching status.

        Dedicated status-untouching write path (task 2182, PRD C4/D4) — kept
        separate from ``set_task_status``, which owns the status-FSM gates.
        Tri-state per param: implementations treat a sentinel default as
        "leave untouched"; the protocol exposes ``None`` defaults so callers
        may supply them and backends stay assignable to this shape (mirrors
        ``set_task_status`` above).
        """
        ...

    async def add_task(
        self,
        project_root: str,
        prompt: str | None = None,
        title: str | None = None,
        description: str | None = None,
        details: str | None = None,
        dependencies: str | None = None,
        priority: str | None = None,
        metadata: str | None = None,
        tag: str | None = None,
        status: str = 'pending',
    ) -> AddTaskResult: ...

    async def update_task(
        self,
        task_id: str,
        project_root: str,
        prompt: str | None = None,
        metadata: str | dict[str, Any] | None = None,
        tag: str | None = None,
        *,
        metadata_mode: MetadataMode | None = None,
        text_mode: TextMode = 'replace',
        title: str | None = None,
        description: str | None = None,
        details: str | None = None,
        priority: str | None = None,
        status: str | None = None,
        dependencies: list[str] | None = None,
    ) -> UpdateTaskResult:
        """Update task metadata fields (title, description, details, priority, metadata, dependencies).

        Two independent write axes, checked once by
        ``shared.task_metadata_wire::write_modes`` (which raises
        ``WriteModeError``):

        **metadata_mode** — required when ``metadata`` is sent, refused when
        it is not:

        * ``'merge'`` — shallow last-write-wins: ``{**existing, **incoming}``.
          Omitted keys preserved; every supplied key overwrites wholesale.
        * ``'additive'`` — recursive list union+dedup, scalar/type-collision
          OLD-wins.  A merge nested too deeply to compute must be refused by
          raising (e.g. ``MetadataTooDeepError``), never resolved by a
          fallback that drops stored keys (task 6248).
        * ``'replace'`` — whole-blob overwrite.  Bypasses the corrupt-blob
          guard; the sanctioned repair path.  It is the ONLY mode that can
          retire a key.  It is usable on done/merged tasks provided the
          payload carries the stored ``metadata.done_provenance`` verbatim:
          adding, changing or dropping it is rejected with
          ``DoneProvenanceWriteAuthorityError`` (see the MUST below).

        **text_mode** — ``'replace'`` (default) or ``'append'``, applying to
        ``details``/``prompt`` only (``details`` wins when both are sent);
        ``'append'`` with neither is refused.

        **Implementations MUST reject ``text_mode='append'`` combined with a
        non-None ``title``, ``description`` or ``priority`` by raising**,
        naming the offending field(s) and ``text_mode`` in the message (e.g.
        ``AppendUnsupportedFieldError``, which keeps the
        ``TASKMASTER_TOOL_ERROR`` code).  Those three columns are
        REPLACE-ONLY; accepting the pair silently overwrote authored prose in
        four recorded live repros (task 4039).  Reject on the arguments alone,
        without consulting the stored row, before the mode check and the row
        lookup.  To EXTEND one of these fields, read it, concatenate locally
        and write the complete new value.  ``dependencies`` is also
        replace-only but is deliberately NOT covered.

        **Implementations MUST reject a call that supplies none of ``prompt``,
        ``metadata``, ``title``, ``description``, ``details``, ``priority`` or
        ``dependencies``** by raising (``NoFieldsToUpdateError``, which keeps the
        ``TASKMASTER_TOOL_ERROR`` code and names those parameters).  Such a call
        can only bump ``updated_at``, and reporting it as a success hid a dropped
        argument in esc-3147-7 and esc-3671-7 (a misnamed ``metadata`` was
        ignored and the reply still said ``updated: True``).  ``task_id``,
        ``project_root``, ``tag``, ``metadata_mode`` and ``text_mode`` do not count:
        they steer a write, they are not one.  The test is "is the argument
        ``None``", never "would a column change": ``dependencies=[]`` (clear the
        list) and ``metadata='{}'`` are real writes.  Refuse after the ``status``
        and write-mode refusals and before the row lookup.

        **Implementations MUST reject a non-None ``status`` by raising** (e.g.
        ``TaskmasterError('TASKMASTER_TOOL_ERROR', …)``).  ``set_task_status``
        is the only sanctioned status writer — it enforces the terminal-exit,
        phantom-done, and done-provenance gates.  Accepting ``status`` here
        would silently bypass all three.

        **Implementations MUST NOT let update_task add, change or remove
        ``metadata.done_provenance``** — ``set_task_status`` is its only
        sanctioned writer, for the same reason.  In every mode except
        ``'replace'``, reject a payload carrying the key unconditionally, before
        the row lookup (``DoneProvenanceWriteAuthorityError``).  Under
        ``'replace'``, compare against the STORED value read in the same
        transaction as the write: admit the payload only when the key's presence
        and JSON value match the stored row exactly, and refuse a payload
        carrying the key when the stored blob does not parse.

        **Implementations MUST reject a metadata payload that is not a JSON
        object** (unparseable text, or JSON that decodes to an array, null,
        string, number or boolean) in every ``metadata_mode``, by raising (e.g.
        ``MetadataNotAnObjectError``), before the row lookup.  Such a payload
        has no keys to merge; treating it as a last-write-wins replacement
        wiped the whole stored blob, ``done_provenance`` included (task 6130).

        The ``status`` param is kept in the signature as a **reject-trap**: it
        preserves the ``status=None`` passthrough that ``server/tools.py`` and
        ``task_interceptor.py`` forward via ``**kwargs``, and it makes the
        reject-only contract explicit for future backend authors.
        """
        ...

    async def apply_defect_events(
        self,
        task_id: str,
        project_root: str,
        events: Sequence[DeclareEvent | OutcomeEvent],
        *,
        tag: str | None = None,
    ) -> DefectWriteResult:
        """Fold *events* into the task's ``defects`` / ``defect_test_retirements``, all or nothing.

        The one post-creation writer of both defect keys: the rules are
        ``fused_memory/backends/defect_records.py``'s, and the read-fold-write
        runs in one write transaction. It takes none of the interceptor's
        locks and journals nothing; its caller supplies both, as
        ``TaskInterceptor.apply_defect_events`` does for the MCP tools.
        """
        ...

    async def drop_edges_with_metadata(
        self,
        project_root: str,
        drops: Sequence[EdgeDrop],
        *,
        tag: str | None = None,
    ) -> dict[int, list[int]]:
        """Drop each task's local edge to ``depends_on`` and merge its metadata, in one write unit.

        All or nothing: a refusal or a missing task anywhere in the batch
        writes nothing. Each payload passes ``update_task``'s metadata floors
        and merges in merge mode; a payload may not carry ``files``, the
        input of ``candidate_key``, and one carrying the retired
        ``files_to_modify`` is refused as retired
        (``shared.declared_files.FilesToModifyRetiredError``). An edge already
        absent is no error, as for ``remove_dependency``. Returns each dropped
        task's remaining local dependencies, ascending, an empty list when it
        has none. It takes none of the interceptor's locks and journals
        nothing; its caller supplies both, as
        ``fused_memory/middleware/followup_hold.py`` does under the project
        write lock.
        """
        ...

    async def remove_tasks(
        self,
        ids: list[str],
        project_root: str,
        tag: str | None = None,
    ) -> RemoveTaskResult: ...

    async def add_dependency(
        self,
        task_id: str,
        depends_on: str,
        project_root: str,
        tag: str | None = None,
    ) -> DependencyResult: ...

    async def remove_dependency(
        self,
        task_id: str,
        depends_on: str,
        project_root: str,
        tag: str | None = None,
    ) -> DependencyResult: ...

    async def get_dependency_edges(
        self, project_root: str, tag: str | None = None
    ) -> dict[int, list[int]]:
        """Return ``{task_id: [depends_on, ...]}`` — the dependency edge set alone.

        Lists are sorted ascending, and a task with no dependencies is ABSENT
        from the map rather than present with an empty list.
        """
        ...

    async def validate_dependencies(
        self, project_root: str, tag: str | None = None
    ) -> ValidateDependenciesResult: ...



class PrivilegedAuditWriter(Protocol):
    """Writers of status-owned and audit fields that ``update_task``'s floors refuse.

    Only :class:`fused_memory.middleware.task_interceptor.TaskInterceptor` may
    call them, which is why they stay off :class:`TaskBackendProtocol`.
    """

    async def set_status_and_stamp_audit(
        self,
        task_id: str,
        status: str,
        project_root: str,
        tag: str | None = None,
        *,
        audit_fields: dict,
        actor: ActorClass,
        reopen_reason: str | None = None,
        clear_keys: frozenset[str] = frozenset(),
        claimant_run_id: str | None = None,
        heartbeat_at: str | None = None,
        pending_since_now: str | None = None,
        row_patches: Sequence[RowPatch] = (),
    ) -> SetTaskStatusResult | StatusWriteNotPersistedResult:
        """See ``sqlite_task_backend.py::SqliteTaskBackend.set_status_and_stamp_audit``."""
        ...

    async def apply_row_patches(
        self,
        project_root: str,
        patches: Sequence[RowPatch],
        *,
        actor: ActorClass,
        tag: str | None = None,
    ) -> None:
        """See ``sqlite_task_backend.py::SqliteTaskBackend.apply_row_patches``."""
        ...

    async def stamp_audit_metadata(
        self,
        task_id: str,
        project_root: str,
        fields: dict,
        tag: str | None = None,
    ) -> dict:
        """See ``sqlite_task_backend.py::SqliteTaskBackend.stamp_audit_metadata``."""
        ...

    async def stamp_legacy_cancel_reason(
        self,
        task_id: str,
        project_root: str,
        *,
        stamped_by: str | None,
        stamped_at: datetime,
        tag: str | None = None,
    ) -> dict:
        """See ``sqlite_task_backend.py::SqliteTaskBackend.stamp_legacy_cancel_reason``."""
        ...

    async def rewrite_audit_trail(
        self,
        task_id: str,
        project_root: str,
        *,
        description: str | None,
        metadata: dict,
        tag: str | None = None,
    ) -> UpdateTaskResult:
        """See ``sqlite_task_backend.py::SqliteTaskBackend.rewrite_audit_trail``."""
        ...


class TaskStore(TaskBackendProtocol, PrivilegedAuditWriter, Protocol):
    """What ``TaskInterceptor`` holds: the public surface plus the privileged writers."""


__all__ = ['PrivilegedAuditWriter', 'TaskBackendProtocol', 'TaskStore']
