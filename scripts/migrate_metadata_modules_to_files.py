#!/usr/bin/env python3
"""Migrate live tasks: ``metadata.modules`` → ``metadata.files``.

Run this BEFORE landing the principled-files-rename code change. Idempotent —
safe to re-run, and the sanctioned way to run it is dry-run → live → dry-run,
with the final dry-run reporting zero pending actions.

Behaviour per task carrying ``metadata.modules``:

- If ``metadata.files`` is missing or empty: copy ``modules`` into ``files``
  SANITIZED THROUGH THE LOCK CHARTER (``shared.locking.strip_directory_locks``),
  then drop ``modules``. The sanitization is not optional politeness: the
  server rejects any ``metadata.files`` write carrying a directory-shaped entry
  (``_reject_directory_locks_in_update_metadata``), so a verbatim copy of a
  directory-shaped ``modules`` is a guaranteed write failure. Measured across
  the seven live corpora, ALL of the copy-branch tasks were all-directory.
- If the sanitized list is EMPTY — nothing in ``modules`` was file-level —
  ``files`` is deliberately left empty (an absent key stays absent, an existing
  ``[]`` stays ``[]``) and the outcome is reported as ``sanitized_empty``, not
  as a copy. Scope is deferred to the architect, which widens it at plan time.
  Reporting this as a copy would claim tasks got their scope back when nothing
  was written.
- If ``metadata.files`` is non-empty: keep ``files`` as authoritative, drop
  ``modules``.

``done``/``cancelled``/``deferred`` are skipped BY POLICY, not by necessity:
PRD decision 1 keeps ``modules`` on terminal tasks as the only in-record trace
of their original scope. (``update_task`` would in fact accept the write —
there is no status-based immutability gate in ``SqliteTaskBackend.update_task``
or the interceptor — so this really is a choice, and the pre-4528 comment
claiming terminal tasks were "immutable" was wrong about why.) Their residual
carriers are
COUNTED BY STATUS and reported, so "we deliberately left some behind" is a
checkable claim. The skip set is an EXACT MATCH: ``merge-deferred`` is a live,
processed status and is not a member.

A write the server REFUSES is reported as a failure and never as a migration.
Nothing server-side crosses the wire as an exception — a rejection arrives as
an ordinary reply — so replies are classified by
:func:`write_failure_reason`, failures are named on stderr, and a non-zero
failed total makes the process exit non-zero. A record whose ``modules`` or
``files`` is not a list, and one whose pre-existing ``files`` carries a
directory-shaped entry the gate would reject, are counted as failures too:
both are unmigratable, and both would otherwise be reported as ordinary
successes having written nothing or having been refused.

A project root whose ``get_tasks`` never produced a readable task list is
reported as ``read_failed`` and also exits non-zero — an unread root's zeros
are indistinguishable from a migrated root's. A transport failure on either
call is retried (:data:`CALL_RETRY_ATTEMPTS`); a server REJECTION is never
retried, because it never arrives as a transport failure.

Talks to the running fused-memory MCP server through
``shared.mcp_session.McpToolSession``, handshaking as ``migrate-metadata``.
Project roots are ``--project-root``, else ``DASHBOARD_KNOWN_PROJECT_ROOTS``
(comma-separated), else the main checkout
(``scripts/_task_db_scan.py::resolve_project_roots``).

Usage:
    python scripts/migrate_metadata_modules_to_files.py [--dry-run] \\
        [--server-url http://127.0.0.1:8002]
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any, NamedTuple, Protocol

# Bind `shared` to the SAME checkout as this script via a __file__-relative
# path, never a hardcoded absolute. An editable install puts the MAIN
# checkout's shared/src on sys.path for a bare `python3`, so without this a
# copy of this script running from a worktree would silently evaluate the lock
# charter using the main checkout's predicate. Same reasoning and same form as
# scripts/repair_wiped_metadata_files.py:80-86 (which imports this module's
# exact inverse, `directory_locks`, for the very same gate).
_SHARED_SRC = Path(__file__).resolve().parent.parent / "shared" / "src"
if str(_SHARED_SRC) not in sys.path:
    sys.path.insert(0, str(_SHARED_SRC))

# scripts/ is this script's own directory, so sys.path[0] when it runs.
from _task_db_scan import resolve_project_roots  # noqa: E402  # debt: task 6759

# WHY `shared.locking` AND NOT `orchestrator.module_charter.
# sanitize_files_for_persist`: `orchestrator` is not importable from this
# script's runtime context (measured — it is not a dependency of the `shared`
# project this script runs under, and a scripts/-rooted sys.path[0] gives no
# namespace-package fallback), and that function's ENTIRE body is
# `return strip_directory_locks(files)`. So this IS the charter predicate, one
# indirection lower — and it is the same module the server-side gate,
# `_reject_directory_locks_in_update_metadata`, calls `directory_locks` from.
# `directory_locks` itself is imported for the drop branch's pre-write check:
# that branch re-sends a task's PRE-EXISTING `files` verbatim, which the copy
# branch's sanitizer never sees, so the gate's own predicate is what decides
# whether that payload could ever be accepted.
from shared.locking import directory_locks, strip_directory_locks  # noqa: E402
from shared.mcp_envelope import write_failure_reason  # noqa: E402  # debt: task 6759
from shared.mcp_idempotency import maybe_inject_client_op_id  # noqa: E402  # debt: task 6759
from shared.mcp_session import (  # noqa: E402  # debt: task 6759
    McpCallError,
    McpFailureKind,
    McpToolSession,
)

DEFAULT_SERVER = 'http://127.0.0.1:8002'

#: clientInfo.name sent at handshake. LOAD-BEARING, not cosmetic:
#: fused_memory/server/tools.py `_resolve_identity` derives a write's agent_id
#: from it, and this migration's writes are already journalled under this name.
CLIENT_NAME = 'migrate-metadata'

#: Transport-level retry for the two tool calls this script makes. BOTH are
#: idempotent — the read is a read, and the write is a COMPLETE replace-mode
#: payload computed from the task's own metadata, so re-sending it can only
#: ever re-do the same thing. The live run of this migration lost four writes
#: to `httpx.ReadTimeout` under 437 back-to-back calls and needed a hand-driven
#: targeted retry pass afterwards; this absorbs that class without operator
#: intervention. ONLY a TRANSPORT failure (an ``McpCallError`` of kind
#: ``McpFailureKind.TRANSPORT``: a connection or timeout that never delivered
#: an answer) is retried, which is what keeps the retry safe: a server-side
#: REJECTION arrives as a reply (see :func:`write_failure_reason`) or as a
#: TOOL_ERROR / JSON_RPC_ERROR, so nothing retried here can be a guard firing,
#: and a guard can never be retried into submission.
CALL_RETRY_ATTEMPTS = 3
#: Seconds, multiplied by the attempt number for a linear backoff. Module-level
#: rather than a literal so a test can set it to 0 instead of sleeping.
CALL_RETRY_BACKOFF_S = 1.0
#: Seconds the session gives every call unless :func:`call_tool_with_retry` is given its own.
DEFAULT_CALL_TIMEOUT_S = 30.0


def _flatten_tasks(tasks_payload: Any) -> list[dict]:
    out: list[dict] = []

    def _walk(items: Any) -> None:
        if not isinstance(items, list):
            return
        for t in items:
            if isinstance(t, dict):
                out.append(t)
                _walk(t.get('subtasks') or [])

    if isinstance(tasks_payload, dict):
        _walk(tasks_payload.get('tasks'))
    return out


class ToolClient(Protocol):
    """The slice of ``shared.mcp_session.McpToolSession`` this script and its importers call."""

    async def call_tool(self, name: str, arguments: dict, *, timeout: float | None = None) -> dict: ...


async def call_tool_with_retry(
    session: ToolClient, name: str, arguments: dict, *, timeout: float | None = None,
) -> dict:
    """Call *name* over *session*, retrying only TRANSPORT failures. See :data:`CALL_RETRY_ATTEMPTS`.

    *timeout* bounds every attempt; ``None`` keeps the session's default.

    ONE ``client_op_id`` is minted before the first attempt, so every attempt
    of a mutating call carries the same key and the server can recognise a
    retry as a replay. The session mints a fresh key per call, so a caller
    retrying above it must supply its own; *arguments* itself is not touched.

    A rejection is never retried. The server answers it as a reply, which
    :func:`write_failure_reason` classifies, or as ``isError`` / a JSON-RPC
    error, which the session raises as a non-TRANSPORT ``McpCallError`` that is
    re-raised here at once. An HTTP status answer (HTTP_STATUS) is not retried
    either. So a guard cannot be retried into submission.

    Retries are announced on stderr rather than absorbed silently. A run that
    needed nine attempts to place 437 writes is a materially different run from
    one that needed 437, and the operator reading the evidence should be able
    to tell.
    """
    params = {'name': name, 'arguments': dict(arguments)}
    maybe_inject_client_op_id('tools/call', params)
    keyed = params['arguments']
    for attempt in range(1, CALL_RETRY_ATTEMPTS + 1):
        try:
            return await session.call_tool(name, keyed, timeout=timeout)
        except McpCallError as exc:
            if exc.kind is not McpFailureKind.TRANSPORT or attempt >= CALL_RETRY_ATTEMPTS:
                raise
            print(
                f'  [retry] {name} attempt {attempt}/{CALL_RETRY_ATTEMPTS} failed '
                f'with {type(exc).__name__}: {exc} — retrying',
                file=sys.stderr,
            )
            await asyncio.sleep(CALL_RETRY_BACKOFF_S * attempt)
    raise AssertionError('unreachable: the loop above either returns or re-raises')


class MigrationCounts(NamedTuple):
    """One project's migration outcome, split by what actually happened.

    A NamedTuple rather than the bare ``tuple[int, int, int]`` this replaced,
    matching the house style of the sibling script's ``ReplyVerdict`` /
    ``AuditCoverage``: the caller aggregates four fields whose ORDER is not
    self-evident, and a positional mix-up between ``copied`` and
    ``sanitized_empty`` would be silent and would land in the PR's table.

    ``copied`` and ``sanitized_empty`` are BOTH copy-branch outcomes and are
    deliberately not summed. ``copied`` means file-level entries survived the
    lock charter and were written; ``sanitized_empty`` means nothing survived,
    so ``files`` was left empty and the task's scope is deferred to the
    architect. Reporting the second as a copy would state that N tasks got
    their scope back when zero files were written — on the live corpora, all
    11 of them.
    """

    visited: int
    copied: int
    sanitized_empty: int
    dropped: int
    #: Tasks this run could NOT migrate: the server refused the write, the
    #: write never reached a verdict, or the record's own ``modules``/``files``
    #: is malformed and unmigratable. Counted apart from every success tally,
    #: never folded into one: a run whose writes were all rejected must not be
    #: able to report the same numbers as a clean one.
    failed: int
    #: Project roots whose ``get_tasks`` never produced a readable task list —
    #: 0 or 1 per root, summed across them. A ROOT-level tally rather than a
    #: task-level one, and deliberately not folded into ``failed``: an
    #: unreadable root yields ``visited=0 copied=0 dropped=0``, which is
    #: BYTE-IDENTICAL to a root that is genuinely fully migrated. This task's
    #: headline claim ("six of seven roots are at zero pending") is read off
    #: exactly that line, so "never read" has to be visible as its own thing.
    #: Precedent: the sibling script's ``FAILED_LIVE_READ`` /
    #: ``EXIT_LIVE_READ_FAILED`` (scripts/repair_wiped_metadata_files.py).
    read_failed: int
    #: ``{status: carriers}`` for tasks in a deliberate skip status that STILL
    #: carry ``metadata.modules``. Left untouched on purpose (PRD decision 1
    #: keeps ``modules`` on terminal tasks as the only in-record trace of their
    #: original scope) — but the number is what makes "we deliberately left
    #: some behind" a checkable claim rather than an assertion. Only statuses
    #: with at least one carrier appear.
    residual_by_status: dict[str, int]

    def merged_with(self, other: MigrationCounts) -> MigrationCounts:
        """Field-wise sum. Used to aggregate across project roots.

        Written out by NAME rather than as a positional ``zip`` so that adding
        a field whose merge is not integer addition cannot be silently folded
        into a wrong one.
        """
        residual = dict(self.residual_by_status)
        for status, count in other.residual_by_status.items():
            residual[status] = residual.get(status, 0) + count
        return MigrationCounts(
            visited=self.visited + other.visited,
            copied=self.copied + other.copied,
            sanitized_empty=self.sanitized_empty + other.sanitized_empty,
            dropped=self.dropped + other.dropped,
            failed=self.failed + other.failed,
            read_failed=self.read_failed + other.read_failed,
            residual_by_status=residual,
        )


def empty_counts() -> MigrationCounts:
    """A zeroed :class:`MigrationCounts`.

    A FACTORY, not a module-level constant: ``residual_by_status`` is a mutable
    dict, and one shared instance handed to every early return and to
    ``main_async``'s accumulator seed would let an unrelated caller's tally
    leak across project boundaries. ``merged_with`` already copies rather than
    mutates, but the constant would be one refactor away from being aliased
    into something that does not.
    """
    return MigrationCounts(
        visited=0, copied=0, sanitized_empty=0, dropped=0, failed=0,
        read_failed=0, residual_by_status={},
    )


def format_residuals(residual_by_status: dict[str, int]) -> str:
    """Render a residual tally for the operator, sorted by status.

    SORTED so two runs of the same corpus produce byte-comparable reports —
    the committed run evidence is diffed across the before/after passes, and an
    insertion-ordered dict repr would churn for no reason.
    """
    if not residual_by_status:
        return 'none'
    return ' '.join(f'{s}={n}' for s, n in sorted(residual_by_status.items()))

#: Printed action label per outcome. The two copy-branch outcomes get DISTINCT
#: labels so a per-task line is self-explaining without cross-referencing the
#: summary — `copy` alone cannot tell an operator whether anything was written.
ACTION_LABELS = {
    'copied': 'copy',
    'sanitized_empty': 'copy-sanitized-empty',
    'dropped': 'drop',
}


def malformed_shape_reason(modules: Any, raw_files: Any) -> str | None:
    """Return why a task's ``modules``/``files`` cannot be migrated, or ``None``.

    ``metadata`` IS FREE-FORM JSON AND MALFORMED SCALARS DO EXIST IN THESE
    CORPORA — this migration's own run hit reify 5050, whose
    ``metadata.milestone`` is the bool ``true`` where a mapping is required,
    and it is luck rather than design that the malformed key there was not this
    one.

    A bare-string ``modules`` is the dangerous shape, because every step
    downstream of it degrades QUIETLY instead of raising:
    ``strip_directory_locks`` iterates its argument, so ``'scripts/a.py'``
    explodes into single characters, none of which is a file path; the
    sanitised list comes back empty; the task is reported as the perfectly
    innocuous ``sanitized_empty``; and the replace-mode write drops the
    ``modules`` key outright. The scope is destroyed, the report is clean and
    ``failed`` is zero. A dict behaves identically (it iterates as keys).

    The house convention for this coercion is
    ``scripts/audit_wiped_metadata_files.py:_coerce_file_list``, which degrades
    a non-list to empty rather than raising. That is right for the AUDIT, which
    only reports; this script WRITES, so the same degradation would be the
    silent-destruction path above. Hence: name the record, refuse to write it.
    """
    if not isinstance(modules, list):
        return f'malformed modules ({type(modules).__name__}, expected a list)'
    if raw_files is not None and not isinstance(raw_files, list):
        return f'malformed files ({type(raw_files).__name__}, expected a list)'
    return None


async def _migrate_one_project(
    client: ToolClient, project_root: str, *, dry_run: bool,
) -> MigrationCounts:
    """Walk one project's tasks and migrate metadata. See :class:`MigrationCounts`."""
    # A ROOT THAT WAS NEVER READ MUST NOT LOOK LIKE A CLEAN ONE. Both failure
    # shapes are covered because both produce the same zeroed line otherwise:
    # the read RAISING (transport dead, or an answer the shared client cannot
    # read, `isError` included), and the read ANSWERING with something that
    # carries no task list — the same classifier the write path uses, for the
    # same reason (a `{}`, an error reply).
    # Without this, `_flatten_tasks` quietly returns [] and the root reports
    # `visited=0 ... failed=0`, byte-identical to a fully-migrated root — and
    # this task's headline claim is read off exactly that line.
    try:
        tasks_result = await call_tool_with_retry(
            client, 'get_tasks', {'project_root': project_root},
        )
    except Exception as exc:
        print(
            f'  [error] get_tasks failed for {project_root}: '
            f'{type(exc).__name__}: {exc}',
            file=sys.stderr,
        )
        return empty_counts()._replace(read_failed=1)
    unreadable = write_failure_reason(tasks_result)
    if unreadable is not None:
        print(
            f'  [error] get_tasks returned no readable task list for '
            f'{project_root}: {unreadable}',
            file=sys.stderr,
        )
        return empty_counts()._replace(read_failed=1)

    tasks = _flatten_tasks(tasks_result)
    # Terminal tasks are skipped BY POLICY (PRD decision 1: `modules` is their
    # only in-record trace of original scope), NOT because they are immutable.
    # The pre-4528 comment here claimed update_task could not write them; that
    # is false — there is no status-based immutability gate in
    # SqliteTaskBackend.update_task or the interceptor. Keeping the wrong
    # reason on a correct behaviour is how the next reader "fixes" the skip.
    # EXACT MATCH, never a prefix or substring test: `merge-deferred` contains
    # `deferred` and is deliberately NOT a member — it is a live, processed
    # status, and a `startswith`/`in`-the-string refactor would silently stop
    # migrating the whole class.
    skip_statuses = {'done', 'cancelled', 'deferred'}
    visited = 0
    outcomes = {'copied': 0, 'sanitized_empty': 0, 'dropped': 0}
    failed = 0
    residual_by_status: dict[str, int] = {}

    for task in tasks:
        status = str(task.get('status', ''))
        meta = task.get('metadata')
        if status in skip_statuses:
            # Count the carrier, then leave the task ENTIRELY alone. Counting
            # only actual carriers, not every skipped task: the number answers
            # "how many records still hold the retired key", and tallying the
            # rest would inflate it by the project's whole finished history.
            if isinstance(meta, dict) and meta.get('modules'):
                residual_by_status[status] = residual_by_status.get(status, 0) + 1
            continue
        visited += 1
        if not isinstance(meta, dict):
            continue
        modules = meta.get('modules')
        if not modules:
            continue
        task_id = str(task.get('id', ''))
        raw_files = meta.get('files')

        # SHAPE GUARD, above every branch: an unmigratable record is NAMED, not
        # silently emptied. See :func:`malformed_shape_reason` for why a
        # non-list degrades quietly all the way to a clean-looking report.
        # Checked above the dry-run fork so a dry-run surfaces it too — a
        # "zero pending actions" reading must not be blocked by a record the
        # operator was never told about.
        malformed = malformed_shape_reason(modules, raw_files)
        if malformed is not None:
            print(
                f'  [error][{project_root}] task={task_id} {malformed} '
                f'— NOT migrated',
                file=sys.stderr,
            )
            failed += 1
            continue
        files = raw_files or []

        # Build a full new metadata dict (None-deletion via merge doesn't
        # work — a merge/append=True keeps existing keys). We copy the existing
        # metadata, mutate, and write the COMPLETE result under the explicit
        # metadata_mode='replace' co-signal — a bare append=False is now
        # rejected by the task-2180 metadata-wipe guard in
        # _resolve_metadata_mode.
        # Strip done_provenance — update_task rejects metadata writes that
        # carry it (set_task_status is the only sanctioned writer); we
        # already skip done/cancelled, but be defensive about orphan stamps.
        new_meta = {
            k: v for k, v in meta.items()
            if k not in ('modules', 'done_provenance')
        }
        if not files:
            # SANITIZE, never copy verbatim. The server rejects any
            # metadata.files carrying a directory-shaped entry
            # (_reject_directory_locks_in_update_metadata), so a verbatim copy
            # of a directory-shaped `modules` is a guaranteed write failure.
            # When nothing survives the charter, leave new_meta ALONE: an
            # absent `files` stays absent and an existing `[]` stays `[]`, and
            # the task's scope is deferred to the architect at plan time.
            sanitized = strip_directory_locks(modules)
            if sanitized:
                new_meta['files'] = sanitized
            # THE OUTCOME IS THE SANITIZED RESULT, not `files`. Both branches
            # here have an empty `files`; only the post-charter list separates
            # a copy that gave the task scope from one that gave it none.
            outcome = 'copied' if sanitized else 'sanitized_empty'
        else:
            outcome = 'dropped'
        action = ACTION_LABELS[outcome]

        # The RESULT, computed once above the fork so the dry-run reports what
        # the live path would actually write rather than what it was handed.
        # `.get`, not `[...]`: the sanitize-to-empty case deliberately leaves
        # no `files` key at all.
        resulting_files = new_meta.get('files')

        # WOULD THE SERVER GATE EVEN ACCEPT THIS PAYLOAD? The copy branch is
        # sanitised by construction, but the DROP branch re-sends the task's
        # PRE-EXISTING `files` verbatim, and `metadata_mode='replace'` means
        # `_reject_directory_locks_in_update_metadata` inspects the whole
        # payload's files rather than the delta. So a task whose own `files`
        # already carries a directory-shaped entry can NEVER converge: every
        # pass re-sends it and is rejected, forever. Checked here with the
        # gate's own predicate, above the dry-run fork, so the dry-run shows it
        # too — otherwise the copy branch would be sanitised against a gate the
        # drop branch can still trip, and a "zero pending" claim could be
        # silently blocked by a task nobody named.
        blocked = directory_locks(resulting_files or [])
        if blocked:
            print(
                f'  [error][{project_root}] task={task_id} action={action} '
                f'metadata.files carries directory-shaped entries {blocked!r} '
                f'that the server gate would reject — NOT migrated',
                file=sys.stderr,
            )
            failed += 1
            continue

        if dry_run:
            print(
                f'  [dry-run][{project_root}] task={task_id} action={action} '
                f'modules={modules!r} files={resulting_files!r}'
            )
        else:
            try:
                reply = await call_tool_with_retry(client, 'update_task', {
                    'id': task_id,
                    'project_root': project_root,
                    'metadata': json.dumps(new_meta),
                    'metadata_mode': 'replace',
                })
            except Exception as exc:
                # THE EXCEPTION CLASS, not just its message. The live run of
                # this migration printed a bare `update_task raised:` for its
                # four transient failures (`httpx.ReadTimeout` stringifies to
                # ''), forcing a hand re-measurement to tell "retry it" from
                # "escalate it" apart. The shared session's message names the
                # transport class too.
                print(
                    f'  [error][{project_root}] task={task_id} update_task '
                    f'raised: {type(exc).__name__}: {exc}',
                    file=sys.stderr,
                )
                failed += 1
                continue
            reason = write_failure_reason(reply)
            if reason is not None:
                print(
                    f'  [error][{project_root}] task={task_id} action={action} '
                    f'update_task rejected: {reason}',
                    file=sys.stderr,
                )
                failed += 1
                continue
            print(
                f'  [{project_root}] task={task_id} action={action}',
            )

        outcomes[outcome] += 1

    return MigrationCounts(
        visited=visited, failed=failed, read_failed=0,
        residual_by_status=residual_by_status, **outcomes,
    )


async def main_async(args: argparse.Namespace) -> int:
    roots = resolve_project_roots(args.project_roots)

    print(f'Server:   {args.server_url}')
    print(f'Roots:    {roots}')
    print(f'Dry-run:  {args.dry_run}')
    print()

    totals = empty_counts()
    async with McpToolSession(args.server_url, client_name=CLIENT_NAME, timeout=DEFAULT_CALL_TIMEOUT_S) as client:
        for root in roots:
            print(f'Project: {root}')
            counts = await _migrate_one_project(client, root, dry_run=args.dry_run)
            totals = totals.merged_with(counts)
            # `copied_modules→files` and `dropped_modules_only` keep their
            # pre-4528 spellings so an operator diffing against an older run's
            # output can still line the columns up; `sanitized_empty` is the
            # only new one.
            print(
                f'  visited={counts.visited} '
                f'copied_modules→files={counts.copied} '
                f'sanitized_empty={counts.sanitized_empty} '
                f'dropped_modules_only={counts.dropped} '
                f'failed={counts.failed} '
                f'read_failed={counts.read_failed}'
            )
            print(
                f'  residual_carriers_in_skip_statuses: '
                f'{format_residuals(counts.residual_by_status)}'
            )
            print()

    print('---- summary ----')
    for k, v in totals._asdict().items():
        if k == 'residual_by_status':
            print(f'  residual_carriers_in_skip_statuses: {format_residuals(v)}')
        else:
            print(f'  {k}: {v}')
    # A partly-rejected run must not be mistakable for a clean one at the
    # shell — this return becomes the process exit status. `read_failed` is in
    # the condition for the same reason it is a field at all: a root that was
    # never read reports the same zeros as a fully-migrated one, so exiting 0
    # on it would let "every root is at zero pending" be recorded from a run
    # that read nothing.
    problems = []
    if totals.failed:
        problems.append(
            f'{totals.failed} task(s) were REJECTED by the server or are '
            f'unmigratable'
        )
    if totals.read_failed:
        problems.append(
            f'{totals.read_failed} project root(s) could not be READ — their '
            f'zeros mean "unknown", not "clean"'
        )
    if problems:
        print(
            f'  [FAILED] {"; ".join(problems)}; see the [error] lines above.',
            file=sys.stderr,
        )
        return 1
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true', help='Report changes without applying.')
    parser.add_argument(
        '--server-url', default=DEFAULT_SERVER,
        help=f'Fused-memory MCP server URL (default: {DEFAULT_SERVER})',
    )
    parser.add_argument(
        '--project-root', dest='project_roots', action='append',
        help='Project root to migrate. May be repeated. Falls back to '
        '$DASHBOARD_KNOWN_PROJECT_ROOTS or the main checkout.',
    )
    args = parser.parse_args()
    sys.exit(asyncio.run(main_async(args)))


if __name__ == '__main__':
    main()
