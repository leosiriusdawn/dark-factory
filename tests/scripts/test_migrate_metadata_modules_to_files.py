"""Tests for scripts/migrate_metadata_modules_to_files.py — the migration's
branch behaviour, its ``main_async`` surface over the shared MCP client, and
:func:`call_tool_with_retry`.

``_migrate_one_project`` is driven against :class:`_CannedProject` and
:class:`_UnreadableProject`, which replace ``call_tool`` outright: no socket,
no server. ``main_async`` and :func:`call_tool_with_retry` are driven over a
real-socket ``shared.testing_mcp_stub.StubMcpServer`` whose tool handler is
the same double's sync ``answer``, so the handshake, the write payloads and
the ``client_op_id`` are wire facts the stub observes, and nothing in the
script is patched by dotted path.

WHY ``clientInfo.name`` IS LOAD-BEARING, NOT COSMETIC. fused-memory's
``_resolve_identity`` (fused-memory/src/fused_memory/server/tools.py) derives a
write's ``agent_id`` from ``ctx.session.client_params.clientInfo.name``, and
this migration's writes are already journalled under ``migrate-metadata`` in
every project it has run against. The handshake itself is
``shared.mcp_session``'s, covered by shared/tests.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import threading
from collections.abc import Mapping
from typing import Any

# scripts/ is put on sys.path by tests/scripts/conftest.py at collection time,
# and — as of task 3456 — is ALSO listed in [tool.pyright] extraPaths in the
# root pyproject.toml, so this import resolves statically too and needs no
# ignore. Before 3456 this comment claimed scripts/
# was "deliberately absent" from that table; declaring the `scripts` module's
# type gate required the opposite. Same correction in
# tests/scripts/test_repair_wiped_metadata_files.py.
import migrate_metadata_modules_to_files as migrate_mod
import pytest
from migrate_metadata_modules_to_files import (
    _migrate_one_project,
    call_tool_with_retry,
    main_async,
)

# The repo root's conftest.py puts shared/src on sys.path for the whole suite,
# so this needs no bootstrap of its own. Imported to assert the WRITTEN list
# against the very predicate the server-side gate uses
# (``_reject_directory_locks_in_update_metadata`` calls ``directory_locks``),
# rather than against a literal transcribed into this file — a transcription
# would keep passing if the charter moved underneath it.
from shared.locking import directory_locks
from shared.mcp_session import (
    MCP_PROTOCOL_VERSION,
    McpCallError,
    McpFailureKind,
    McpToolSession,
)
from shared.testing_mcp_stub import StubAnswer, StubMcpServer

pytestmark = pytest.mark.medium


# ---------------------------------------------------------------------------
# The migration branch itself (task 4528).
# ---------------------------------------------------------------------------


class _CannedProject:
    """The fake task store behind :func:`_migrate_one_project`'s one collaborator.

    :meth:`answer` is the store's sync tool handler: ``StubMcpServer(tools=
    project.answer)`` serves it over a real socket for the ``main_async``
    tests, where a raise becomes an ``isError`` reply. :meth:`call_tool` is a
    thin async face over it for the direct ``_migrate_one_project`` tests,
    which need no socket.

    DELIBERATELY A LOCAL DOUBLE, not a conftest fixture. tests/scripts/
    conftest.py is loaded by ~30 unrelated modules in this directory, and a
    double that models ONE script's two tool calls has no business there.

    ``update_reply`` is a callable rather than a value so a test can vary the
    reply per task (task 4528 step 7 needs one task rejected and its neighbour
    accepted in the same pass). It defaults to a plain success dict.
    """

    def __init__(self, tasks: list[dict], *, update_reply: Any = None) -> None:
        self._tasks = tasks
        self.updates: list[dict] = []
        self._update_reply = update_reply or (lambda args: {'success': True})

    def answer(self, name: str, arguments: Mapping[str, Any]) -> Any:
        if name == 'get_tasks':
            return {'tasks': self._tasks}
        if name == 'update_task':
            self.updates.append(dict(arguments))
            return self._update_reply(arguments)
        raise AssertionError(f'unexpected tool call: {name}')

    async def call_tool(self, name: str, arguments: dict, *, timeout: float | None = None) -> Any:
        return self.answer(name, arguments)


def _run(client: Any, *, dry_run: bool = False, project_root: str = '/p') -> Any:
    """Drive one migration pass against *client*, in-process."""
    return asyncio.run(_migrate_one_project(client, project_root, dry_run=dry_run))


def _written(client: _CannedProject, task_id: str) -> dict:
    """Return the metadata dict the migration actually put on the wire for *task_id*.

    Reads it back through ``json.loads`` because the script serialises metadata
    into the ``metadata`` argument as a JSON STRING — asserting on the string
    would pin key order, which is not part of the contract.
    """
    for args in client.updates:
        if args.get('id') == task_id:
            return json.loads(args['metadata'])
    raise AssertionError(f'no update_task recorded for task {task_id}')


def _task(task_id: str, **meta: Any) -> dict:
    """A minimal in-progress task carrying *meta*."""
    return {'id': task_id, 'status': 'pending', 'metadata': dict(meta)}


def test_all_directory_modules_are_not_copied_into_files():
    """THE FIX. An all-directory ``modules`` must not be copied verbatim.

    This is the collision the task exists for.
    ``_reject_directory_locks_in_update_metadata``
    (fused-memory/src/fused_memory/middleware/task_interceptor.py) runs
    ``directory_locks(extract_files(metadata))`` BEFORE the write and rejects
    any ``metadata.files`` carrying a directory-shaped entry. The pre-fix copy
    branch wrote ``modules`` through untouched, so every one of the 11
    copy-branch tasks measured live — all 11 of them all-directory — would have
    been rejected.

    Both live shapes are covered: trailing-slash directories and extension-less
    directory names. The latter is the one a naive "does it end in /" predicate
    gets wrong.

    Asserting NO ``files`` KEY, not ``files == []``: the fix leaves ``new_meta``
    untouched when the sanitised list is empty, so a task whose ``files`` was
    absent stays absent. Writing an explicit ``[]`` would be a new, unasked-for
    write semantic on a task the migration has decided not to give scope to.
    """
    client = _CannedProject([
        _task('1', modules=['fused-memory/scripts/', 'fused-memory/tests/']),
        _task('2', modules=['crates/reify-core', 'crates/reify-ir']),
    ])

    _run(client)

    for task_id in ('1', '2'):
        meta = _written(client, task_id)
        assert 'files' not in meta, f'task {task_id} wrote {meta!r}'
        assert 'modules' not in meta


def test_an_already_empty_files_list_stays_empty_rather_than_being_filled():
    """The other half of "leaves files empty": a pre-existing ``[]`` survives as ``[]``.

    Same branch as above (``not files`` is true for both absent and ``[]``), but
    a different observable: the fix must not DELETE an existing key any more
    than it invents one. Pinned separately because a fix that unconditionally
    popped ``files`` when the sanitised list was empty would pass the test above
    and fail here.
    """
    client = _CannedProject([_task('3', modules=['orchestrator/tests/'], files=[])])

    _run(client)

    meta = _written(client, '3')
    assert meta['files'] == []
    assert 'modules' not in meta


def test_a_mixed_list_keeps_exactly_the_file_level_entries():
    """The surviving-copy case, and the #3248 behaviour a hand-rolled predicate loses.

    ``hooks/pre-commit`` carries no extension and IS a real file — it is in
    ``shared.locking.EXTENSIONLESS_FILENAMES``. A predicate hand-rolled here as
    "contains a dot in the last segment" would drop it, silently narrowing a
    task's scope. That is why the fix imports the charter rather than
    re-deriving it, and why this test uses a name from that frozenset.

    The final assertion runs the WRITTEN list back through ``directory_locks``,
    the exact predicate the server-side gate calls. It is the machine-checkable
    form of "this write would now be accepted", and it needs no literal.
    """
    client = _CannedProject([
        _task('4', modules=['orchestrator/tests/', 'scripts/x.py', 'hooks/pre-commit']),
    ])

    _run(client)

    meta = _written(client, '4')
    assert meta['files'] == ['scripts/x.py', 'hooks/pre-commit']
    assert 'modules' not in meta
    assert directory_locks(meta['files']) == []


def test_the_write_drops_done_provenance_and_preserves_every_other_key():
    """Only ``modules`` and ``done_provenance`` are removed; nothing else moves.

    ``metadata_mode='replace'`` means the dict this script builds IS the task's
    new metadata — anything it forgets to carry over is DESTROYED. So the
    preservation half is not incidental to the fix, it is the thing that makes a
    replace-mode write safe, and it is pinned here rather than assumed.

    ``done_provenance`` is the deliberate exception: ``update_task`` rejects a
    metadata write carrying it (``set_task_status`` is its only sanctioned
    writer), so an orphan stamp on a non-terminal task would make the whole
    write fail.
    """
    client = _CannedProject([
        _task(
            '5',
            modules=['crates/reify-eval'],
            done_provenance={'kind': 'merge', 'sha': 'deadbeef'},
            priority='high',
            milestone='2026-09-01',
            x_note='keep me',
        ),
    ])

    _run(client)

    assert _written(client, '5') == {
        'priority': 'high',
        'milestone': '2026-09-01',
        'x_note': 'keep me',
    }


def _main_args(server_url: str, *, dry_run: bool = False, project_roots: list[str] | None = None) -> argparse.Namespace:
    return argparse.Namespace(server_url=server_url, dry_run=dry_run, project_roots=project_roots)


def _run_main(client: Any, *, dry_run: bool = False) -> int:
    """Drive the REAL ``main_async`` end to end against *client*, one project root.

    *client*'s ``answer`` is served by a real-socket StubMcpServer, so the
    script builds its own MCP session and nothing is patched. Driving
    ``main_async`` rather than re-deriving its arithmetic here is the point:
    the per-project line and the ``---- summary ----`` totals are the
    operator-facing surface, and a test that recomputed them from the returned
    counts could not see them go wrong.
    """
    with StubMcpServer(stateful=False, tools=client.answer) as server:
        return asyncio.run(main_async(_main_args(server.url, dry_run=dry_run, project_roots=['/p'])))


def _initializes(server: StubMcpServer) -> list[dict]:
    return [r.body for r in server.requests if isinstance(r.body, dict) and r.body.get('method') == 'initialize']


def test_main_handshakes_once_with_the_shared_protocol_under_its_own_name():
    """The migration's writes stay filed under ``migrate-metadata``.

    The protocol version is the shared client's: no hand-written
    ``protocolVersion`` survives in this script.
    """
    project = _CannedProject([_task('ok', modules=['scripts/a.py'])])

    with StubMcpServer(stateful=False, tools=project.answer) as server:
        rc = asyncio.run(main_async(_main_args(server.url, project_roots=['/p'])))
        initializes = _initializes(server)

    assert rc == 0
    assert len(initializes) == 1
    assert initializes[0]['params']['protocolVersion'] == MCP_PROTOCOL_VERSION
    assert initializes[0]['params']['clientInfo']['name'] == 'migrate-metadata'
    assert _written(project, 'ok')['files'] == ['scripts/a.py']


def test_an_is_error_write_is_counted_failed_named_and_exits_nonzero(capsys):
    """B9 for this script: a write the server answers with ``isError`` is a failure.

    The handler raises, which the stub answers as an ``isError`` envelope with
    no ``error`` key inside the payload; the shared client raises it as a
    TOOL_ERROR, so it can never reach a success tally.
    """

    def refuse(args: Mapping[str, Any]) -> dict:
        raise ValueError('argument validation failed')

    rc = _run_main(_CannedProject([_task('r1', modules=['scripts/a.py'])], update_reply=refuse))

    assert rc != 0
    out = capsys.readouterr()
    assert 'failed: 1' in out.out.split('---- summary ----')[1]
    assert 'copied: 0' in out.out.split('---- summary ----')[1]
    assert 'r1' in out.err


def test_without_project_roots_the_known_project_roots_are_read(monkeypatch):
    """``DASHBOARD_KNOWN_PROJECT_ROOTS`` names the roots, entries stripped, in order."""
    monkeypatch.setenv('DASHBOARD_KNOWN_PROJECT_ROOTS', 'a, b')
    project = _CannedProject([])

    with StubMcpServer(stateful=False, tools=project.answer) as server:
        rc = asyncio.run(main_async(_main_args(server.url)))
        read = [args['project_root'] for args in server.tool_call_arguments('get_tasks')]

    assert rc == 0
    assert read == ['a', 'b']


def _one_of_each() -> _CannedProject:
    """A canned project holding exactly one task per outcome, plus one no-op.

    Shared by the accounting tests so the expected counter tuple is read against
    a single, legible population rather than a per-test ad-hoc one.
    """
    return _CannedProject([
        _task('copy-file', modules=['scripts/a.py']),
        _task('copy-dirs', modules=['orchestrator/tests/']),
        _task('drop', modules=['crates/reify-core'], files=['src/b.py']),
        _task('untouched', priority='low'),
    ])


def test_a_sanitize_to_nothing_is_counted_apart_from_a_real_copy():
    """THE HONEST-ACCOUNTING FIX: three outcomes, not two.

    Before this, both copy-branch outcomes fell through the same
    ``if action == 'copy'`` tail, so an all-directory task that copied NOTHING
    was reported as a copy. On the live corpora that is 11 of 11 — the PR's
    before/after table would have claimed "copied: 11" describing zero copied
    files, which is precisely the number a reader would use to decide the
    migration had given those tasks their scope back.

    ``dropped`` and ``visited`` are asserted in the same tuple so a fix that
    invented ``sanitized_empty`` by cannibalising one of them goes red.
    """
    counts = _run(_one_of_each())

    assert (counts.visited, counts.copied, counts.sanitized_empty, counts.dropped) == (
        4, 1, 1, 1,
    )


def test_the_outcome_is_decided_by_the_sanitized_result_not_by_files_alone():
    """A mixed list that KEEPS something is a real copy; one that keeps nothing is not.

    The distinguishing input is identical on the ``files`` axis — both tasks
    have no ``files`` — so an implementation that still branches on ``files``
    alone cannot separate them. Only the post-charter result can, which is what
    this pins.
    """
    counts = _run(_CannedProject([
        _task('survives', modules=['orchestrator/tests/', 'hooks/pre-commit']),
        _task('vanishes', modules=['orchestrator/tests/', 'crates/reify-ir']),
    ]))

    assert (counts.copied, counts.sanitized_empty) == (1, 1)


def test_the_per_project_line_and_the_summary_both_name_sanitized_empty(capsys):
    """The count has to reach the OPERATOR, not just the return value.

    The PR's before/after table is transcribed from this stdout, and the run
    evidence committed alongside it quotes the summary verbatim. A
    ``sanitized_empty`` that exists only on the result object would leave that
    table reporting two numbers for three outcomes.

    Both surfaces are asserted because they are separate call sites in
    ``main_async`` — the per-root line and the aggregate — and a fix that
    updated one and not the other is exactly the plausible half-done change.
    """
    _run_main(_one_of_each())

    out = capsys.readouterr().out
    per_project, summary = out.split('---- summary ----')
    assert 'sanitized_empty' in per_project
    assert 'sanitized_empty: 1' in summary
    # VALUES, not bare key names. `'copied' in summary` was near-tautological:
    # `copied` is a substring of the `copied_modules→files` label and of the
    # summary key itself, so it held whatever the counts were — including the
    # pre-fix arithmetic this test exists to reject.
    assert 'copied: 1' in summary and 'dropped: 1' in summary


def _terminal(task_id: str, status: str, **meta: Any) -> dict:
    """A task in one of the migration's deliberate skip statuses."""
    return {'id': task_id, 'status': status, 'metadata': dict(meta)}


def test_residual_carriers_in_skip_statuses_are_tallied_by_status():
    """The skipped tasks are LEFT ALONE but COUNTED, per status.

    PRD decision 1 keeps ``modules`` on terminal tasks deliberately — it is the
    only in-record trace of a finished task's original scope, and
    ``update_task`` will not write them anyway. But "we deliberately left some
    behind" is only a defensible claim if the number is stated, which is what
    the task requires in the PR and what the user-observable signal is judged
    on: remaining carriers must be provably confined to these statuses.

    Two things pinned at once, and both matter: the tally is BY STATUS (a
    single scalar could not distinguish 400 done carriers from 400 cancelled
    ones), and no ``update_task`` is recorded for any of them.
    """
    client = _CannedProject([
        _terminal('d1', 'done', modules=['a/b.py']),
        _terminal('d2', 'done', modules=['c/']),
        _terminal('c1', 'cancelled', modules=['e/f.py']),
        _terminal('f1', 'deferred', modules=['g/']),
    ])

    counts = _run(client)

    assert counts.residual_by_status == {'done': 2, 'cancelled': 1, 'deferred': 1}
    assert client.updates == []


def test_the_residual_tally_counts_carriers_not_every_skipped_task():
    """A skipped task with no ``modules`` is not a residual carrier.

    The number in the PR answers "how many records still carry the retired
    key", so counting every terminal task would inflate it by the entire
    history of the project — on dark-factory that is the difference between a
    handful and several hundred. A status with no carriers at all must be
    ABSENT rather than present-and-zero, so the printed report names only
    statuses that actually hold something.
    """
    client = _CannedProject([
        _terminal('d1', 'done', modules=['a/b.py']),
        _terminal('d2', 'done', priority='high'),
        _terminal('d3', 'done'),
        _terminal('c1', 'cancelled', files=['x/y.py']),
    ])

    counts = _run(client)

    assert counts.residual_by_status == {'done': 1}


def test_merge_deferred_is_processed_and_never_skipped():
    """``merge-deferred`` is NOT a skip status. Pin the exact-match semantics.

    ``deferred`` IS skipped and ``merge-deferred`` contains it as a substring,
    so a refactor of ``in skip_statuses`` to a ``startswith``/substring test —
    or to a "does the status mention deferred" heuristic — would silently stop
    migrating a whole live status class, with no test failing and no operator
    output changing except a number nobody has a baseline for. PRD open
    question 1 states merge-deferred IS processed.

    Asserted on the WRITE, not merely on ``visited``: being counted as visited
    is not the same as being migrated.
    """
    client = _CannedProject([_task('m1', modules=['scripts/a.py'])])
    client._tasks[0]['status'] = 'merge-deferred'

    counts = _run(client)

    assert _written(client, 'm1')['files'] == ['scripts/a.py']
    assert counts.visited == 1
    assert counts.residual_by_status == {}


def test_the_residual_counts_reach_the_per_project_line_and_the_summary(capsys):
    """The by-status numbers have to be READ OFF the run, not reconstructed later.

    The run evidence committed with this migration records residual carriers
    per project and in aggregate; both come from this stdout. Ordering is
    pinned as sorted-by-status so two runs of the same corpus produce
    byte-comparable reports — an unordered dict repr would make the evidence
    file churn for no reason and defeat a diff.
    """
    _run_main(_CannedProject([
        _terminal('d1', 'done', modules=['a/b.py']),
        _terminal('d2', 'done', modules=['c/']),
        _terminal('c1', 'cancelled', modules=['e/f.py']),
        _task('p1', modules=['scripts/a.py']),
    ]))

    out = capsys.readouterr().out
    per_project, summary = out.split('---- summary ----')
    assert 'cancelled=1' in per_project and 'done=2' in per_project
    assert per_project.index('cancelled=1') < per_project.index('done=2')
    assert 'cancelled=1' in summary and 'done=2' in summary


# Tool replies that are not a successful write. A fused-memory tool rejection
# comes back as an ORDINARY reply (`@mcp_tool_errors` converts every exception
# into one), so these reach the classifier rather than raising, and
# `shared.mcp_envelope.write_failure_reason` must refuse each.
REJECTION_REPLIES = [
    # A lock_charter_error, the gate this whole migration collides with: an
    # `error` marker and no `success` key at all.
    {'error': 'metadata.files carries directory locks', 'task_id': '9'},
    {'success': False, 'error': 'status_via_update_task', 'error_type': 'GuardError'},
    {},
    'not a dict at all',
]

#: Answers the shared client RAISES rather than returns: an ``isError``
#: envelope (FastMCP-level failures that never enter an
#: ``@mcp_tool_errors``-decorated body, such as argument validation) and a
#: reply that carries no readable payload. They are counted as failures by the
#: write's except arm, never by the classifier.
CLIENT_REFUSALS = [
    McpCallError(McpFailureKind.TOOL_ERROR, 'MCP tool update_task reply refused (IS_ERROR): boom'),
    McpCallError(McpFailureKind.REPLY_SHAPE, 'MCP tool update_task reply is not a dict: []'),
]


def _reply_ids() -> list[str]:
    return ['lock_charter_error', 'success_false', 'empty_dict', 'non_dict']


def test_a_rejected_write_is_counted_as_a_failure_not_as_a_migration():
    """THE SILENT-SUCCESS BUG. Today all four of these print as successes.

    A migration whose entire subject is a collision with a server-side write
    gate MUST be able to see that gate fire. If it cannot, the numbers in the
    PR and in the committed run evidence are unverifiable — a run in which
    every single write was rejected produces output identical to a clean one.

    The rejected task is asserted absent from EVERY success tally, not merely
    present in ``failed``: double-counting it would keep the copied/dropped
    figures wrong in exactly the direction that hides the problem.
    """
    for reply, name in zip(REJECTION_REPLIES, _reply_ids(), strict=True):
        client = _CannedProject(
            [_task('r1', modules=['scripts/a.py'])],
            update_reply=lambda args, _r=reply: _r,
        )

        counts = _run(client)

        assert counts.failed == 1, name
        assert (counts.copied, counts.sanitized_empty, counts.dropped) == (0, 0, 0), name


def test_a_write_the_client_refuses_is_counted_as_a_failure_and_tried_once():
    """An ``isError`` or unreadable answer raises; it is a failure, never retried."""
    for refusal in CLIENT_REFUSALS:
        def refuse(args: Mapping[str, Any], _e: McpCallError = refusal) -> dict:
            raise _e

        client = _CannedProject([_task('r1', modules=['scripts/a.py'])], update_reply=refuse)

        counts = _run(client)

        assert counts.failed == 1, refusal.kind
        assert (counts.copied, counts.sanitized_empty, counts.dropped) == (0, 0, 0), refusal.kind
        assert len(client.updates) == 1, refusal.kind


def test_a_rejected_write_is_named_on_stderr(capsys):
    """An operator has to be told WHICH task, and why, not just a total.

    ``error_type`` is included when present because it is the machine-readable
    half of the reply and is what an operator greps for.
    """
    client = _CannedProject(
        [_task('r1', modules=['scripts/a.py'])],
        update_reply=lambda args: {
            'success': False, 'error': 'nope', 'error_type': 'GuardError',
        },
    )

    _run(client)

    err = capsys.readouterr().err
    assert 'r1' in err
    assert 'GuardError' in err


def test_a_rejection_does_not_abort_the_remaining_tasks():
    """One rejected task must not cost the rest of the corpus its migration.

    A partial run is the realistic failure — a single task tripping a guard the
    others do not — and stopping there would leave the corpus half-migrated
    with no record of where it stopped.
    """
    client = _CannedProject(
        [
            _task('bad', modules=['scripts/a.py']),
            _task('good', modules=['scripts/b.py']),
        ],
        update_reply=lambda args: (
            {'error': 'rejected'} if args['id'] == 'bad' else {'success': True}
        ),
    )

    counts = _run(client)

    assert (counts.failed, counts.copied) == (1, 1)
    assert _written(client, 'good')['files'] == ['scripts/b.py']


def test_a_success_shaped_reply_with_no_success_key_still_counts():
    """THE POSITIVE CONTROL: the classifier must not reject every real success.

    ``update_task`` answers with the updated task record, which carries an
    ``id`` and no ``success`` key at all. A classifier demanding an explicit
    ``success: True`` would report a completely clean run as a total failure —
    the opposite over-correction, and just as unusable.
    """
    client = _CannedProject(
        [_task('ok', modules=['scripts/a.py'])],
        update_reply=lambda args: {'id': 'ok', 'status': 'pending'},
    )

    counts = _run(client)

    assert (counts.failed, counts.copied) == (0, 1)


def test_a_nonzero_failed_total_makes_the_process_exit_nonzero(capsys):
    """A partly-rejected run must not be mistakable for a clean one at the shell.

    ``main_async``'s return value becomes the process exit status. A migration
    that prints failures and still exits 0 will be recorded as a green run by
    anything driving it non-interactively — including the operator who reads
    only the last line.
    """
    rejected = _CannedProject(
        [_task('r1', modules=['scripts/a.py'])],
        update_reply=lambda args: {'error': 'rejected'},
    )
    assert _run_main(rejected) != 0
    assert 'failed: 1' in capsys.readouterr().out.split('---- summary ----')[1]

    clean = _CannedProject([_task('ok', modules=['scripts/a.py'])])
    assert _run_main(clean) == 0


#: One canned task per outcome, with the ACTION LABEL and RESULTING FILES the
#: live path is contracted to produce. The parity and idempotence tests both
#: walk this, so the three outcomes cannot be covered unevenly.
OUTCOME_CASES = [
    ('copy-file', {'modules': ['scripts/a.py']}, 'copy', ['scripts/a.py']),
    ('copy-dirs', {'modules': ['orchestrator/tests/']}, 'copy-sanitized-empty', None),
    (
        'drop',
        {'modules': ['crates/reify-core'], 'files': ['src/b.py']},
        'drop',
        ['src/b.py'],
    ),
]


def test_the_dry_run_reports_what_the_live_path_would_actually_write(capsys):
    """PARITY. Dry-run output IS the observable signal — it must not lie.

    The pre-4528 dry-run line printed ``modules=... files=...``: the INPUT,
    never the result. On the live corpora every copy-branch task is
    all-directory, so an operator reading that output would have seen 11 lines
    saying ``action=copy modules=['crates/reify-core', ...]`` and concluded
    those directories were about to be written into ``files`` — when in fact
    the write would have been rejected outright, and post-fix writes nothing at
    all.

    The label and the resulting files are compared against WHAT THE LIVE PASS
    ACTUALLY DID, not against literals restated here, so the two paths cannot
    drift apart while both still matching this test.
    """
    for task_id, meta, expected_label, expected_files in OUTCOME_CASES:
        dry = _CannedProject([{'id': task_id, 'status': 'pending', 'metadata': dict(meta)}])
        live = _CannedProject([{'id': task_id, 'status': 'pending', 'metadata': dict(meta)}])

        _run(dry, dry_run=True)
        dry_out = capsys.readouterr().out
        _run(live)
        capsys.readouterr()

        # The dry-run made no writes at all.
        assert dry.updates == [], task_id
        # ...and reported the live path's label and result.
        assert f'action={expected_label}' in dry_out, (task_id, dry_out)
        written = _written(live, task_id).get('files')
        assert written == expected_files, task_id
        assert f'files={written!r}' in dry_out, (task_id, dry_out)


def test_the_dry_run_counts_what_the_live_run_counts():
    """The same parity on the COUNTERS, which is what the summary reports.

    A dry-run whose per-task lines were honest but whose totals still lumped
    the two copy outcomes together would put the wrong before/after table in
    the PR — and the before table can only ever come from a dry run.
    """
    tasks = [
        {'id': tid, 'status': 'pending', 'metadata': dict(meta)}
        for tid, meta, _label, _files in OUTCOME_CASES
    ]

    dry = _run(_CannedProject(list(tasks)), dry_run=True)
    live = _run(_CannedProject(list(tasks)))

    assert dry == live
    assert (dry.copied, dry.sanitized_empty, dry.dropped) == (1, 1, 1)


def test_a_second_pass_over_the_migrated_metadata_is_a_no_op():
    """IDEMPOTENCE, measured against what the FIRST pass really wrote.

    The script's docstring has claimed "idempotent — safe to re-run" since it
    was written, and the run this task performs is a three-phase
    dry-run/live/dry-run whose final phase must report zero pending actions
    everywhere. That assertion is only meaningful if a second pass over the
    first pass's OWN OUTPUT is a no-op, which is what this feeds back — rather
    than a hand-written "already migrated" shape that could differ from
    reality.

    The sanitize-to-empty case is the one worth the care: that task ends with
    neither ``modules`` nor ``files``, so a re-run must not decide the empty
    ``files`` means it has scope to restore.
    """
    first = _CannedProject([
        {'id': tid, 'status': 'pending', 'metadata': dict(meta)}
        for tid, meta, _label, _files in OUTCOME_CASES
    ])
    _run(first)

    migrated = [
        {'id': args['id'], 'status': 'pending', 'metadata': json.loads(args['metadata'])}
        for args in first.updates
    ]
    assert len(migrated) == len(OUTCOME_CASES)

    second_client = _CannedProject(migrated)
    second = _run(second_client)

    assert second_client.updates == []
    assert (second.copied, second.sanitized_empty, second.dropped, second.failed) == (
        0, 0, 0, 0,
    )
    assert second.visited == len(OUTCOME_CASES)


# ---------------------------------------------------------------------------
# Amendment pass: shapes the migration must refuse rather than silently absorb.
# ---------------------------------------------------------------------------


def test_a_non_list_modules_is_named_as_a_failure_and_never_written():
    """A bare-string ``modules`` must NOT be quietly emptied into a clean report.

    THIS IS THE SILENT-DESTRUCTION SHAPE. ``metadata`` is free-form JSON and
    malformed scalars demonstrably exist in these corpora — this migration's
    own run hit reify 5050, whose ``metadata.milestone`` is the bool ``true``
    where a mapping is required. Nothing makes ``modules`` immune.

    Every step downstream degrades quietly rather than raising:
    ``strip_directory_locks`` iterates its argument, so ``'scripts/a.py'``
    explodes into single characters; none is a file path; the sanitised list is
    empty; the outcome reads as the perfectly innocuous ``sanitized_empty``;
    and the ``metadata_mode='replace'`` write drops the ``modules`` key
    outright. Scope destroyed, report clean, ``failed`` zero.

    Asserting NO WRITE AT ALL, not merely the counter: the report being right
    is worth little if the record was already emptied on the way to it.
    """
    for value, name in [
        ('scripts/a.py', 'bare string'),
        ({'scripts/a.py': True}, 'dict'),
        (7, 'int'),
    ]:
        client = _CannedProject([_task('m1', modules=value)])

        counts = _run(client)

        assert client.updates == [], name
        assert counts.failed == 1, name
        assert (counts.copied, counts.sanitized_empty, counts.dropped) == (0, 0, 0), name


def test_a_non_list_files_is_refused_for_the_same_reason():
    """The other free-form key on the same write. Same degradation, same refusal.

    ``files`` reaches the payload verbatim on the drop branch, so a malformed
    one would be re-sent as-is under replace mode — and a truthy non-list would
    also be walked character-by-character by the directory-lock pre-check.
    """
    client = _CannedProject([_task('f1', modules=['scripts/a.py'], files='src/b.py')])

    counts = _run(client)

    assert client.updates == []
    assert counts.failed == 1


def test_the_malformed_record_is_named_on_stderr_with_its_type(capsys):
    """An operator has to be told WHICH record and WHAT shape, not just a total.

    The type name is what turns the line into an actionable one: a ``str``
    ``modules`` is a mis-serialised list and a ``dict`` is something else
    entirely, and the repair differs.
    """
    _run(_CannedProject([_task('m1', modules='scripts/a.py')]))

    err = capsys.readouterr().err
    assert 'm1' in err
    assert 'malformed modules' in err
    assert 'str' in err


def test_a_malformed_record_is_reported_by_the_dry_run_too(capsys):
    """The dry-run must surface it, because the dry-run is what the claim is read off.

    The migration's user-observable signal is "the final dry-run reports zero
    pending actions". A record the live path would refuse, but the dry-run
    passed over in silence, would let that claim be made over a corpus still
    holding an unmigratable task.
    """
    counts = _run(_CannedProject([_task('m1', modules='scripts/a.py')]), dry_run=True)

    assert counts.failed == 1
    assert 'malformed modules' in capsys.readouterr().err


def test_a_drop_branch_task_whose_files_carry_directory_locks_cannot_converge(capsys):
    """The gate the COPY branch was sanitised against, tripped by the DROP branch.

    The drop branch re-sends the task's pre-existing ``files`` verbatim, and
    ``metadata_mode='replace'`` means ``_reject_directory_locks_in_update_metadata``
    inspects the whole payload's ``files`` rather than the delta. So a task
    whose own ``files`` already holds a directory-shaped entry is rejected on
    every pass, forever: it can never converge, and a run reporting it as a
    ``dropped`` success would keep claiming progress it never made.

    Reported as a NAMED FAILURE rather than sanitised: unlike the copy branch —
    where ``files`` is empty and there is nothing to lose — sanitising here
    would silently narrow a scope the record actually carries. The migration's
    job is to move ``modules``, not to edit anyone's ``files``.
    """
    client = _CannedProject([
        _task('d1', modules=['crates/reify-core'], files=['orchestrator/tests/']),
    ])

    counts = _run(client)

    assert client.updates == []
    assert (counts.failed, counts.dropped) == (1, 0)
    err = capsys.readouterr().err
    assert 'd1' in err
    assert 'orchestrator/tests/' in err


def test_the_undroppable_task_is_surfaced_by_the_dry_run_as_well(capsys):
    """Same reasoning as the malformed record: the dry-run is the evidence surface."""
    counts = _run(
        _CannedProject([
            _task('d1', modules=['crates/reify-core'], files=['orchestrator/tests/']),
        ]),
        dry_run=True,
    )

    assert counts.failed == 1
    assert 'directory-shaped' in capsys.readouterr().err


def test_a_file_level_files_list_still_drops_cleanly():
    """THE POSITIVE CONTROL for the pre-check: an ordinary drop is untouched by it.

    A gate-conformance check that also rejected conformant payloads would turn
    the entire drop branch — 426 of the 437 live pending actions — into
    failures.
    """
    client = _CannedProject([_task('d2', modules=['crates/reify-core'], files=['src/b.py'])])

    counts = _run(client)

    assert _written(client, 'd2')['files'] == ['src/b.py']
    assert (counts.failed, counts.dropped) == (0, 1)


def test_a_files_list_with_no_path_entries_declares_nothing():
    """A list holding no non-blank str declares no files (``shared.declared_files``, C4).

    So the task takes the copy branch and gets its scope from ``modules``,
    rather than the drop branch re-sending ``[7, '']`` verbatim as if it were
    a declaration.
    """
    client = _CannedProject([_task('f2', modules=['scripts/a.py'], files=[7, ''])])

    counts = _run(client)

    meta = _written(client, 'f2')
    assert meta['files'] == ['scripts/a.py']
    assert 'modules' not in meta
    assert counts.copied == 1


# ---------------------------------------------------------------------------
# Amendment pass: a root that was never read is not a clean root.
# ---------------------------------------------------------------------------


class _UnreadableProject:
    """A root whose ``get_tasks`` never yields a task list.

    Two failure modes, one double: the call RAISES, or it ANSWERS with
    something carrying no positive signal. They are covered together because
    they produce the IDENTICAL zeroed per-root line, which is the whole bug.

    ``update_task`` is asserted-unreachable rather than stubbed: a root whose
    tasks could not be read must never reach the write path at all.
    """

    def __init__(self, *, raises: Exception | None = None, reply: Any = None) -> None:
        self._raises = raises
        self._reply = reply
        self.updates: list[dict] = []

    def answer(self, name: str, arguments: Mapping[str, Any]) -> Any:
        if name != 'get_tasks':
            raise AssertionError(f'unreadable root must not reach {name}')
        if self._raises is not None:
            raise self._raises
        return self._reply

    async def call_tool(self, name: str, arguments: dict, *, timeout: float | None = None) -> Any:
        return self.answer(name, arguments)


def test_a_root_whose_read_raises_is_counted_as_read_failed(capsys):
    """``visited=0 failed=0`` must not be the report for a root nobody could read.

    This is the same silent-success class the write path already closed, left
    open on the read path. The task's headline claim — "six of seven roots are
    at zero pending" — is transcribed from exactly this per-root line, so a
    root the script never managed to read is otherwise indistinguishable from a
    root that is genuinely finished.

    A TOOL_ERROR rather than a TRANSPORT failure so the retry ladder does not
    fire: the retry path has its own tests below.
    """
    refusal = McpCallError(McpFailureKind.TOOL_ERROR, 'MCP tool get_tasks reply refused (IS_ERROR): connection refused')
    counts = _run(_UnreadableProject(raises=refusal))

    assert counts.read_failed == 1
    assert (counts.visited, counts.copied, counts.dropped, counts.failed) == (0, 0, 0, 0)
    err = capsys.readouterr().err
    assert 'McpCallError' in err
    assert 'connection refused' in err


def test_a_read_that_answers_with_no_task_list_is_also_read_failed():
    """The server ANSWERING uselessly is as unread as the server not answering.

    A bare ``{}``, an error reply from ``@mcp_tool_errors`` and a non-dict all
    carry no task list. The read is classified with the same predicate as the
    write, because the question is the same one: does this reply carry a
    positive signal. An answer the shared client cannot read at all raises
    instead, which :func:`test_a_root_whose_read_raises_is_counted_as_read_failed`
    covers.
    """
    for reply, name in [
        ({}, 'empty dict'),
        ({'error': 'boom', 'error_type': 'TaskNotFoundError'}, 'error reply'),
        ('not a dict', 'non dict'),
    ]:
        counts = _run(_UnreadableProject(reply=reply))

        assert counts.read_failed == 1, name
        assert counts.visited == 0, name


def test_an_empty_but_readable_project_is_not_a_read_failure():
    """THE POSITIVE CONTROL: a project with no tasks reads fine and is clean.

    ``{'tasks': []}`` carries a positive signal — the server answered with a
    list that happens to be empty. Conflating it with an unreadable root would
    make three of the seven live corpora permanently red.
    """
    counts = _run(_CannedProject([]))

    assert (counts.read_failed, counts.visited) == (0, 0)


def test_a_read_failure_reaches_the_operator_and_the_exit_status(capsys):
    """It has to be visible on the per-root line, in the summary, AND in ``$?``.

    A migration that could not read a root and still exited 0 will be recorded
    as a green run by anything driving it non-interactively — and the run
    evidence for this task is transcribed from precisely this stdout.
    """
    rc = _run_main(_UnreadableProject(raises=RuntimeError('nope')))

    assert rc != 0
    per_project, summary = capsys.readouterr().out.split('---- summary ----')
    assert 'read_failed=1' in per_project
    assert 'read_failed: 1' in summary


# ---------------------------------------------------------------------------
# Amendment pass: transport failures are named, and retried.
# ---------------------------------------------------------------------------


def _timed_out() -> McpCallError:
    """What the shared client raises when a call times out; its message names ``ReadTimeout``."""
    return McpCallError(McpFailureKind.TRANSPORT, 'MCP tools/call failed after 1 attempts: ReadTimeout: ')


def test_a_transport_failure_names_the_exception_class(monkeypatch, capsys):
    """A timeout must reach the operator by name, not as an empty message.

    NOT HYPOTHETICAL: the live run of this migration lost four writes to
    ``httpx.ReadTimeout``, which stringifies to ``''``, and printed four bare
    ``update_task raised:`` lines with nothing after the colon. The operator
    could not tell "retry it" from "escalate it" without re-measuring by hand.
    """
    monkeypatch.setattr(migrate_mod, 'CALL_RETRY_BACKOFF_S', 0)

    def _always_times_out(args: dict) -> dict:
        raise _timed_out()

    counts = _run(_CannedProject(
        [_task('t1', modules=['scripts/a.py'])], update_reply=_always_times_out,
    ))

    assert counts.failed == 1
    err = capsys.readouterr().err
    assert 'ReadTimeout' in err
    assert 't1' in err


def test_a_transient_transport_failure_is_retried_rather_than_lost(monkeypatch):
    """The write is idempotent, so the four Class-B losses were absorbable in-script.

    A full replace-mode payload computed from the task's own metadata can be
    re-sent any number of times to the same effect, which is what makes the
    retry safe. The live run needed a hand-driven targeted retry pass to
    recover these; this removes that step.
    """
    monkeypatch.setattr(migrate_mod, 'CALL_RETRY_BACKOFF_S', 0)
    attempts: list[dict] = []

    def _flaky(args: dict) -> dict:
        attempts.append(args)
        if len(attempts) < migrate_mod.CALL_RETRY_ATTEMPTS:
            raise _timed_out()
        return {'success': True}

    client = _CannedProject(
        [_task('t1', modules=['scripts/a.py'])], update_reply=_flaky,
    )

    counts = _run(client)

    assert len(attempts) == migrate_mod.CALL_RETRY_ATTEMPTS
    assert (counts.copied, counts.failed) == (1, 0)
    assert _written(client, 't1')['files'] == ['scripts/a.py']


def test_a_server_rejection_is_never_retried(monkeypatch):
    """A GUARD MUST NOT BE RETRIED INTO SUBMISSION — and structurally cannot be.

    Only a TRANSPORT failure is retried, and a server-side rejection never
    raises at all: ``@mcp_tool_errors`` converts it into an ordinary reply. So a
    rejected write is attempted exactly ONCE, which is what keeps a retry
    ladder from turning a deterministic gate failure into N identical ones in
    the log — and from hammering a server that is refusing on purpose.
    """
    monkeypatch.setattr(migrate_mod, 'CALL_RETRY_BACKOFF_S', 0)
    client = _CannedProject(
        [_task('r1', modules=['scripts/a.py'])],
        update_reply=lambda args: {'error': 'lock charter', 'error_type': 'GuardError'},
    )

    counts = _run(client)

    assert len(client.updates) == 1
    assert counts.failed == 1


# ---------------------------------------------------------------------------
# call_tool_with_retry over the shared session, against a real socket.
# ---------------------------------------------------------------------------

# The handler's own cap: a failing run must never leave a stub thread blocked
# past the test.
_HANDLER_WAIT_CAP_SECONDS = 5.0
_UPDATE_ARGS = {'id': '7', 'project_root': '/p', 'metadata': '{}', 'metadata_mode': 'replace'}


def _first_call_blocks(release: threading.Event):
    """A tools handler whose first call waits on *release*; every later one answers at once."""
    seen: list[str] = []
    lock = threading.Lock()

    def tools(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
        with lock:
            seen.append(name)
            first = len(seen) == 1
        if first:
            release.wait(_HANDLER_WAIT_CAP_SECONDS)
        return {'id': '7', 'status': 'pending'}

    return tools


async def _retry_once_entered(server_url: str, name: str, arguments: dict, *, timeout: float | None) -> dict:
    async with McpToolSession(server_url, client_name='migrate-metadata') as session:
        return await call_tool_with_retry(session, name, arguments, timeout=timeout)


@pytest.mark.timing(reason='a per-call timeout that expires is the transport failure being retried')
def test_a_timed_out_call_is_retried_under_one_client_op_id(monkeypatch, capsys):
    """The live run's ``ReadTimeout`` losses, absorbed over the real shared session.

    The retried write carries the SAME ``client_op_id`` on every attempt:
    the session mints a fresh key per call, so a retry above it must mint its
    own once, or the server cannot recognise the second attempt as a replay.
    """
    monkeypatch.setattr(migrate_mod, 'CALL_RETRY_BACKOFF_S', 0)
    release = threading.Event()
    try:
        with StubMcpServer(stateful=False, tools=_first_call_blocks(release)) as server:
            reply = asyncio.run(_retry_once_entered(server.url, 'update_task', dict(_UPDATE_ARGS), timeout=0.5))
            err = capsys.readouterr().err
            release.set()
            sent = server.tool_call_arguments('update_task')
    finally:
        release.set()

    assert reply == {'id': '7', 'status': 'pending'}
    assert len([line for line in err.splitlines() if '[retry] update_task attempt 1/' in line]) == 1
    assert len(sent) == 2
    [op_id] = {arguments.get('client_op_id') for arguments in sent}
    assert isinstance(op_id, str) and op_id


def test_an_is_error_answer_is_raised_after_one_attempt(monkeypatch):
    """A refusal is the server's verdict, so it is never retried into submission."""
    monkeypatch.setattr(migrate_mod, 'CALL_RETRY_BACKOFF_S', 0)

    with StubMcpServer(stateful=False, answer=StubAnswer.IS_ERROR) as server:
        with pytest.raises(McpCallError) as excinfo:
            asyncio.run(_retry_once_entered(server.url, 'update_task', dict(_UPDATE_ARGS), timeout=None))
        sent = server.tool_call_arguments('update_task')

    assert excinfo.value.kind is McpFailureKind.TOOL_ERROR
    assert len(sent) == 1
