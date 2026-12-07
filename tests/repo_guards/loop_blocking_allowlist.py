"""Audited disposition for every loop-blocking call site in ``fused-memory/src``.

Pure data + rationale, no scanning logic -- mirroring
``silent_fallthrough_allowlist.py`` and ``config_dir_archival_allowlist.py``.
``test_loop_blocking_gate.py`` holds the assertions; ``loop_blocking_scan.py``
holds the detector.

THIS FILE IS THE COMPLETE PER-SITE RECORD of task 4484's caller-side INV-8
census.  ``plans/inv8-caller-side-census-2026-09-03.md`` carries the analysis
and the cluster-level triage and POINTS here; it deliberately does not restate
these rows (INV-9, one-fact-one-home).  There is no ``.json`` twin: the ratchet
already requires this list to exist as code, and a second copy of the same rows
would be an independent copy of a machine-read fact with nothing reconciling
them -- it would have gone stale the moment task 4201 landed and removed two rows,
while this file's staleness is caught by
``TestRatchet::test_no_stale_blessings``.

Why this file exists
--------------------
Task 3778 censused INV-8 by enumerating where the blocking PRIMITIVE is
written, then made a per-MODULE offload claim: ``recon_claim_verification_guard.py``
was recorded as "already offloaded at its call sites".  That was true of the
callers it looked at and false of the others, so a module with one offloaded
caller read as clean and the rest were invisible.  Tasks 4091 and 4201 each
later found live sites in that blind spot, and task 4484 found two more in
``task_curator.py`` that nobody had filed at all.

INV-8's own *Census seam* section names the remedy for a slug missed across
repeated census batches: file a guard task.  This is the guard's ledger.  A
site that reaches a blocking primitive from a coroutine either gets fixed or
gets a row here saying WHY it is tolerable -- there is no third option, and a
row whose reason is "existing" is a silent waiver that defeats the point.

Entry schema
------------
Each entry is a 6-tuple::

    (relpath, qualname, content_hash, disposition, owner, justification)

``relpath``       repo-relative posix path of the CALLING module
``qualname``      dotted qualname of the enclosing coroutine
``content_hash``  ``sha256(ast.unparse(call_node))[:12]`` -- recompute with the
                  scanner when the call changes
``disposition``   one of :data:`DISPOSITIONS`
``owner``         who will remove the row, of the type
                  :data:`OWNER_TYPE_BY_DISPOSITION` fixes for its disposition:
                  ``None`` for ``accepted``, ``TaskRef(<task>)`` for ``filed``,
                  ``TicketRef('tkt_...')`` for ``to_file``.
                  ``test_every_entry_owner_matches_its_disposition`` enforces
                  the type.  A ``to_file`` row's ticket is the follow-up
                  ticket filed for it: ``submit_task`` returns a ticket, not a
                  task id, because the curator decides create / combine / drop
                  asynchronously, so no task id exists at filing time.  A
                  ticket-owned row therefore stays ``to_file`` with its
                  ``TicketRef`` until the ticket resolves, then flips to
                  ``filed`` with the resolved task's ``TaskRef`` -- a ``filed``
                  row naming a ticket would point at a decision that has not
                  been made yet.
``justification`` non-empty prose saying WHY.  It may narrate how the row
                  came to its owner (the ticket a task grew from), but never
                  says who owns it now: the ``owner`` column is the only home
                  of that, and the only one the gates check.
                  ``accepted`` must say what makes the cost acceptable (cached
                  / startup-only / measured cheap), not merely that the call
                  exists.

Keys are ``(relpath, qualname, content_hash)`` -- deliberately NOT line
numbers, which drift on every unrelated edit above the site and would make
this a nuisance ratchet reviewers learn to re-bless unread.  The hash is
invariant under reindentation and edits above the site, and changes only when
the call itself changes.

DELETING A ROW IS PART OF THE FIX THAT REMOVES ITS SITE.  ``tests/repo_guards``
is never cached (``verify_cache: never``), so every merge gate runs
``test_loop_blocking_gate.py::TestRatchet::test_no_stale_blessings``, which fails on a
blessing whose site is gone -- so a landed fix that leaves its row behind reds
verify for every subsequent task in the repo until someone edits THIS file.
A ``filed`` row's owning task need not otherwise be editing ``tests/repo_guards``;
that coupling is written out in
``plans/inv8-caller-side-census-2026-09-03.md`` section 7.  The fix is always a
deletion, never a re-bless.

EVERY OWNED ROW HAS AN INV-12 OVERRIDE ELSEWHERE.  Each ``filed`` or
``to_file`` row has a literal override in
``tests/repo_guards/test_repo_guards_governed_lists.py::LOOP_BLOCKING_LEDGER``,
keyed ``relpath::qualname::content_hash`` (``#<n>`` on the n-th repeat of an
identical row) and equal to ``Debt(<owner>)``.  An ``accepted`` row has no
override: it borrows that list's ``default``, counted by ``default_covers``.
The list declares neither while this ledger holds no ``accepted`` row (task
5270 deleted the last one), so adding one means declaring both again.
Re-hashing or deleting an owned row means re-keying or deleting its override
IN THE SAME CHANGE; otherwise collecting ``tests/repo_guards`` fails inside
``governed_exceptions`` (a ``MalformedDeclaration`` for a stray override key).

MULTISET, not set.  ``reconcile_against_allowlist`` compares with
``Counter`` subtraction, so a function with two byte-identical blocking calls
needs two rows.  This is load-bearing for THIS gate specifically: set
membership would let a second site inside an already-blessed function pass
silently, which is a per-function restatement of exactly the per-module
blindness that produced the misses above.

ROW PER SITE, TRIAGE PER CAUSE.  Where a cluster shares one root cause -- the
22 MCP handlers reaching the cached ``resolve_main_checkout``, say -- every
row carries the SAME justification naming that shared cause and its single
follow-up -- held in one named constant where a cluster's text has had to
change after filing, so the next edit lands once.  Every
multi-row cluster added from task 5099 on, and any cluster whose text
changes, holds its justification in one such named constant; an untouched
cluster keeps its inline copies until the task owning its rows deletes them.
Such a constant states the cause and its cost, never a row count or a site
list: the rows referencing it are the membership, and a copy in prose would
go stale unchecked the first time a row joins or leaves.
The ledger stays row-per-site so a 23rd handler cannot be added silently under
a blessed 22; the triage stays cluster-per-defect so the follow-ups are one
task per defect rather than one per line.

Regenerating
------------
There is no generation timestamp here, deliberately: re-running the scan and
diffing this file is then a meaningful reproducibility check rather than a
guaranteed diff.  To re-derive the rows, run from the repo root::

    uv run --project shared pytest tests/repo_guards/test_loop_blocking_gate.py -q

A failure names every site whose disposition is missing or stale.

Baseline measured at HEAD 6696f1ce0c: 167 files scanned, 60 findings.
Task 4484's amendment pass re-measured 62 over the same 167 files: one
row withdrawn as a scanner false positive (create_mcp_server.
_completion_claim_gate -> verify_claims; its sibling row,
create_mcp_server._claim_commit_presence, was then fixed and deleted by
task 4853) and three added by widening the vocabulary to shutil.rmtree.  Task 5099 re-measured at HEAD b4e1349e1c
after widening it to the directory-walk/metadata calls: 190 files scanned,
91 findings (55 before; census section 4c).  Task 6089 re-measured at HEAD
d8b04e7aaa after widening it to Path.resolve / os.path.realpath: 290 files
scanned, 90 findings (80 before; census section 4d).
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType, NoneType

from shared.governed_exceptions import TaskRef, TicketRef

#: The fixed disposition vocabulary, each with the type its rows' owner must
#: have; an accepted row has no owner and borrows the INV-12 default.  No
#: inline ``# inv8-ok:`` source-comment marker exists as an alternative: this
#: ledger has to exist anyway for the ratchet, so a marker at the site would be
#: a second home for the same fact with nothing reconciling them (INV-9) -- and
#: writing one would mean editing the very runtime files tasks 4201 and 3778
#: were holding in the merge lane.  A reader at a site follows
#: test_loop_blocking_gate.py to the row that says why.
OWNER_TYPE_BY_DISPOSITION: Mapping[str, type[TaskRef] | type[TicketRef] | type[None]] = (
    MappingProxyType({
        'accepted': NoneType,  # cheap, cached or startup-only (say WHICH); no owner
        'filed': TaskRef,      # the task that owns it
        'to_file': TicketRef,  # the confirmed defect's follow-up ticket
    })
)
DISPOSITIONS = frozenset(OWNER_TYPE_BY_DISPOSITION)

#: Task 6089: what the owner of the measured-cheap ``resolve`` rows its
#: widening added must do with them.
_CHEAP_RESOLVE_OWNER_WHY = (
    ' Task 6089\'s follow-up ticket tkt_0RW94QBGG9RSRP47XQXGGV1KFK became '
    'task 7572. Under the INV-12 day-one ruling '
    '(esc-5603-1) a measured-cheap site is no longer a resting state in this '
    'ledger, so the owner offloads it (asyncio.to_thread, or anyio.Path.resolve '
    'for a Path) and deletes the row, or obtains a per-row Policy ruling.'
)

#: Task 6089: one canonicalising resolve() in front of an awaited open.
_PATH_RESOLVE_GUARD_WHY = (
    'ROOT CAUSE (one debt, measured cheap): one Path.resolve() per '
    'invocation of a single root or database path -- never a walk over what '
    'a directory holds -- canonicalising it immediately before awaited work '
    'that costs far more (an aiosqlite or connect_daemon open). Its cost '
    '(census section 4d) scales with the path\'s component count, which is '
    'set by the path the code, configuration or caller supplies, not by '
    'what is on disk.'
    + _CHEAP_RESOLVE_OWNER_WHY
)

#: The shared justification of every server/tools.py ``resolve_main_checkout`` row.
_MAIN_CHECKOUT_COLD_MISS_WHY = (
    'ROOT CAUSE (one defect): an MCP handler taking a project_root calls '
    'the nested sync create_mcp_server._normalize_project_root, which '
    'reaches models/scope.py::resolve_main_checkout -> '
    'subprocess.run(git). The result is memoised in '
    '_MAIN_CHECKOUT_CACHE, so this is a COLD-MISS-ONLY fork+exec on the '
    'loop thread -- exactly the caveat task 3778\'s own census recorded '
    '("cached but a cold miss runs on the loop thread") and then did '
    'not act on. One fix closes every row, so no handler is offloaded '
    'alone. The owner (S15 α0) offloads every inline '
    '_normalize_project_root call with asyncio.to_thread and deletes these '
    'rows as fixed. Provenance only: task 4484 step-9\'s ticket '
    'tkt_0RT7QWVY61QYCHFCBE6KDTX7TQ created task 5071, which was '
    'coalesced into 5270; 5270 handed this cluster to 9822 on 2026-11-14.'
)

#: Task 6089: run_server canonicalising configured paths before it serves.
_STARTUP_PATH_RESOLVE_WHY = (
    'ROOT CAUSE (one debt, startup only): run_server canonicalises a '
    'configured path with Path.resolve() once per process, while it builds '
    'the server and before server.serve() binds, so no request is in flight '
    'to be delayed. A background loop run_server has already started (the '
    'reconciliation harness, the event queue) can be stalled for that one '
    'resolve (cost: census section 4d), once per process lifetime. If it '
    'ever moves onto a request or reload path, '
    'its content_hash changes and the gate re-asks.'
    + _CHEAP_RESOLVE_OWNER_WHY
)

#: ``(relpath, qualname, content_hash, disposition, owner, justification)``.
AUDITED_SITES: list[tuple[str, str, str, str, TaskRef | TicketRef | None, str]] = [

    # ---- mcp_tools/scheduler_state.py ----
    (
        'fused-memory/src/fused_memory/mcp_tools/scheduler_state.py',
        'read_scheduler_events',
        '14947dd93734',
        'filed',
        TaskRef(7572),
        _PATH_RESOLVE_GUARD_WHY,
    ),

    # ---- middleware/task_curator.py ----
    (
        'fused-memory/src/fused_memory/middleware/task_curator.py',
        'TaskCurator._invoke_curator',
        '2be781b317a0',
        'filed',
        TaskRef(7572),
        'ROOT CAUSE (one debt, bounded by an LLM call): _invoke_curator reaches '
        '_resolve_curator_prompt -> self._prompt_store.resolve(...). The '
        'scanner matches the method name resolve, but the receiver is '
        'shared.prompt_artifact.PromptArtifactStore.resolve, not '
        'Path.resolve. That code lives under shared/src, outside the '
        'scanner\'s fused-memory/src scope, and it does block: unpinned it is '
        'one exists() probe of the key\'s heuristics.txt (cost: census '
        'section 4d); pinned it adds a JSON provenance load and a '
        'heuristics.txt read. '
        'PromptArtifactStore.resolve\'s own docstring states this I/O and '
        'the once-per-invocation granularity it expects. It runs once per '
        'curator LLM round-trip, immediately before the awaited self._invoke '
        'of seconds -- the same bound the COMBINE audit append rests on.'
        + _CHEAP_RESOLVE_OWNER_WHY,
    ),

    # ---- services/overreach_shadow.py ----
    (
        'fused-memory/src/fused_memory/services/overreach_shadow.py',
        'OverreachShadowStore.open_read_only',
        'fa698adde643',
        'filed',
        TaskRef(7572),
        _PATH_RESOLVE_GUARD_WHY,
    ),

    # ---- server/main.py ----
    (
        'fused-memory/src/fused_memory/server/main.py',
        'run_server',
        '91313b9744f3',
        'filed',
        TaskRef(10518),
        'run_server reaches build_topic_cluster_store -> '
        'TopicClusterStore.open(), which runs mkdir, connect, schema and '
        'hydrate on the loop thread at startup. It cannot hop threads: '
        'topic_cluster_store.py keeps sqlite3 check_same_thread at its '
        'default by documented design, so a cross-thread call fails loudly, '
        'because the add_memory guard reads the store synchronously on the '
        'loop thread; a connection opened on a worker thread would raise on '
        'first use. Closing it takes a store redesign or a per-row Policy '
        'ruling: task 10518, created from ticket '
        'tkt_0RX3258K7G2ZXWNTMJ3KJFJWR7 that task 5270\'s architect filed on '
        '2026-11-17.',
    ),
    (
        'fused-memory/src/fused_memory/server/main.py',
        'run_server',
        '8a884f86a26c',
        'filed',
        TaskRef(7572),
        _STARTUP_PATH_RESOLVE_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/main.py',
        'run_server',
        'f6a7ff40db1f',
        'filed',
        TaskRef(7572),
        _STARTUP_PATH_RESOLVE_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/main.py',
        'run_server',
        '43c97372205c',
        'filed',
        TaskRef(7572),
        _STARTUP_PATH_RESOLVE_WHY,
    ),

    # ---- server/tools.py ----
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.get_tasks',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.get_statuses',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.get_external_statuses',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.get_task',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.set_task_status',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.set_task_claimant',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.submit_task',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.resolve_ticket',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.list_tickets',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.search_tasks',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.commit_planning',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.update_task',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.remove_task',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.add_dependency',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.remove_dependency',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.set_task_priority_override',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.clear_task_priority_override',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.reorder_pin_queue',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.get_pin_queue',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.get_scheduler_state',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.get_scheduler_events',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.request_park_eviction',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.request_park_eviction',
        'a0b1b5c60eed',
        'filed',
        TaskRef(7572),
        _PATH_RESOLVE_GUARD_WHY,
    ),
    (
        'fused-memory/src/fused_memory/server/tools.py',
        'create_mcp_server.find_tasks_by_metadata',
        '81d0d2709341',
        'filed',
        TaskRef(9822),
        _MAIN_CHECKOUT_COLD_MISS_WHY,
    ),
]

#: Derived, never hand-maintained beside the rows -- a second list would drift.
ALLOWLIST_KEYS: list[tuple[str, str, str]] = [
    (relpath, qualname, content_hash)
    for relpath, qualname, content_hash, _disposition, _owner, _justification in AUDITED_SITES
]
