"""The merge-attempt outcome vocabulary: the ``outcome`` values of runs.db's ``merge_attempt`` events.

Contract C4 of plans/review-all-s22-dashboard-readers-and-aggregation-prd.md.
A new outcome is added as a member here; whether it ends the attempt is decided
by :data:`NON_TERMINAL_OUTCOMES`.
"""

from __future__ import annotations

from enum import StrEnum


class OutcomeKind(StrEnum):
    """The ``_emit_merge_attempt`` outcome vocabulary (task 2165).

    A single str-compatible Enum (mirrors
    ``orchestrator/src/orchestrator/merge_lane/pipeline_items.py::InflightStatus`` and
    ``shared/src/shared/run_events.py::EventType``) enumerating every
    ``data['outcome']`` value passed to
    ``orchestrator/src/orchestrator/merge_lane/gates.py::_emit_merge_attempt``. Members
    are ``str`` instances, so every existing ``==``/``in``/JSON comparison
    against the raw outcome strings keeps working unchanged, and
    ``orchestrator/src/orchestrator/event_store.py::EventStore.emit``'s
    ``json.dumps`` produces byte-identical payloads to before this enum existed.

    Member names are lowercase and match their values, following
    ``EventType``'s convention (the event-vocabulary sibling emitted
    alongside this one in the same ``merge_attempt`` row) rather than
    ``InflightStatus``'s uppercase sentinels — the wire values here are
    already lowercase.

    ``'blocked'`` is intentionally NOT a member: bare-infrastructure
    ``blocked`` outcomes (merge-infra failures unrelated to conflicts,
    ``advance_main``'s ``not_descendant``/``contaminated``/``stash_failed``
    codes) are documented as never passed to ``_emit_merge_attempt`` — see
    its docstring. Only specific diagnostic ``blocked`` outcomes (e.g.
    ``dropped_plan_targets``, ``cas_exhausted``) are emitted, and those have
    their own members here.
    """

    done = 'done'
    already_merged = 'already_merged'
    unknown_branch = 'unknown_branch'
    degenerate_branch = 'degenerate_branch'
    conflict = 'conflict'
    merge_failed = 'merge_failed'
    verify_failed = 'verify_failed'
    advance_failed = 'advance_failed'
    dropped_plan_targets = 'dropped_plan_targets'
    abandoned_verify_timeouts = 'abandoned_verify_timeouts'
    train_incomplete = 'train_incomplete'
    train_rebase_conflict = 'train_rebase_conflict'
    train_partial_flip = 'train_partial_flip'
    cas_exhausted = 'cas_exhausted'
    main_health_red = 'main_health_red'
    post_merge_equivalence_failed = 'post_merge_equivalence_failed'
    post_merge_pyright_broken = 'post_merge_pyright_broken'
    plan_files_not_touched = 'plan_files_not_touched'
    plan_files_narrowed = 'plan_files_narrowed'
    plan_files_cross_repo = 'plan_files_cross_repo'
    plan_files_already_landed = 'plan_files_already_landed'
    plan_files_unmeasured = 'plan_files_unmeasured'
    cas_retry = 'cas_retry'
    gate_retry = 'gate_retry'
    post_merge_generation_chained = 'post_merge_generation_chained'
    screen_failed = 'screen_failed'

    @property
    def is_terminal(self) -> bool:
        """False for the four outcomes where the attempt/merge is still live.

        See ``NON_TERMINAL_OUTCOMES`` below (defined after this class;
        looked up here at call time, once the module has finished loading).
        """
        return self not in NON_TERMINAL_OUTCOMES


NON_TERMINAL_OUTCOMES: frozenset[OutcomeKind] = frozenset({
    OutcomeKind.cas_retry,
    OutcomeKind.gate_retry,
    OutcomeKind.post_merge_generation_chained,
    OutcomeKind.plan_files_narrowed,
})
"""The non-terminal subset of :class:`OutcomeKind` — attempt/merge still live.

``cas_retry``/``gate_retry``: the attempt continues (a retry is queued).
``post_merge_generation_chained``: no code emits it; task 15568 decides when the
member goes.  A row that carries it was written with a successor request already
enqueued, so its merge was still live.
``plan_files_narrowed``: a mid-submission waypoint — enqueue / ``merge_queued``
follows in the same flow.
"""
