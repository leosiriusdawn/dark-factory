"""Tests for scripts/audit_model_admission.py.

Hermetic: every test runs against a synthetic runs.db materialised into
tmp_path by the ``runs_db`` / ``runs_db_path`` fixtures in conftest.py, never
against the 181 MB live store the script defaults to.
"""
import argparse
import json
import re
import sqlite3
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import audit_model_admission
import pytest
from shared.route_rejection import (
    MODEL_REJECTIONS,
    RejectionLayer,
    RejectionReason,
    RouteRejection,
)

pytestmark = [pytest.mark.whole_tree_guard]

# --- scan_routing_decisions: the resolver-decision surface (checks 1 and 3) ---

FABLE = 'claude-fable-5-1'
APPLY = datetime(2026, 9, 12, 6, 43, 16, tzinfo=UTC)


def _at(**offset):
    """An ISO-8601 timestamp *offset* from the D6 apply time, spelled as the store does."""
    return (APPLY + timedelta(**offset)).isoformat()


def _routing_payload(
    *,
    role,
    model,
    source_layer='config',
    rule_id=None,
    rejections: Sequence[RouteRejection] = (),
    routing_tier=0,
    max_turns=100,
):
    """The exact 12-key `routing_decision` payload the post-λ producer emits.

    Key set taken from orchestrator/src/orchestrator/workflow.py::
    _record_routing_decision and corroborated against a live row, so a
    producer-side key rename shows up here as a failing test rather than as a
    silently empty audit section. The rejections are encoded by
    shared.route_rejection itself, in both spellings the producer writes: the
    mirror's rendered `rejected` strings and the event-only `rejections` values.
    """
    return {
        'role': role,
        'model': model,
        'effort': 'max',
        'budget_usd': 8.0,
        'max_turns': max_turns,
        'source_layer': source_layer,
        'rule_id': rule_id,
        'rejected': [r.render() for r in rejections],
        'rejections': [r.to_dict() for r in rejections],
        'routing_tier': routing_tier,
        'decided_at': _at(),
        'inputs_digest': 'a86343567ef2a2d8',
    }


def _legacy_routing_payload(*, role, model, rejected=(), **kwargs):
    """A pre-λ `routing_decision` payload: `rejected` strings and no `rejections` key."""
    payload = _routing_payload(role=role, model=model, **kwargs)
    del payload['rejections']
    return {**payload, 'rejected': list(rejected)}


def _refused(
    reason: RejectionReason, model: str | None = FABLE,
    layer: RejectionLayer = RejectionLayer.CONFIG,
) -> RouteRejection:
    return RouteRejection(layer, reason, model)


def test_config_layer_selection_is_reported_with_its_source_layer(runs_db):
    runs_db.seed_event(
        _at(hours=2), 'routing_decision', task_id='4377', role='merger',
        data=_routing_payload(role='merger', model=FABLE),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert len(scan.selections) == 1
    selected = scan.selections[0]
    assert selected.role == 'merger'
    assert selected.task_id == '4377'
    assert selected.source_layer == 'config'
    assert selected.rule_id is None
    assert selected.routing_tier == 0
    assert scan.rejections == ()


def test_policy_rule_selection_carries_the_rule_id_and_routing_tier(runs_db):
    """Check 3: "did rule steward-retry-fable match?" is answerable only from these two."""
    runs_db.seed_event(
        _at(days=1), 'routing_decision', task_id='4211', role='steward',
        data=_routing_payload(
            role='steward', model=FABLE, source_layer='policy_rule',
            rule_id='steward-retry-fable', routing_tier=1,
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert [(s.role, s.rule_id, s.routing_tier) for s in scan.selections] == [
        ('steward', 'steward-retry-fable', 1)
    ]


def test_a_rejection_on_a_decision_that_resolved_elsewhere_is_still_reported(runs_db):
    """A rejection is recorded on a decision that resolved to a DIFFERENT model.

    Filtering to rows where the target was selected would therefore miss every
    rejection there is — which is the whole of check 1.
    """
    runs_db.seed_event(
        _at(hours=3), 'routing_decision', task_id='4500', role='implementer',
        data=_routing_payload(
            role='implementer', model='opus', source_layer='role_default',
            rejections=[_refused(RejectionReason.NOT_IN_ALLOWLIST)],
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.selections == ()
    assert len(scan.rejections) == 1
    rejection = scan.rejections[0]
    assert rejection.role == 'implementer'
    assert rejection.resolved_model == 'opus'
    assert rejection.rejections == (_refused(RejectionReason.NOT_IN_ALLOWLIST),)


def test_a_structured_rejection_is_attributed_to_the_model_it_names(runs_db):
    """B8, consumer half: the refused model is a field, so the audit keeps it."""
    runs_db.seed_event(
        _at(hours=3), 'routing_decision', task_id='4510', role='merger',
        data=_routing_payload(
            role='merger', model='opus',
            rejections=[_refused(RejectionReason.CEILING_EXHAUSTED)],
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    [rejection] = scan.rejections
    assert rejection.rejections == (
        RouteRejection(RejectionLayer.CONFIG, RejectionReason.CEILING_EXHAUSTED, FABLE),
    )
    assert rejection.legacy is False
    assert rejection.resolved_model == 'opus'
    assert scan.legacy_rows == 0


def test_a_structured_rejection_of_another_model_is_not_reported(runs_db):
    runs_db.seed_event(
        _at(hours=3), 'routing_decision', task_id='4511', role='merger',
        data=_routing_payload(
            role='merger', model='opus',
            rejections=[_refused(RejectionReason.CEILING_EXHAUSTED, model='sonnet')],
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.rejections == ()


def test_a_structured_rejection_naming_no_model_is_not_reported(runs_db):
    """A structured row names no model only for a malformed candidate.

    orchestrator/src/orchestrator/routing.py::_refusal records model None when a
    rule or override model is empty or not a str. A model name is a non-empty
    str, so that candidate is never the audited model. Only a legacy row's
    rejections are kept without a model, because there none could be named.
    """
    runs_db.seed_event(
        _at(hours=3), 'routing_decision', task_id='4512', role='merger',
        data=_routing_payload(
            role='merger', model='opus',
            rejections=[_refused(RejectionReason.NOT_IN_ALLOWLIST, model=None)],
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.rejections == ()
    assert scan.legacy_rows == 0
    assert scan.undecodable_entries == 0


@pytest.mark.parametrize('reason', sorted(MODEL_REJECTIONS))
def test_each_model_rejection_reason_naming_the_model_is_reported(runs_db, reason):
    runs_db.seed_event(
        _at(hours=4), 'routing_decision', task_id='4501', role='merger',
        data=_routing_payload(role='merger', model='opus', rejections=[_refused(reason)]),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert [r.rejections for r in scan.rejections] == [(_refused(reason),)]


def test_model_not_in_ladder_is_not_a_model_rejection(runs_db):
    """`model-not-in-ladder` means no candidate was ever formed.

    routing.py::resolve_route records it when a '+N' spec cannot be resolved
    against the ladder, BEFORE any model is validated — so it is not evidence
    that a model was attempted and refused. It is excluded by enum member.
    """
    runs_db.seed_event(
        _at(hours=5), 'routing_decision', task_id='4502', role='debugger',
        data=_routing_payload(
            role='debugger', model='opus',
            rejections=[RouteRejection(
                RejectionLayer.POLICY_RULE, RejectionReason.NOT_IN_LADDER, None,
            )],
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.rejections == ()


def test_legacy_rows_are_counted_and_their_rejections_kept_unattributed(runs_db):
    """B9: a pre-λ row carries no `rejections`, so no rejection on it can be
    attributed. Every such row is counted, so "no structured rows yet" never
    reads as "zero rejections", and its model rejections are kept with model
    None rather than dropped."""
    runs_db.seed_event(
        _at(hours=1), 'routing_decision', task_id='4520', role='merger',
        data=_legacy_routing_payload(
            role='merger', model='opus', rejected=['config:model-ceiling-exhausted'],
        ),
    )
    runs_db.seed_event(
        _at(hours=2), 'routing_decision', task_id='4521', role='debugger',
        data=_legacy_routing_payload(
            role='debugger', model='opus', rejected=['policy_rule:model-not-in-ladder'],
        ),
    )
    runs_db.seed_event(
        _at(hours=3), 'routing_decision', task_id='4522', role='merger',
        data=_legacy_routing_payload(role='merger', model=FABLE),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.legacy_rows == 3
    [rejection] = scan.rejections
    assert rejection.task_id == '4520'
    assert rejection.legacy is True
    assert rejection.rejections == (
        RouteRejection(RejectionLayer.CONFIG, RejectionReason.CEILING_EXHAUSTED, None),
    )
    assert [s.task_id for s in scan.selections] == ['4522']


def test_undecodable_entries_are_counted_and_their_decodable_siblings_kept(runs_db):
    bogus_structured = {'layer': 'config', 'reason': 'model-bogus', 'model': FABLE}
    structured = _routing_payload(
        role='merger', model='opus', rejections=[_refused(RejectionReason.CEILING_EXHAUSTED)],
    )
    runs_db.seed_event(
        _at(hours=1), 'routing_decision', task_id='4530', role='merger',
        data={**structured, 'rejections': [
            bogus_structured, 'not-a-mapping', *structured['rejections'],
        ]},
    )
    runs_db.seed_event(
        _at(hours=2), 'routing_decision', task_id='4531', role='merger',
        data=_legacy_routing_payload(
            role='merger', model='opus',
            rejected=['config:bogus', 42, 'config:model-not-in-allowlist'],
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.undecodable_entries == 4
    assert [(r.task_id, r.rejections) for r in scan.rejections] == [
        ('4530', (_refused(RejectionReason.CEILING_EXHAUSTED),)),
        ('4531', (_refused(RejectionReason.NOT_IN_ALLOWLIST, model=None),)),
    ]


def test_decisions_before_since_are_excluded_from_both_halves(runs_db):
    runs_db.seed_event(
        _at(hours=-1), 'routing_decision', task_id='4300', role='merger',
        data=_routing_payload(role='merger', model=FABLE),
    )
    runs_db.seed_event(
        _at(hours=-1), 'routing_decision', task_id='4301', role='merger',
        data=_routing_payload(
            role='merger', model='opus',
            rejections=[_refused(RejectionReason.NOT_IN_ALLOWLIST)],
        ),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.selections == ()
    assert scan.rejections == ()


def test_an_empty_table_yields_empty_halves_rather_than_raising(runs_db):
    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.selections == ()
    assert scan.rejections == ()
    assert scan.skipped_rows == 0
    assert scan.legacy_rows == 0
    assert scan.undecodable_entries == 0


def test_a_malformed_payload_is_skipped_and_counted_rather_than_raised(runs_db):
    """A 181 MB live store must not be abortable by one bad row — but a
    dropped row has to stay visible, so it is counted rather than swallowed."""
    runs_db.seed_event(_at(hours=6), 'routing_decision', task_id='4503', data='not json{')
    runs_db.seed_event(
        _at(hours=7), 'routing_decision', task_id='4504', role='merger',
        data=_routing_payload(role='merger', model=FABLE),
    )

    scan = audit_model_admission.scan_routing_decisions(runs_db, model=FABLE, since=APPLY)

    assert scan.skipped_rows == 1
    assert [s.task_id for s in scan.selections] == ['4504']


# --- scan_invocations: what actually RAN, and how it ended (check 2) ---


def _invocation_end_payload(*, turns, model, success=True, account_name='max-b'):
    """The `invocation_end` payload keys this audit reads, as the producer writes them."""
    return {
        'turns': turns,
        'success': success,
        'subtype': 'success' if success else 'error',
        'model': model,
        'account_name': account_name,
        'input_tokens': 44,
        'output_tokens': 17317,
        'cache_read_tokens': 1785372,
        'cache_create_tokens': 84011,
        'transcript_turns': turns + 18,
        'timed_out': False,
        'ended_awaiting_background': False,
    }


def _merge_finalized_payload(*, branch, state, merge_sha=None, reason=None, generation=1):
    """The `merge_finalized` payload keys this audit reads.

    NOTE the producer leaves the event row's `role` column EMPTY on these, so
    they can only be joined to an invocation by task_id.
    """
    return {
        'request_id': f'mr-{branch}',
        'branch': branch,
        'state': state,
        'snapshot_tip': None,
        'merge_sha': merge_sha,
        'superseded_by': None,
        'generation': generation,
        'reason': reason,
        'landed_via_chain': None,
    }


def _fable_merger_run(conn, *, task_id, turns=45, duration_ms=120_000, cost_usd=6.08):
    """Seed one Fable merger invocation plus its matching invocation_end."""
    conn.seed_invocation(
        model=FABLE, role='merger', task_id=task_id, account_name='max-b',
        cost_usd=cost_usd, duration_ms=duration_ms,
        started_at=_at(hours=2), completed_at=_at(hours=2, minutes=2),
    )
    conn.seed_event(
        _at(hours=2, minutes=2), 'invocation_end', task_id=task_id, role='merger',
        data=_invocation_end_payload(turns=turns, model=FABLE),
    )


def test_a_fable_merger_run_reports_its_turns_and_the_merge_it_resolved(runs_db):
    _fable_merger_run(runs_db, task_id='4377')
    runs_db.seed_event(
        _at(hours=2, minutes=30), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(branch='4377', state='done', merge_sha='d411f107'),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert len(rows) == 1
    run = rows[0]
    assert run.role == 'merger'
    assert run.turns == 45
    assert run.succeeded is True
    assert run.end_event_model == FABLE
    assert run.cost_usd == 6.08
    assert run.merge_outcome is not None
    assert run.merge_outcome.state == 'done'
    assert run.merge_outcome.merge_sha == 'd411f107'


def test_the_last_merge_finalized_wins_not_the_first(runs_db):
    """A post-merge VERIFICATION failure blocks the task and is later retried to
    done. Reading the first merge_finalized would report the Fable merger as
    having failed to resolve the merge, which is a different claim entirely."""
    _fable_merger_run(runs_db, task_id='4377')
    runs_db.seed_event(
        _at(hours=3), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(
            branch='4377', state='blocked',
            reason='Post-merge verification failed: pytest exited 1', generation=1,
        ),
    )
    runs_db.seed_event(
        _at(hours=20), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(
            branch='4377', state='done', merge_sha='d411f107', generation=3,
        ),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    outcome = rows[0].merge_outcome
    assert outcome is not None
    assert outcome.state == 'done'
    assert outcome.merge_sha == 'd411f107'


def test_a_later_merger_on_another_model_does_not_lend_its_success_to_this_run(runs_db):
    """The one error this audit must never make: reporting a failure by the
    model under audit as a success.

    A merge can be attempted by more than one merger run — the audited model's
    merger leaves it blocked, a merger on a DIFFERENT model later retries it to
    done. Joined on task_id and bounded only below, the audited row would render
    `done (<sha>)`, and the report's central check-2 claim ("no blocked merge
    appears as a final outcome for any task this model's merger touched") would
    be unsupportable. The window closes at the next merger run's start.
    """
    _fable_merger_run(runs_db, task_id='4377')
    runs_db.seed_event(
        _at(hours=3), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(
            branch='4377', state='blocked', reason='merge conflict', generation=1,
        ),
    )
    runs_db.seed_invocation(  # a merger on another model picks the task up and lands it
        model='opus', role='merger', task_id='4377',
        started_at=_at(hours=4), completed_at=_at(hours=4, minutes=30),
    )
    runs_db.seed_event(
        _at(hours=4, minutes=20), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(
            branch='4377', state='done', merge_sha='d411f107', generation=2,
        ),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert len(rows) == 1  # only the audited model's run is in scope
    outcome = rows[0].merge_outcome
    assert outcome is not None
    assert outcome.state == 'blocked'
    assert outcome.merge_sha is None


def test_a_merge_finalized_before_the_run_started_is_not_attributed_to_it(runs_db):
    """The window is bounded below as well: an earlier merger run's outcome
    belongs to that run, not to the next one to touch the same task."""
    runs_db.seed_event(
        _at(hours=1), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(branch='4377', state='blocked', reason='earlier'),
    )
    _fable_merger_run(runs_db, task_id='4377')  # starts at +2h

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert rows[0].merge_outcome is None


def test_an_invocation_with_no_matching_end_event_reports_turns_none(runs_db):
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='4900', duration_ms=5_000,
        started_at=_at(hours=4), completed_at=_at(hours=4, minutes=1),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert len(rows) == 1
    assert rows[0].turns is None
    assert rows[0].succeeded is None
    assert rows[0].end_event_model is None


@pytest.mark.parametrize(
    ('role', 'duration_ms', 'expected'),
    [
        ('merger', 600_000, True),    # AT the limit counts as over — at-or-above
        ('merger', 599_999, False),
        ('steward', 900_000, None),   # no configured limit: unknown, not "under"
    ],
)
def test_the_flat_ceiling_flag_is_at_or_above_and_unknown_without_a_limit(
    runs_db, role, duration_ms, expected
):
    runs_db.seed_invocation(
        model=FABLE, role=role, task_id='4901', duration_ms=duration_ms,
        started_at=_at(hours=5), completed_at=_at(hours=5, minutes=10),
    )

    rows = audit_model_admission.scan_invocations(
        runs_db, model=FABLE, since=APPLY, role_ceilings_secs={'merger': 600},
    )

    assert rows[0].at_or_over_flat_role_ceiling is expected


def test_the_killed_at_timeout_signal_is_read_from_the_end_event_not_inferred(runs_db):
    """Exceeding the flat per-role ceiling does NOT mean a run was killed.

    Once a transcript proves liveness the watchdog stops enforcing the flat
    ceiling and enforces max(working_idle_secs, ceiling) as an IDLE bound
    instead (workflow.py, task 2360). A healthy merger that keeps producing
    turns therefore runs well past 600 s by design — so the audit reports the
    producer's own `timed_out` verdict rather than inferring one from duration.
    """
    _fable_merger_run(runs_db, task_id='4377', duration_ms=1_149_252)

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert rows[0].at_or_over_flat_role_ceiling is True
    assert rows[0].timed_out is False
    assert rows[0].succeeded is True


def test_a_zero_cost_row_survives_to_the_output(runs_db):
    """The milestone task names "$0 cost rows for Fable" as an escalation
    trigger, so a falsy cost must not be filtered out anywhere on the path."""
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='4902', cost_usd=0.0,
        duration_ms=1_000, started_at=_at(hours=6), completed_at=_at(hours=6, minutes=1),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert [(r.task_id, r.cost_usd) for r in rows] == [('4902', 0.0)]


def test_rows_before_since_and_rows_on_other_models_are_excluded(runs_db):
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='4300',
        started_at=_at(hours=-3), completed_at=_at(hours=-2),
    )
    runs_db.seed_invocation(
        model='opus', role='merger', task_id='4903',
        started_at=_at(hours=7), completed_at=_at(hours=8),
    )
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='4904',
        started_at=_at(hours=7), completed_at=_at(hours=8),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert [r.task_id for r in rows] == ['4904']


# --- scan_scoped_cap: the scoped-cap posture (check 4) ---


def test_a_cap_hit_scoped_to_the_model_is_reported_with_its_account_and_reason(runs_db):
    runs_db.seed_account_event(
        account_name='max-b', event_type='cap_hit', created_at=_at(hours=8),
        details={'reason': "You've hit your limit", 'scope': FABLE},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert len(scan.scoped_hits) == 1
    assert scan.scoped_hits[0].account_name == 'max-b'
    assert scan.scoped_hits[0].reason == "You've hit your limit"
    assert scan.unscoped_cap_hit_count == 0


def test_a_cap_hit_scoped_to_another_model_is_neither_scoped_nor_unscoped_here(runs_db):
    runs_db.seed_account_event(
        account_name='max-b', event_type='cap_hit', created_at=_at(hours=8),
        details={'reason': 'limit', 'scope': 'claude-fable-5'},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.scoped_hits == ()
    assert scan.unscoped_cap_hit_count == 0


def test_an_account_level_cap_hit_is_counted_rather_than_dropped(runs_db):
    """The failure mode check 4 exists for is a Fable cap that marked the WHOLE
    account because the restart-tier scoped_cap_models leaf had not taken effect
    yet. Dropping scope-less rows would make exactly that case invisible."""
    runs_db.seed_account_event(
        account_name='max-a', event_type='cap_hit', created_at=_at(hours=9),
        details={'reason': "You're out of extra usage"},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.scoped_hits == ()
    assert scan.unscoped_cap_hit_count == 1


def test_a_bare_non_json_details_string_is_tolerated_as_unscoped(runs_db):
    """The live table holds details='Escalation watcher (auto)'."""
    runs_db.seed_account_event(
        account_name='max-a', event_type='cap_hit', created_at=_at(hours=10),
        details='Escalation watcher (auto)',
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.scoped_hits == ()
    assert scan.unscoped_cap_hit_count == 1


def test_cap_hits_before_since_are_excluded(runs_db):
    runs_db.seed_account_event(
        account_name='max-b', event_type='cap_hit', created_at=_at(hours=-5),
        details={'reason': 'limit', 'scope': FABLE},
    )
    runs_db.seed_account_event(
        account_name='max-a', event_type='cap_hit', created_at=_at(hours=-5),
        details={'reason': 'limit'},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.scoped_hits == ()
    assert scan.unscoped_cap_hit_count == 0


def test_restarts_are_windowed_ordered_and_name_the_service_that_restarted(runs_db):
    """WHICH service restarted is the whole question: usage_cap.scoped_cap_models
    is restart-tier on the ORCHESTRATOR, so a dashboard or fused-memory restart
    is not evidence that the leaf took effect."""
    runs_db.seed_event(
        _at(hours=-2), 'service_restart',
        data={'service': 'dashboard', 'reason': 'post_merge_dashboard_code_change'},
    )
    runs_db.seed_event(
        _at(hours=12), 'service_restart',
        data={'service': 'orchestrator', 'reason': 'fleet_redeploy'},
    )
    runs_db.seed_event(
        _at(hours=5), 'service_restart',
        data={'service': 'fused-memory', 'reason': 'post_merge_fused_memory_code_change'},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert [r.service for r in scan.restarts] == ['fused-memory', 'orchestrator']
    assert scan.restarts[1].reason == 'fleet_redeploy'


def test_zero_scoped_hits_is_an_empty_tuple_not_none(runs_db):
    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.scoped_hits == ()
    assert scan.restarts == ()
    assert scan.orchestrator_startups == ()
    assert scan.restart_required_reloads == ()
    assert scan.unscoped_cap_hit_count == 0


def test_restarts_are_found_even_though_live_rows_carry_a_task_id(runs_db):
    """Every service_restart row in the live store has a task_id — the merge
    that triggered it. Reading these grouped by task and taking the untagged
    bucket reports zero restarts against real data while passing against a
    fixture that leaves task_id NULL."""
    runs_db.seed_event(
        _at(hours=3), 'service_restart', task_id='4319',
        data={'service': 'fused-memory', 'reason': 'post_merge_fused_memory_code_change'},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert [r.service for r in scan.restarts] == ['fused-memory']


def test_orchestrator_startups_come_from_the_runs_table_not_from_service_restart(runs_db):
    """The D6 shape: no orchestrator service_restart in the window, yet two
    orchestrator startups, each registered in `runs` before it emits anything.
    The run already live at *since* started before it, so it is not one."""
    runs_db.seed_event(
        _at(hours=3), 'service_restart',
        data={'service': 'fused-memory', 'reason': 'post_merge_fused_memory_code_change'},
    )
    runs_db.seed_run(run_id='run-b756e05f8ff0', started_at=_at(hours=-15))
    runs_db.seed_run(run_id='run-063e9795fcf6', started_at=_at(hours=2, minutes=56))
    runs_db.seed_run(run_id='run-5352d42ce5fa', started_at=_at(days=2, hours=5, minutes=48))

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert [(s.run_id, s.started_at) for s in scan.orchestrator_startups] == [
        ('run-063e9795fcf6', _at(hours=2, minutes=56)),
        ('run-5352d42ce5fa', _at(days=2, hours=5, minutes=48)),
    ]
    assert [r.service for r in scan.restarts] == ['fused-memory']


SCOPED_CAP_LEAF = 'usage_cap.scoped_cap_models'
SCOPED_CAP_CHANGE = {'old': ['claude-fable-5'], 'new': ['claude-fable-5', FABLE]}


def _config_reload_payload(*, restart_required, applied=None):
    """The exact 8-key `config_reload` payload the producer emits.

    Key set taken from orchestrator/src/orchestrator/harness.py::
    Harness.reload_config and corroborated against the live D6 reload row.
    Both ``applied`` and ``restart_required`` map a leaf to ``{old, new}``.
    """
    return {
        'reloaded': True,
        'applied': {} if applied is None else applied,
        'restart_required': restart_required,
        'unchanged': 387,
        'error': None,
        'config_path': '/srv/dark-factory/dark-factory-orchestrator.yaml',
        'unknown_config_keys': [],
        'ignored_config_keys': [],
    }


def _reload(conn, timestamp, *, restart_required, applied=None):
    conn.seed_event(
        timestamp, 'config_reload',
        data=_config_reload_payload(restart_required=restart_required, applied=applied),
    )


def test_a_reload_that_left_a_leaf_restart_required_names_the_first_startup_after_it(runs_db):
    """D6 replayed: the scoped_cap_models leaf, flagged restart_required under
    the run already live at the reload, was loaded by the next startup."""
    _reload(
        runs_db, _at(minutes=17, seconds=35),
        restart_required={SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE},
        applied={'recovery_emission.streak_escalation_enabled': {'old': True, 'new': False}},
    )
    runs_db.seed_run(run_id='run-b756e05f8ff0', started_at=_at(hours=-15))
    runs_db.seed_run(run_id='run-063e9795fcf6', started_at=_at(hours=2, minutes=56))
    runs_db.seed_run(run_id='run-5352d42ce5fa', started_at=_at(days=2, hours=5, minutes=48))

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.restart_required_reloads == (
        audit_model_admission.RestartRequiredReload(
            timestamp=_at(minutes=17, seconds=35),
            leaves=(SCOPED_CAP_LEAF,),
            first_startup_after=audit_model_admission.OrchestratorStartup(
                started_at=_at(hours=2, minutes=56), run_id='run-063e9795fcf6',
            ),
        ),
    )


def test_a_hot_applied_reload_with_nothing_restart_required_is_not_listed(runs_db):
    _reload(
        runs_db, _at(hours=1), restart_required={},
        applied={'review.max_rounds': {'old': 3, 'new': 4}},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.restart_required_reloads == ()


@pytest.mark.parametrize('restart_required', [None, [SCOPED_CAP_LEAF]], ids=['null', 'list'])
def test_a_reload_whose_restart_required_is_not_an_object_is_not_listed(
    runs_db, restart_required,
):
    _reload(runs_db, _at(hours=1), restart_required=restart_required)

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert scan.restart_required_reloads == ()


def test_a_startup_before_the_reload_is_not_credited_with_loading_it(runs_db):
    """Only a process that started AFTER the reload read the changed yaml."""
    runs_db.seed_run(run_id='run-earlier', started_at=_at(hours=1))
    _reload(runs_db, _at(hours=2), restart_required={SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE})

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert [r.first_startup_after for r in scan.restart_required_reloads] == [None]


def test_every_restart_required_leaf_is_named_in_payload_order(runs_db):
    _reload(runs_db, _at(hours=1), restart_required={
        'max_concurrent_tasks': {'old': 8, 'new': 10},
        SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE,
    })

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert [r.leaves for r in scan.restart_required_reloads] == [
        ('max_concurrent_tasks', SCOPED_CAP_LEAF),
    ]


# --- spend_in_window (check 5) and roles_on_model (check 6) ---


def _spend(runs_db, *, model=FABLE, ceiling_usd: float | None = 150.0):
    return audit_model_admission.spend_in_window(
        runs_db, model=model, window_start=APPLY,
        window_end=APPLY + timedelta(hours=24), ceiling_usd=ceiling_usd,
    )


def test_the_spend_window_is_half_open_at_the_start_and_the_end(runs_db):
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='a', cost_usd=6.08,
        started_at=_at(), completed_at=_at(),  # exactly at window_start: INCLUDED
    )
    runs_db.seed_invocation(
        model=FABLE, role='steward', task_id='b', cost_usd=3.86,
        started_at=_at(hours=12), completed_at=_at(hours=12),
    )
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='c', cost_usd=99.0,
        started_at=_at(hours=24), completed_at=_at(hours=24),  # at window_end: EXCLUDED
    )

    spend = _spend(runs_db)

    assert spend.invocation_count == 2
    assert spend.total_usd == pytest.approx(9.94)


def test_an_empty_window_totals_zero_rather_than_none(runs_db):
    spend = _spend(runs_db)

    assert spend.total_usd == 0.0
    assert spend.invocation_count == 0
    assert spend.headroom_usd == 150.0
    assert spend.at_or_over_ceiling is False


def test_an_absent_ceiling_reads_as_unknown_not_as_a_zero_ceiling(runs_db):
    """A 0.0 default would make ANY spend at all — even zero — compute as
    at/over ceiling with negative headroom, which renders identically to a real
    breach on the one column a reader is meant to treat as an alarm."""
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='a', cost_usd=6.08,
        started_at=_at(hours=1), completed_at=_at(hours=1),
    )

    spend = _spend(runs_db, ceiling_usd=None)

    assert spend.total_usd == pytest.approx(6.08)
    assert spend.ceiling_usd is None
    assert spend.headroom_usd is None
    assert spend.at_or_over_ceiling is None


@pytest.mark.parametrize(
    ('cost_usd', 'expected'),
    [(150.0, True), (149.99, False)],
)
def test_the_ceiling_flag_is_at_or_above_not_strictly_above(runs_db, cost_usd, expected):
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='a', cost_usd=cost_usd,
        started_at=_at(hours=1), completed_at=_at(hours=1),
    )

    spend = _spend(runs_db)

    assert spend.at_or_over_ceiling is expected
    assert spend.headroom_usd == pytest.approx(150.0 - cost_usd)


def test_observed_roles_within_the_allowlist_leave_unexpected_empty(runs_db):
    runs_db.seed_invocation(
        model=FABLE, role='merger', task_id='a', cost_usd=6.08,
        started_at=_at(hours=1), completed_at=_at(hours=1),
    )
    runs_db.seed_invocation(
        model=FABLE, role='steward', task_id='b', cost_usd=1.93,
        started_at=_at(hours=2), completed_at=_at(hours=2),
    )
    runs_db.seed_invocation(
        model=FABLE, role='steward', task_id='c', cost_usd=1.93,
        started_at=_at(hours=3), completed_at=_at(hours=3),
    )

    containment = audit_model_admission.roles_on_model(
        runs_db, model=FABLE, since=APPLY, expected_roles=('merger', 'steward'),
    )

    assert containment.unexpected_roles == ()
    assert {r.role: (r.count, r.total_usd) for r in containment.by_role} == {
        'merger': (1, pytest.approx(6.08)),
        'steward': (2, pytest.approx(3.86)),
    }


def test_a_role_outside_the_allowlist_is_named_in_unexpected_roles(runs_db):
    """The ladder-containment regression that dark-factory-orchestrator.yaml's
    "DELIBERATE DEVIATION from P4-06's 'ladder top = fable'" comment — the one
    guarding routing.ladder — exists to prevent: the ladder was left unchanged
    so a "+1" retry-tier-up cannot route an implementer to Fable."""
    runs_db.seed_invocation(
        model=FABLE, role='implementer', task_id='a', cost_usd=4.0,
        started_at=_at(hours=1), completed_at=_at(hours=1),
    )

    containment = audit_model_admission.roles_on_model(
        runs_db, model=FABLE, since=APPLY, expected_roles=('merger', 'steward'),
    )

    assert containment.unexpected_roles == ('implementer',)


def test_an_expected_role_with_no_runs_is_a_visible_zero_not_a_missing_line(runs_db):
    """"The merger never ran on Fable at all" is the loudest possible check-6
    finding, and an omitted row would render it as silence."""
    runs_db.seed_invocation(
        model=FABLE, role='steward', task_id='b', cost_usd=1.93,
        started_at=_at(hours=2), completed_at=_at(hours=2),
    )

    containment = audit_model_admission.roles_on_model(
        runs_db, model=FABLE, since=APPLY, expected_roles=('merger', 'steward'),
    )

    assert [(r.role, r.count) for r in containment.by_role] == [('merger', 0), ('steward', 1)]


# --- one invocations row per attempt (S20 ζ) ---


def test_the_attempts_of_one_merger_invocation_are_one_run_costing_every_attempt(
    runs_db, runs_db_path, save_invocation_attempts,
):
    """Spend adds the discarded attempts; every count and the run list keep the returned one.

    The run's cost is every attempt's, so section 2's records add up to
    section 5's spend; its duration is the returned attempt's own.
    """
    save_invocation_attempts(
        runs_db_path, model=FABLE, task_id='4377', invocation_id='inv-4377', attempts=(
            (0.5, _at(hours=2), _at(hours=2, minutes=5)),
            (0.25, _at(hours=2, minutes=10), _at(hours=2, minutes=15)),
            (1.25, _at(hours=2, minutes=20), _at(hours=2, minutes=30)),
        ),
    )
    runs_db.seed_event(
        _at(hours=2, minutes=30), 'invocation_end', task_id='4377', role='merger',
        data=_invocation_end_payload(turns=45, model=FABLE),
    )
    runs_db.seed_event(
        _at(hours=2, minutes=40), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(branch='4377', state='done', merge_sha='d411f107'),
    )

    spend = _spend(runs_db)
    containment = audit_model_admission.roles_on_model(
        runs_db, model=FABLE, since=APPLY, expected_roles=('merger',),
    )
    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert spend.invocation_count == 1
    assert spend.total_usd == pytest.approx(2.0)
    assert {r.role: (r.count, r.total_usd) for r in containment.by_role} == {
        'merger': (1, pytest.approx(2.0)),
    }
    assert len(rows) == 1
    run = rows[0]
    assert run.started_at == _at(hours=2, minutes=20)
    assert run.cost_usd == pytest.approx(2.0)
    assert sum(r.cost_usd for r in rows) == pytest.approx(spend.total_usd)
    assert run.duration_ms == 600_000
    assert run.turns == 45
    assert run.merge_outcome is not None
    assert run.merge_outcome.state == 'done'
    assert run.merge_outcome.merge_sha == 'd411f107'


def test_a_later_merger_runs_discarded_attempt_still_ends_this_runs_window(
    runs_db, runs_db_path, save_invocation_attempts,
):
    """A later merger run took the task over when its FIRST attempt started.

    Its discarded attempt may have done the work behind a merge finalized before
    its returned attempt began, so that merge must not be lent to the audited
    run: the error this audit must never make (see the test above on a later
    merger on another model).
    """
    save_invocation_attempts(
        runs_db_path, model=FABLE, task_id='4377', invocation_id=None, attempts=(
            (6.08, _at(hours=2), _at(hours=2, minutes=30)),
        ),
    )
    runs_db.seed_event(
        _at(hours=2, minutes=40), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(
            branch='4377', state='blocked', reason='merge conflict', generation=1,
        ),
    )
    save_invocation_attempts(
        runs_db_path, model='opus', task_id='4377', invocation_id='inv-opus', attempts=(
            (0.4, _at(hours=3), _at(hours=3, minutes=25)),
            (2.0, _at(hours=4), _at(hours=4, minutes=30)),
        ),
    )
    runs_db.seed_event(
        _at(hours=3, minutes=30), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(
            branch='4377', state='done', merge_sha='d411f107', generation=2,
        ),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert len(rows) == 1
    outcome = rows[0].merge_outcome
    assert outcome is not None
    assert outcome.state == 'blocked'


def test_a_merge_finalized_before_this_runs_returned_attempt_is_still_its_own(
    runs_db, runs_db_path, save_invocation_attempts,
):
    """The mirror of the test above: this run's window opens at its FIRST attempt.

    That start already closes the earlier merger run's window, so a merge
    finalized between this run's first and returned attempts belongs to this
    run, never to no run at all.
    """
    save_invocation_attempts(
        runs_db_path, model='opus', task_id='4377', invocation_id=None, attempts=(
            (1.0, _at(hours=1), _at(hours=1, minutes=30)),
        ),
    )
    save_invocation_attempts(
        runs_db_path, model=FABLE, task_id='4377', invocation_id='inv-fable', attempts=(
            (0.5, _at(hours=2), _at(hours=2, minutes=25)),
            (1.5, _at(hours=3), _at(hours=3, minutes=30)),
        ),
    )
    runs_db.seed_event(
        _at(hours=2, minutes=40), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(branch='4377', state='done', merge_sha='d411f107'),
    )

    [earlier] = audit_model_admission.scan_invocations(runs_db, model='opus', since=APPLY)
    [run] = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert earlier.merge_outcome is None
    assert run.started_at == _at(hours=3)
    assert run.merge_outcome is not None
    assert run.merge_outcome.merge_sha == 'd411f107'


def test_single_shot_runs_without_an_invocation_id_keep_their_own_cost(
    runs_db, runs_db_path, save_invocation_attempts,
):
    """Rows with no invocation_id are each their own invocation, never pooled into one."""
    save_invocation_attempts(
        runs_db_path, model=FABLE, task_id='4377', invocation_id=None, attempts=(
            (0.75, _at(hours=2), _at(hours=2, minutes=5)),
        ),
    )
    save_invocation_attempts(
        runs_db_path, model=FABLE, task_id='4377', invocation_id=None, attempts=(
            (1.5, _at(hours=3), _at(hours=3, minutes=5)),
        ),
    )

    rows = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert [r.cost_usd for r in rows] == [pytest.approx(0.75), pytest.approx(1.5)]


# --- audit / render_markdown / render_json / main (report assembly and CLI) ---

WINDOW = (APPLY, APPLY + timedelta(hours=24))


@pytest.fixture
def live_shaped_db(runs_db):
    """A fixture seeded to mirror the shape actually observed post-D6-apply.

    One config-layer Fable merger dispatch that ran 45 turns and resolved a
    merge, and one policy-rule Fable steward dispatch at routing tier 1.
    """
    runs_db.seed_event(
        _at(hours=2), 'routing_decision', task_id='4377', role='merger',
        data=_routing_payload(role='merger', model=FABLE),
    )
    runs_db.seed_event(
        _at(days=1), 'routing_decision', task_id='4211', role='steward',
        data=_routing_payload(
            role='steward', model=FABLE, source_layer='policy_rule',
            rule_id='steward-retry-fable', routing_tier=1,
        ),
    )
    _fable_merger_run(runs_db, task_id='4377')
    runs_db.seed_event(
        _at(hours=2, minutes=30), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(branch='4377', state='done', merge_sha='d411f107'),
    )
    runs_db.seed_invocation(
        model=FABLE, role='steward', task_id='4211', cost_usd=3.86,
        duration_ms=90_000, started_at=_at(hours=19), completed_at=_at(hours=20),
    )
    runs_db.seed_event(
        _at(hours=3), 'service_restart', task_id='4319',
        data={'service': 'orchestrator', 'reason': 'fleet_redeploy'},
    )
    return runs_db


def _audit(conn, **overrides):
    kwargs = {
        'model': FABLE, 'since': APPLY, 'expected_roles': ('merger', 'steward'),
        'window': WINDOW, 'ceiling_usd': 150.0,
    }
    return audit_model_admission.audit(conn, **{**kwargs, **overrides})


def _row_cells(line):
    """A markdown table row's cells, split on UNESCAPED pipes only."""
    return [cell.strip() for cell in re.split(r'(?<!\\)\|', line.strip())[1:-1]]


def test_a_multi_line_piped_cell_stays_one_row_line_with_the_headers_cell_count():
    lines = audit_model_admission.markdown_table(
        ['state', 'detail'],
        [('blocked', 'first | line\n\nsecond line\n```\ncode | here\n```'), ('done', 'abc123')],
    )

    assert len(lines) == 4
    assert not any('\n' in line for line in lines)
    for line in (lines[0], lines[2], lines[3]):
        assert len(_row_cells(line)) == 2
    assert _row_cells(lines[2])[1] == r'first \| line second line ``` code \| here ```'
    assert lines[3] == '| done | abc123 |'


def test_the_markdown_body_carries_the_measured_values_not_a_summary(live_shaped_db):
    body = audit_model_admission.render_markdown(_audit(live_shaped_db))

    for token in (
        FABLE,                # the target model, named in the sections
        'config',             # the merger's source_layer
        'steward-retry-fable',  # the rule that matched
        '45',                 # turns, joined from invocation_end
        'done',               # the merge state resolved
        'd411f107',           # the merge sha
        '9.94',               # 6.08 + 3.86 spend in window
        '150',                # the ceiling it is measured against
    ):
        assert token in body, f'{token!r} missing from the rendered report'


def test_an_absent_ceiling_renders_as_a_dash_rather_than_as_a_breach(live_shaped_db):
    body = audit_model_admission.render_markdown(_audit(live_shaped_db, ceiling_usd=None))

    section = body.split('### 5.')[1].split('### 6.')[0]
    assert '| 2 | 9.94 | - | - | - |' in section


def _section_4_lines(conn):
    body = audit_model_admission.render_markdown(_audit(conn))
    return body.split('### 4.')[1].split('### 5.')[0].splitlines()


def test_section_4_renders_each_orchestrator_startup_and_the_first_startup_after_each_reload(
    runs_db,
):
    reload_ts, startup_ts = _at(minutes=17, seconds=35), _at(hours=2, minutes=56)
    _reload(runs_db, reload_ts, restart_required={SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE})
    runs_db.seed_run(run_id='run-b756e05f8ff0', started_at=_at(hours=-15))
    runs_db.seed_run(run_id='run-063e9795fcf6', started_at=startup_ts)
    runs_db.seed_run(run_id='run-5352d42ce5fa', started_at=_at(days=2, hours=5, minutes=48))

    lines = _section_4_lines(runs_db)

    assert f'| {startup_ts} | run-063e9795fcf6 |' in lines
    assert not any('run-b756e05f8ff0' in line for line in lines)
    assert (
        f'| {reload_ts} | {SCOPED_CAP_LEAF} | {startup_ts} | run-063e9795fcf6 |' in lines
    )


def test_a_reload_with_no_startup_after_it_renders_as_none_in_window(runs_db):
    reload_ts = _at(hours=1)
    _reload(runs_db, reload_ts, restart_required={SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE})

    lines = _section_4_lines(runs_db)

    assert f'| {reload_ts} | {SCOPED_CAP_LEAF} | none in window | - |' in lines


def test_a_reload_with_two_restart_required_leaves_renders_them_in_one_cell(runs_db):
    reload_ts = _at(hours=1)
    _reload(runs_db, reload_ts, restart_required={
        'max_concurrent_tasks': {'old': 8, 'new': 10},
        SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE,
    })

    lines = _section_4_lines(runs_db)

    assert (
        f'| {reload_ts} | max_concurrent_tasks, {SCOPED_CAP_LEAF} | none in window | - |'
        in lines
    )


def test_section_4_still_renders_the_service_restart_table_beside_the_startups(runs_db):
    runs_db.seed_event(
        _at(hours=3), 'service_restart',
        data={'service': 'fused-memory', 'reason': 'post_merge_fused_memory_code_change'},
    )
    runs_db.seed_run(run_id='run-063e9795fcf6', started_at=_at(hours=2, minutes=56))

    lines = _section_4_lines(runs_db)

    assert f'| {_at(hours=3)} | fused-memory | post_merge_fused_memory_code_change |' in lines
    assert f'| {_at(hours=2, minutes=56)} | run-063e9795fcf6 |' in lines


def test_render_json_round_trips_to_one_key_per_section(live_shaped_db):
    payload = json.loads(audit_model_admission.render_json(_audit(live_shaped_db)))

    assert set(payload) == {
        'meta', 'routing_decisions', 'invocations', 'tier_escalation',
        'scoped_cap', 'spend', 'role_containment',
    }
    assert payload['meta']['model'] == FABLE
    assert payload['invocations'][0]['turns'] == 45
    assert {'subtype', 'escalation_id', 'routing_tier', 'dispatch_max_turns'} <= set(
        payload['invocations'][0]
    )


def test_render_json_carries_startups_and_reloads_under_scoped_cap(live_shaped_db):
    _reload(
        live_shaped_db, _at(minutes=17, seconds=35),
        restart_required={SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE},
    )
    live_shaped_db.seed_run(run_id='run-063e9795fcf6', started_at=_at(hours=2, minutes=56))

    payload = json.loads(audit_model_admission.render_json(_audit(live_shaped_db)))

    assert set(payload) == {
        'meta', 'routing_decisions', 'invocations', 'tier_escalation',
        'scoped_cap', 'spend', 'role_containment',
    }
    scoped_cap = payload['scoped_cap']
    assert scoped_cap['orchestrator_startups'][0]['run_id'] == 'run-063e9795fcf6'
    reload = scoped_cap['restart_required_reloads'][0]
    assert reload['leaves'] == [SCOPED_CAP_LEAF]
    assert reload['first_startup_after']['run_id'] == 'run-063e9795fcf6'


def _section_1(conn):
    body = audit_model_admission.render_markdown(_audit(conn))
    return body.split('### 1.')[1].split('### 2.')[0]


def _rejection_rows(section):
    lines = section.splitlines()
    header = next(i for i, line in enumerate(lines) if '| refused model |' in line)
    columns = _row_cells(lines[header])
    return [
        dict(zip(columns, _row_cells(line), strict=True))
        for line in lines[header + 2:] if line.startswith('|')
    ]


def test_section_1_names_the_refused_model_and_marks_a_legacy_row_unattributed(runs_db):
    runs_db.seed_event(
        _at(hours=1), 'routing_decision', task_id='4540', role='merger',
        data=_routing_payload(
            role='merger', model='opus',
            rejections=[_refused(RejectionReason.CEILING_EXHAUSTED)],
        ),
    )
    runs_db.seed_event(
        _at(hours=2), 'routing_decision', task_id='4541', role='merger',
        data=_legacy_routing_payload(
            role='merger', model='opus', rejected=['config:model-not-in-allowlist'],
        ),
    )

    section = _section_1(runs_db)

    structured, legacy = _rejection_rows(section)
    assert structured['task'] == '4540'
    assert structured['rejections'] == 'config:model-ceiling-exhausted'
    assert structured['refused model'] == FABLE
    assert legacy['task'] == '4541'
    assert legacy['refused model'] == audit_model_admission.UNATTRIBUTED_LEGACY
    assert 'Legacy rows: 1 ' in section
    assert 'undecodable rejection entries: 0' in section


def test_render_json_carries_legacy_rows_and_each_rejection_as_its_three_fields(runs_db):
    runs_db.seed_event(
        _at(hours=1), 'routing_decision', task_id='4542', role='merger',
        data=_routing_payload(
            role='merger', model='opus',
            rejections=[_refused(RejectionReason.CEILING_EXHAUSTED)],
        ),
    )
    runs_db.seed_event(
        _at(hours=2), 'routing_decision', task_id='4543', role='merger',
        data=_legacy_routing_payload(role='merger', model=FABLE),
    )

    routing = json.loads(audit_model_admission.render_json(_audit(runs_db)))['routing_decisions']

    assert routing['legacy_rows'] == 1
    assert routing['undecodable_entries'] == 0
    [rejection] = routing['rejections']
    assert rejection['legacy'] is False
    assert rejection['rejections'] == [
        {'layer': 'config', 'reason': 'model-ceiling-exhausted', 'model': FABLE},
    ]


def test_main_attributes_a_structured_rejection_to_the_audited_model(
    runs_db_path, runs_db, capsys
):
    runs_db.seed_event(
        _at(hours=1), 'routing_decision', task_id='4544', role='merger',
        data=_routing_payload(
            role='merger', model='opus',
            rejections=[
                _refused(RejectionReason.CEILING_EXHAUSTED),
                _refused(RejectionReason.CAPACITY_EXHAUSTED, model='sonnet'),
            ],
        ),
    )

    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger',
        '--since', APPLY.isoformat(), '--runs-db', str(runs_db_path), '--format', 'json',
    ])

    [rejection] = json.loads(capsys.readouterr().out)['routing_decisions']['rejections']
    assert rejection['task_id'] == '4544'
    assert rejection['rejections'] == [
        {'layer': 'config', 'reason': 'model-ceiling-exhausted', 'model': FABLE},
    ]


def _tier_section(result):
    return json.loads(audit_model_admission.render_json(result))['tier_escalation']


def test_a_tier_escalation_that_never_happened_does_not_render_as_one(runs_db):
    """Absence is not failure — but the two must not render identically, or a
    reader cannot tell "the rule never got a chance" from "the rule matched".

    Both audits read the SAME store, taken before and after the tier-1 dispatch
    is seeded: audit() is a pure read, so ordering the seeding is what keeps the
    two cases independent without needing two databases.
    """
    runs_db.seed_event(
        _at(hours=2), 'routing_decision', task_id='4377', role='merger',
        data=_routing_payload(role='merger', model=FABLE),
    )
    never = _audit(runs_db)

    runs_db.seed_event(
        _at(days=1), 'routing_decision', task_id='4211', role='steward',
        data=_routing_payload(
            role='steward', model=FABLE, source_layer='policy_rule',
            rule_id='steward-retry-fable', routing_tier=1,
        ),
    )
    exercised = _audit(runs_db)

    assert exercised.tier_escalations and not never.tier_escalations
    assert _tier_section(exercised)['exercised'] is True
    assert _tier_section(never)['exercised'] is False
    assert 'steward-retry-fable' in audit_model_admission.render_markdown(exercised)
    assert 'steward-retry-fable' not in audit_model_admission.render_markdown(never)


def test_main_emits_parseable_json_and_exits_zero(runs_db_path, live_shaped_db, capsys):
    exit_code = audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(), '--window', '24h', '--ceiling', '150',
        '--runs-db', str(runs_db_path), '--format', 'json',
    ])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['meta']['model'] == FABLE
    assert [r['role'] for r in payload['invocations']] == ['merger', 'steward']


def test_main_without_a_ceiling_reports_no_ceiling_rather_than_a_zero_one(
    runs_db_path, live_shaped_db, capsys
):
    """--ceiling is the flag most likely to be forgotten on task 5441's re-run."""
    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(), '--runs-db', str(runs_db_path), '--format', 'json',
    ])

    spend = json.loads(capsys.readouterr().out)['spend']
    assert spend['ceiling_usd'] is None
    assert spend['headroom_usd'] is None
    assert spend['at_or_over_ceiling'] is None


@pytest.fixture
def host_tz_is_not_utc(monkeypatch):
    """Pin the process's local zone to a non-UTC one for the duration of a test.

    Without this, "naive means UTC" is unfalsifiable on a UTC host: reading a
    naive bound as local time would be indistinguishable from reading it as
    UTC, and the assertion would pass against either implementation.
    """
    monkeypatch.setenv('TZ', 'America/New_York')
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def test_a_naive_since_is_read_as_utc_not_as_host_local_time(host_tz_is_not_utc):
    """The store is UTC throughout and these values are used directly as SQL
    comparands, so shifting a hand-typed bound by the host's offset would move
    the whole window silently."""
    parsed = audit_model_admission.parse_moment('2026-09-12T06:43:16')

    assert parsed.isoformat() == '2026-09-12T06:43:16+00:00'
    assert parsed == APPLY


def test_an_offset_bearing_since_is_converted_to_the_same_utc_instant():
    """The apply commit is stamped +01:00; the report's --since is its UTC
    equivalent, and both spellings must resolve to one instant."""
    parsed = audit_model_admission.parse_moment('2026-09-12T07:43:16+01:00')

    assert parsed.isoformat() == '2026-09-12T06:43:16+00:00'
    assert parsed.utcoffset() == timedelta(0)


@pytest.mark.parametrize('spec', ['yesterday', '2026-13-01T00:00:00', ''])
def test_a_junk_since_is_rejected_by_the_argument_parser(spec):
    with pytest.raises(argparse.ArgumentTypeError):
        audit_model_admission.parse_moment(spec)


@pytest.mark.parametrize(
    ('spec', 'expected'),
    [('merger=600', ('merger', 600)), ('reviewer=1200', ('reviewer', 1200))],
)
def test_a_role_ceiling_spec_parses_to_a_role_and_its_seconds(spec, expected):
    assert audit_model_admission._parse_role_ceiling(spec) == expected


@pytest.mark.parametrize(
    'spec', ['merger', 'merger=', '=600', 'merger=0', 'merger=-1', 'merger=10m'],
)
def test_a_malformed_role_ceiling_spec_is_rejected_at_the_boundary(spec):
    """`merger=0` in particular: accepted, it would flag every merger run as
    at-or-over its ceiling, since the comparison is at-or-above."""
    with pytest.raises(argparse.ArgumentTypeError):
        audit_model_admission._parse_role_ceiling(spec)


def test_the_role_ceiling_flag_binds_and_leaves_the_other_defaults_standing(
    runs_db_path, live_shaped_db, capsys
):
    """The flat-ceiling mapping is a real CLI dimension, not a test-only seam:
    a future admission on a role whose timeouts.<role> differs is auditable
    without editing the module."""
    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(), '--runs-db', str(runs_db_path),
        '--role-ceiling', 'steward=60', '--format', 'json',
    ])

    rows = {r['role']: r for r in json.loads(capsys.readouterr().out)['invocations']}
    assert rows['steward']['at_or_over_flat_role_ceiling'] is True   # 90 s run, 60 s limit
    assert rows['merger']['at_or_over_flat_role_ceiling'] is False   # default 600 s stands


def test_main_leaves_the_store_byte_for_byte_unchanged(runs_db_path, live_shaped_db, capsys):
    before = (runs_db_path.read_bytes(), runs_db_path.stat().st_mtime_ns)

    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(), '--runs-db', str(runs_db_path),
    ])
    capsys.readouterr()

    assert (runs_db_path.read_bytes(), runs_db_path.stat().st_mtime_ns) == before


def test_the_connection_factory_refuses_a_write(runs_db_path):
    conn = audit_model_admission.connect_ro(runs_db_path)
    try:
        with pytest.raises(sqlite3.OperationalError):
            conn.execute(
                "INSERT INTO events (timestamp, run_id, event_type) VALUES ('t', 'r', 'e')"
            )
    finally:
        conn.close()


# --- until: every scan's HALF-OPEN upper bound, for a reproducible re-run ---

UNTIL = APPLY + timedelta(hours=12)


def test_routing_decisions_at_or_after_until_are_excluded_from_both_halves(runs_db):
    for hours, task_id in ((11, '4600'), (12, '4601'), (13, '4602')):
        runs_db.seed_event(
            _at(hours=hours), 'routing_decision', task_id=task_id, role='merger',
            data=_routing_payload(role='merger', model=FABLE),
        )
        runs_db.seed_event(
            _at(hours=hours), 'routing_decision', task_id=task_id, role='implementer',
            data=_routing_payload(
                role='implementer', model='opus',
                rejections=[_refused(RejectionReason.NOT_IN_ALLOWLIST)],
            ),
        )

    bounded = audit_model_admission.scan_routing_decisions(
        runs_db, model=FABLE, since=APPLY, until=UNTIL,
    )
    open_ended = audit_model_admission.scan_routing_decisions(
        runs_db, model=FABLE, since=APPLY, until=None,
    )

    assert [s.task_id for s in bounded.selections] == ['4600']
    assert [r.task_id for r in bounded.rejections] == ['4600']
    assert [s.task_id for s in open_ended.selections] == ['4600', '4601', '4602']
    assert [r.task_id for r in open_ended.rejections] == ['4600', '4601', '4602']


def test_a_run_completed_at_or_after_until_is_excluded(runs_db):
    for hours, task_id in ((11, 'a'), (12, 'b'), (13, 'c')):
        runs_db.seed_invocation(
            model=FABLE, role='merger', task_id=task_id,
            started_at=_at(hours=hours - 1), completed_at=_at(hours=hours),
        )

    rows = audit_model_admission.scan_invocations(
        runs_db, model=FABLE, since=APPLY, until=UNTIL,
    )

    assert [r.task_id for r in rows] == ['a']


def test_a_merge_finalized_at_or_after_until_is_not_attributed(runs_db):
    """A re-run on a later day must reproduce the same table: the merge that
    lands after the window closes is not this window's outcome."""
    _fable_merger_run(runs_db, task_id='4377')  # completes at +2h02
    runs_db.seed_event(
        _at(hours=12), 'merge_finalized', task_id='4377',
        data=_merge_finalized_payload(branch='4377', state='done', merge_sha='d411f107'),
    )

    bounded = audit_model_admission.scan_invocations(
        runs_db, model=FABLE, since=APPLY, until=UNTIL,
    )
    open_ended = audit_model_admission.scan_invocations(runs_db, model=FABLE, since=APPLY)

    assert bounded[0].merge_outcome is None
    assert open_ended[0].merge_outcome is not None
    assert open_ended[0].merge_outcome.state == 'done'


def test_cap_hits_and_restarts_at_or_after_until_are_excluded(runs_db):
    for hours, account in ((11, 'max-b'), (12, 'max-c')):
        runs_db.seed_account_event(
            account_name=account, event_type='cap_hit', created_at=_at(hours=hours),
            details={'reason': 'limit', 'scope': FABLE},
        )
        runs_db.seed_account_event(
            account_name=account, event_type='cap_hit', created_at=_at(hours=hours),
            details={'reason': 'limit'},
        )
    runs_db.seed_event(
        _at(hours=11), 'service_restart',
        data={'service': 'orchestrator', 'reason': 'fleet_redeploy'},
    )
    runs_db.seed_event(
        _at(hours=12), 'service_restart',
        data={'service': 'dashboard', 'reason': 'post_merge_dashboard_code_change'},
    )

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY, until=UNTIL)

    assert [h.account_name for h in scan.scoped_hits] == ['max-b']
    assert scan.unscoped_cap_hit_count == 1
    assert [r.service for r in scan.restarts] == ['orchestrator']


def test_orchestrator_startups_are_half_open_on_since_and_until(runs_db):
    runs_db.seed_run(run_id='run-at-since', started_at=_at())
    runs_db.seed_run(run_id='run-inside', started_at=_at(hours=11))
    runs_db.seed_run(run_id='run-at-until', started_at=UNTIL.isoformat())

    bounded = audit_model_admission.scan_scoped_cap(
        runs_db, model=FABLE, since=APPLY, until=UNTIL,
    )
    open_ended = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert [s.run_id for s in bounded.orchestrator_startups] == ['run-at-since', 'run-inside']
    assert [s.run_id for s in open_ended.orchestrator_startups] == [
        'run-at-since', 'run-inside', 'run-at-until',
    ]


def test_a_startup_at_or_after_until_is_not_credited(runs_db):
    """A re-run over a fixed --until must reproduce the same table; the later
    startup shows up by re-running with a later --until."""
    _reload(runs_db, _at(hours=1), restart_required={SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE})
    runs_db.seed_run(run_id='run-at-until', started_at=UNTIL.isoformat())

    bounded = audit_model_admission.scan_scoped_cap(
        runs_db, model=FABLE, since=APPLY, until=UNTIL,
    )
    open_ended = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY)

    assert [r.first_startup_after for r in bounded.restart_required_reloads] == [None]
    assert [r.first_startup_after for r in open_ended.restart_required_reloads] == [
        audit_model_admission.OrchestratorStartup(
            started_at=UNTIL.isoformat(), run_id='run-at-until',
        ),
    ]


def test_reloads_before_since_and_at_or_after_until_are_excluded(runs_db):
    for timestamp in (_at(hours=-1), _at(hours=11), UNTIL.isoformat()):
        _reload(runs_db, timestamp, restart_required={SCOPED_CAP_LEAF: SCOPED_CAP_CHANGE})

    scan = audit_model_admission.scan_scoped_cap(runs_db, model=FABLE, since=APPLY, until=UNTIL)

    assert [r.timestamp for r in scan.restart_required_reloads] == [_at(hours=11)]


def test_roles_on_model_does_not_count_runs_completed_at_or_after_until(runs_db):
    for hours, role in ((11, 'merger'), (12, 'steward'), (13, 'implementer')):
        runs_db.seed_invocation(
            model=FABLE, role=role, task_id=role, cost_usd=1.0,
            started_at=_at(hours=hours - 1), completed_at=_at(hours=hours),
        )

    containment = audit_model_admission.roles_on_model(
        runs_db, model=FABLE, since=APPLY, until=UNTIL, expected_roles=('merger', 'steward'),
    )

    assert [(r.role, r.count) for r in containment.by_role] == [('merger', 1), ('steward', 0)]
    assert containment.unexpected_roles == ()


def test_audit_threads_until_into_every_scan(live_shaped_db):
    """live_shaped_db's steward decision (+1d) and run (+20h) both fall after
    a +10h bound; its merger decision, run and restart all fall before it."""
    until = APPLY + timedelta(hours=10)
    live_shaped_db.seed_account_event(
        account_name='max-e', event_type='cap_hit', created_at=_at(hours=11),
        details={'reason': 'limit', 'scope': FABLE},
    )
    live_shaped_db.seed_run(run_id='run-before-until', started_at=_at(hours=3))
    live_shaped_db.seed_run(run_id='run-after-until', started_at=_at(hours=11))

    result = _audit(live_shaped_db, until=until)

    assert result.until == until.isoformat()
    assert [s.role for s in result.routing.selections] == ['merger']
    assert [r.role for r in result.invocations] == ['merger']
    assert result.scoped_cap.scoped_hits == ()
    assert [r.service for r in result.scoped_cap.restarts] == ['orchestrator']
    assert [s.run_id for s in result.scoped_cap.orchestrator_startups] == ['run-before-until']
    assert [(u.role, u.count) for u in result.containment.by_role] == [
        ('merger', 1), ('steward', 0),
    ]
    assert f'until {until.isoformat()}' in audit_model_admission.render_markdown(result)


def test_main_until_ends_the_spend_window_and_is_carried_in_meta(
    runs_db_path, live_shaped_db, capsys
):
    until = APPLY + timedelta(hours=10)

    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(), '--until', until.isoformat(), '--window', '24h',
        '--runs-db', str(runs_db_path), '--format', 'json',
    ])

    payload = json.loads(capsys.readouterr().out)
    assert payload['meta']['until'] == until.isoformat()
    assert payload['spend']['window_end'] == until.isoformat()
    assert payload['spend']['window_start'] == (until - timedelta(hours=24)).isoformat()
    assert [r['role'] for r in payload['invocations']] == ['merger']


def test_main_takes_a_dated_spend_window(runs_db_path, live_shaped_db, capsys):
    """The shared `<N>h | <N>d | <iso>..<iso>` grammar of scripts/_report_stats.py."""
    lo = datetime(2026, 9, 12, 0, 0, tzinfo=UTC)
    hi = datetime(2026, 9, 13, 0, 0, tzinfo=UTC)

    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(),
        '--window', f'{lo.isoformat()}..{hi.isoformat()}',
        '--runs-db', str(runs_db_path), '--format', 'json',
    ])

    spend = json.loads(capsys.readouterr().out)['spend']
    assert spend['window_start'] == lo.isoformat()
    assert spend['window_end'] == hi.isoformat()


def test_main_takes_an_hours_spend_window_ending_at_until(
    runs_db_path, live_shaped_db, capsys
):
    until = APPLY + timedelta(hours=10)

    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(), '--until', until.isoformat(), '--window', '6h',
        '--runs-db', str(runs_db_path), '--format', 'json',
    ])

    spend = json.loads(capsys.readouterr().out)['spend']
    assert spend['window_start'] == (until - timedelta(hours=6)).isoformat()
    assert spend['window_end'] == until.isoformat()


def test_main_rejects_a_malformed_window_with_a_usage_error(
    runs_db_path, live_shaped_db, capsys
):
    """'24' silently read as 24 hours would move the spend window without saying so."""
    with pytest.raises(SystemExit) as caught:
        audit_model_admission.main([
            '--model', FABLE, '--expect-roles', 'merger,steward',
            '--since', APPLY.isoformat(), '--window', '24',
            '--runs-db', str(runs_db_path), '--format', 'json',
        ])

    assert caught.value.code == 2
    assert "'24'" in capsys.readouterr().err


def test_main_without_until_still_ends_the_spend_window_now(
    runs_db_path, live_shaped_db, capsys
):
    audit_model_admission.main([
        '--model', FABLE, '--expect-roles', 'merger,steward',
        '--since', APPLY.isoformat(), '--window', '24h',
        '--runs-db', str(runs_db_path), '--format', 'json',
    ])

    payload = json.loads(capsys.readouterr().out)
    assert payload['meta']['until'] is None
    latest_seeded = APPLY + timedelta(days=1)  # the steward routing decision
    assert datetime.fromisoformat(payload['spend']['window_end']) >= latest_seeded


# --- InvocationRecord: kill subtype, linked escalation, dispatch tier and cap ---


def _run_with_end(conn, *, role, task_id, started_at, completed_at, end=None, model=FABLE):
    """Seed one run plus its invocation_end; *end* overrides payload keys."""
    conn.seed_invocation(
        model=model, role=role, task_id=task_id,
        started_at=started_at, completed_at=completed_at,
    )
    conn.seed_event(
        completed_at, 'invocation_end', task_id=task_id, role=role,
        data={**_invocation_end_payload(turns=12, model=model), **(end or {})},
    )


def _decision(conn, timestamp, *, task_id, role, routing_tier=0, max_turns=100, model=FABLE):
    conn.seed_event(
        timestamp, 'routing_decision', task_id=task_id, role=role,
        data=_routing_payload(
            role=role, model=model, routing_tier=routing_tier, max_turns=max_turns,
        ),
    )


def _only_run(conn, **kwargs):
    rows = audit_model_admission.scan_invocations(conn, model=FABLE, since=APPLY, **kwargs)
    assert len(rows) == 1
    return rows[0]


def test_a_turn_cap_kill_reports_the_end_events_subtype(runs_db):
    _run_with_end(
        runs_db, role='merger', task_id='4377',
        started_at=_at(hours=2), completed_at=_at(hours=3),
        end={'success': False, 'subtype': 'error_max_turns'},
    )

    run = _only_run(runs_db)

    assert run.subtype == 'error_max_turns'
    assert run.escalation_id is None  # a merger's end event names no escalation


def test_a_steward_run_reports_the_escalation_its_end_event_names(runs_db):
    _run_with_end(
        runs_db, role='steward', task_id='4377',
        started_at=_at(hours=2), completed_at=_at(hours=3),
        end={'escalation_id': 'esc-4377-10'},
    )

    assert _only_run(runs_db).escalation_id == 'esc-4377-10'


def test_a_run_with_no_end_event_and_no_decision_reports_none_for_all_four(runs_db):
    runs_db.seed_invocation(
        model=FABLE, role='steward', task_id='4377',
        started_at=_at(hours=2), completed_at=_at(hours=3),
    )

    run = _only_run(runs_db)

    assert (run.subtype, run.escalation_id, run.routing_tier, run.dispatch_max_turns) == (
        None, None, None, None,
    )


def test_a_steward_run_takes_tier_and_cap_from_its_last_decision_before_dispatch(runs_db):
    """The steward's decision is recorded BEFORE dispatch
    (routing_dispatch.py::resolve_and_record_route), so the last one at or
    before started_at is the run's own."""
    _decision(runs_db, _at(hours=1), task_id='4377', role='steward', routing_tier=0,
              max_turns=50)
    _decision(runs_db, _at(hours=2), task_id='4377', role='steward', routing_tier=1,
              max_turns=80)
    _run_with_end(
        runs_db, role='steward', task_id='4377',
        started_at=_at(hours=2, milliseconds=10), completed_at=_at(hours=3),
    )

    run = _only_run(runs_db)

    assert (run.routing_tier, run.dispatch_max_turns) == (1, 80)


@pytest.mark.parametrize(
    ('offset', 'role'),
    [
        ({'hours': 2, 'seconds': 5}, 'steward'),  # stamped after the run started
        ({'hours': 1}, 'merger'),                  # same task, another role
    ],
)
def test_a_decision_that_is_not_the_steward_runs_own_is_not_used(runs_db, offset, role):
    _decision(runs_db, _at(**offset), task_id='4377', role=role, routing_tier=1)
    _run_with_end(
        runs_db, role='steward', task_id='4377',
        started_at=_at(hours=2), completed_at=_at(hours=3),
    )

    run = _only_run(runs_db)

    assert (run.routing_tier, run.dispatch_max_turns) == (None, None)


def test_a_run_just_inside_since_finds_its_decision_stamped_before_since(runs_db):
    """The decision load is bounded by the matched runs, never by *since*."""
    _decision(runs_db, _at(seconds=-2), task_id='4377', role='steward', routing_tier=2,
              max_turns=100)
    _run_with_end(
        runs_db, role='steward', task_id='4377',
        started_at=_at(seconds=-1), completed_at=_at(minutes=3),
    )

    run = _only_run(runs_db)

    assert (run.routing_tier, run.dispatch_max_turns) == (2, 100)


def test_a_merger_run_takes_its_decision_recorded_just_after_completion(runs_db):
    """The merger's decision is recorded AFTER the run completes
    (workflow.py::TaskWorkflow._invoke emits it after invocation_end).
    The last decision before its start belongs to the PREVIOUS merger run
    on the task — here an opus run at the pre-D4 cap of 50."""
    _decision(runs_db, _at(hours=1), task_id='4259', role='merger', model='opus',
              routing_tier=0, max_turns=50)
    _run_with_end(
        runs_db, role='merger', task_id='4259',
        started_at=_at(hours=2), completed_at=_at(hours=2, minutes=13),
    )
    _decision(runs_db, _at(hours=2, minutes=13, milliseconds=10), task_id='4259',
              role='merger', routing_tier=1, max_turns=100)

    run = _only_run(runs_db)

    assert (run.routing_tier, run.dispatch_max_turns) == (1, 100)


def test_a_merger_run_without_its_own_decision_does_not_borrow_an_earlier_one(runs_db):
    _decision(runs_db, _at(hours=1), task_id='4259', role='merger', model='opus',
              max_turns=50)
    _run_with_end(
        runs_db, role='merger', task_id='4259',
        started_at=_at(hours=2), completed_at=_at(hours=2, minutes=13),
    )

    run = _only_run(runs_db)

    assert (run.routing_tier, run.dispatch_max_turns) == (None, None)


def test_a_merger_decision_recorded_just_after_until_is_still_joined(runs_db):
    """Like invocation_end, the post-completion decision is the run's OWN
    record, so bounding its load by *until* would drop it."""
    completed = UNTIL - timedelta(milliseconds=5)
    _run_with_end(
        runs_db, role='merger', task_id='4259',
        started_at=_at(hours=11), completed_at=completed.isoformat(),
    )
    _decision(runs_db, (completed + timedelta(milliseconds=15)).isoformat(),
              task_id='4259', role='merger', max_turns=100)

    run = _only_run(runs_db, until=UNTIL)

    assert run.dispatch_max_turns == 100


def test_the_invocations_section_renders_tier_and_subtype(runs_db):
    _run_with_end(
        runs_db, role='merger', task_id='4377',
        started_at=_at(hours=2), completed_at=_at(hours=3),
        end={'success': False, 'subtype': 'error_max_turns'},
    )
    _decision(runs_db, _at(hours=3, milliseconds=10), task_id='4377', role='merger',
              routing_tier=1)

    body = audit_model_admission.render_markdown(_audit(runs_db))

    section = body.split('### 2.')[1].split('### 3.')[0]
    assert '| tier | subtype |' in section
    assert '| 1 | error_max_turns |' in section


MULTI_LINE_REASON = '\n'.join([
    'Post-merge verification failed: ruff | pytest [category: test_failure]',
    '',
    'Failures: tests failed',
    '```',
    'FAILED scripts/tests/test_x.py::test_y | AssertionError',
    '```',
    'Re-run with -x',
])


def _merger_run_blocked_by(conn, reason):
    _fable_merger_run(conn, task_id='4782')
    conn.seed_event(
        _at(hours=2, minutes=30), 'merge_finalized', task_id='4782',
        data=_merge_finalized_payload(branch='4782', state='blocked', reason=reason),
    )


def test_a_multi_line_merge_reason_renders_as_one_table_row_with_its_first_line(runs_db):
    _merger_run_blocked_by(runs_db, MULTI_LINE_REASON)

    body = audit_model_admission.render_markdown(_audit(runs_db))

    section = body.split('### 2.')[1].split('### 3.')[0]
    rows = [line for line in section.splitlines() if line.startswith('|')]
    assert len(rows) == 3
    assert [line for line in section.splitlines()[1:] if line.strip()] == rows
    assert all(len(_row_cells(line)) == 14 for line in rows)
    assert _row_cells(rows[2])[-1] == (
        r'blocked (Post-merge verification failed: ruff \| pytest [category: test_failure]'
        ' \N{HORIZONTAL ELLIPSIS} +6 lines)'
    )
    assert 'AssertionError' not in body
    assert 'Re-run with -x' not in body
    assert not any(line.lstrip().startswith('```') for line in body.splitlines())


@pytest.mark.parametrize(('reason', 'cell'), [
    ('merge conflict in shared/', 'blocked (merge conflict in shared/)'),
    ('merge conflict in shared/\nsee the merge log',
     'blocked (merge conflict in shared/ \N{HORIZONTAL ELLIPSIS} +1 line)'),
    ('\n\n', 'blocked'),
])
def test_the_merge_cell_summarizes_a_reason_by_its_line_count(runs_db, reason, cell):
    _merger_run_blocked_by(runs_db, reason)

    body = audit_model_admission.render_markdown(_audit(runs_db))

    section = body.split('### 2.')[1].split('### 3.')[0]
    rows = [line for line in section.splitlines() if line.startswith('|')]
    assert _row_cells(rows[2])[-1] == cell


def test_render_json_keeps_the_full_multi_line_merge_reason(runs_db):
    _merger_run_blocked_by(runs_db, MULTI_LINE_REASON)

    payload = json.loads(audit_model_admission.render_json(_audit(runs_db)))

    assert payload['invocations'][0]['merge_outcome']['reason'] == MULTI_LINE_REASON
