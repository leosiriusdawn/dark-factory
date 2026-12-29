"""Tests for the outcome vocabulary of ``merge_lane/worker.py::reconcile_landed_row`` (task 6587).

Every disposition declares whether it blocks dispatch and whether it settles a
recovered landing. The table below states both decisions a second time, so a
new member fails here until someone decides them on purpose.
"""

from __future__ import annotations

from orchestrator.merge_lane.landed_disposition import (
    LANDED_RECONCILE_ERRORS,
    LandedDisposition,
    format_landed_counts,
    zeroed_landed_counts,
)

# value -> (blocks_dispatch, settles_landing)
POLICY: dict[str, tuple[bool, bool]] = {
    'pruned_not_landed': (False, False),
    'marked_done': (True, True),
    'already_done_pruned': (True, True),
    'skipped': (True, False),
    'stale_conflict': (True, False),
    'pruned_stale_evidence': (False, False),
    'delivered_checks_withheld': (False, False),
    'skipped_parked': (True, True),
}


def test_every_member_is_in_the_policy_table() -> None:
    assert {member.value for member in LandedDisposition} == set(POLICY)


def test_each_member_states_the_tabled_decisions() -> None:
    for member in LandedDisposition:
        blocks_dispatch, settles_landing = POLICY[member.value]
        assert member.blocks_dispatch is blocks_dispatch, member
        assert member.settles_landing is settles_landing, member


def test_a_member_is_its_wire_string() -> None:
    assert LandedDisposition('skipped_parked') is LandedDisposition.SKIPPED_PARKED
    assert LandedDisposition.SKIPPED_PARKED == 'skipped_parked'
    assert f'{LandedDisposition.SKIPPED_PARKED}' == 'skipped_parked'


def test_zeroed_counts_hold_every_member_and_the_errors_key_at_zero() -> None:
    counts = zeroed_landed_counts()
    assert set(counts) == {*LandedDisposition, LANDED_RECONCILE_ERRORS}
    assert LANDED_RECONCILE_ERRORS == 'errors'
    assert all(value == 0 for value in counts.values())


def test_zeroed_counts_are_a_fresh_dict_each_call() -> None:
    first = zeroed_landed_counts()
    first[LandedDisposition.MARKED_DONE] += 1
    assert zeroed_landed_counts()[LandedDisposition.MARKED_DONE] == 0


def test_format_reads_an_absent_key_as_zero() -> None:
    line = format_landed_counts({'marked_done': 1})
    for fragment in ('marked_done=1', 'skipped_parked=0', 'pruned_stale_evidence=0', 'errors=0'):
        assert fragment in line.split(), fragment


def test_format_names_every_vocabulary_key_exactly_once() -> None:
    names = [item.split('=', 1)[0] for item in format_landed_counts({}).split()]
    assert sorted(names) == sorted(str(key) for key in zeroed_landed_counts())


def test_format_accepts_counts_keyed_by_members() -> None:
    line = format_landed_counts({LandedDisposition.SKIPPED_PARKED: 2})
    assert 'skipped_parked=2' in line.split()
