"""Tests for shared/src/shared/session_trigger.py: the closed vocabulary of
what caused an agent session, and the invariants its values enforce at
construction and at read."""
from __future__ import annotations

import json

import pytest

from shared.session_trigger import (
    SITE_KINDS,
    SessionCause,
    SessionTrigger,
    SpawnSite,
    TriggerKind,
)

K = TriggerKind


def test_the_closed_vocabulary_is_exactly_what_the_spawn_sites_can_produce():
    assert frozenset().union(*SITE_KINDS.values()) == frozenset(TriggerKind)
    assert set(SITE_KINDS) == set(SpawnSite)
    assert all(SITE_KINDS[site] for site in SpawnSite)


VALID_CAUSES = [
    (K.FIRST_ATTEMPT, {}),
    (K.UNCLASSIFIED, {}),
    (K.TASK_VERIFY_RED, {}),
    (K.TASK_VERIFY_RED, {"event_id": 7}),
    (K.MERGE_RED, {"merge_request_id": "req-1", "event_id": 9}),
    (K.MERGE_RED, {"merge_request_id": "req-1"}),
    (K.REVIEW_ISSUES, {"review_cycle": 1}),
    (K.REVIEW_ISSUES, {"review_cycle": 2, "event_id": 11}),
    (K.ESCALATION, {"escalation_ids": ("esc-1",)}),
    (K.ESCALATION, {"escalation_ids": ("esc-1", "esc-2")}),
    (K.CONFLICT, {"event_id": 3}),
    (K.CONFLICT, {"merge_request_id": "req-2"}),
    (K.CONFLICT, {"event_id": 3, "merge_request_id": "req-2"}),
    (K.CONFLICT, {}),
]


@pytest.mark.parametrize(("kind", "refs"), VALID_CAUSES)
def test_a_cause_carrying_only_the_refs_its_kind_takes_is_built(kind, refs):
    cause = SessionCause(kind, **refs)

    assert cause.kind is kind
    for name, value in refs.items():
        assert getattr(cause, name) == value


INVALID_CAUSES = [
    (K.FIRST_ATTEMPT, {"event_id": 5}, "event_id", 5),
    (K.FIRST_ATTEMPT, {"escalation_ids": ("esc-1",)}, "escalation_ids", ("esc-1",)),
    (K.UNCLASSIFIED, {"review_cycle": 1}, "review_cycle", 1),
    (K.UNCLASSIFIED, {"merge_request_id": "req-1"}, "merge_request_id", "req-1"),
    (K.TASK_VERIFY_RED, {"merge_request_id": "req-1"}, "merge_request_id", "req-1"),
    (K.TASK_VERIFY_RED, {"review_cycle": 1}, "review_cycle", 1),
    (K.TASK_VERIFY_RED, {"event_id": 0}, "event_id", 0),
    (K.TASK_VERIFY_RED, {"event_id": True}, "event_id", True),
    (K.MERGE_RED, {"review_cycle": 1}, "review_cycle", 1),
    (K.MERGE_RED, {"escalation_ids": ("esc-1",)}, "escalation_ids", ("esc-1",)),
    (K.MERGE_RED, {"merge_request_id": ""}, "merge_request_id", ""),
    (K.REVIEW_ISSUES, {}, "review_cycle", None),
    (K.REVIEW_ISSUES, {"review_cycle": 0}, "review_cycle", 0),
    (K.REVIEW_ISSUES, {"review_cycle": 1, "merge_request_id": "req-1"}, "merge_request_id", "req-1"),
    (K.ESCALATION, {}, "escalation_ids", ()),
    (K.ESCALATION, {"escalation_ids": ("esc-1",), "event_id": 4}, "event_id", 4),
    (K.ESCALATION, {"escalation_ids": ("",)}, "escalation_ids", ("",)),
    (K.ESCALATION, {"escalation_ids": ("esc-1", "esc-1")}, "escalation_ids", ("esc-1", "esc-1")),
    (K.CONFLICT, {"review_cycle": 2}, "review_cycle", 2),
    (K.CONFLICT, {"escalation_ids": ("esc-1",)}, "escalation_ids", ("esc-1",)),
]


@pytest.mark.parametrize(("kind", "refs", "field", "value"), INVALID_CAUSES)
def test_a_cause_breaking_its_kinds_field_rule_names_kind_field_and_value(
    kind, refs, field, value
):
    with pytest.raises(ValueError) as caught:
        SessionCause(kind, **refs)

    message = str(caught.value)
    assert kind.value in message
    assert field in message
    assert repr(value) in message


def _untyped_cause(kind, **refs):
    """SessionCause built from refs whose static types the caller does not vouch for."""
    return SessionCause(kind, **refs)


def test_escalation_ids_given_as_a_list_are_held_as_a_tuple():
    cause = _untyped_cause(K.ESCALATION, escalation_ids=["esc-2", "esc-1"])

    assert cause.escalation_ids == ("esc-2", "esc-1")
    assert hash(cause) == hash(SessionCause(K.ESCALATION, escalation_ids=("esc-2", "esc-1")))


def test_escalation_ids_given_as_a_bare_str_are_refused():
    with pytest.raises(TypeError, match="esc-1"):
        _untyped_cause(K.ESCALATION, escalation_ids="esc-1")


@pytest.mark.parametrize(
    ("site", "cause"),
    [
        (SpawnSite.DEBUGGER, SessionCause(K.REVIEW_ISSUES, review_cycle=1)),
        (SpawnSite.STEWARD, SessionCause(K.FIRST_ATTEMPT)),
        (SpawnSite.MERGER_CONFLICT, SessionCause(K.UNCLASSIFIED)),
        (SpawnSite.IMPLEMENTER_ITERATION, SessionCause(K.TASK_VERIFY_RED, event_id=1)),
    ],
)
def test_a_trigger_refuses_a_kind_its_site_cannot_produce(site, cause):
    with pytest.raises(ValueError) as caught:
        SessionTrigger(cause, site)

    message = str(caught.value)
    assert site.value in message
    assert cause.kind.value in message
    for allowed in SITE_KINDS[site]:
        assert allowed.value in message


ONE_TRIGGER_PER_KIND = [
    SessionCause(K.FIRST_ATTEMPT).at(SpawnSite.ARCHITECT_PLAN),
    SessionCause(K.UNCLASSIFIED).at(SpawnSite.DRY_RUN_UNBLOCK),
    SessionCause(K.TASK_VERIFY_RED, event_id=42).at(SpawnSite.DEBUGGER),
    SessionCause(K.TASK_VERIFY_RED).at(SpawnSite.DEBUGGER),
    SessionCause(K.MERGE_RED, merge_request_id="req-1", event_id=8).at(SpawnSite.STEWARD),
    SessionCause(K.REVIEW_ISSUES, review_cycle=2, event_id=5).at(SpawnSite.ARCHITECT_REPLAN),
    SessionCause(K.REVIEW_ISSUES, review_cycle=3).at(SpawnSite.IMPLEMENTER_AMEND),
    SessionCause(K.ESCALATION, escalation_ids=("esc-1", "esc-2")).at(
        SpawnSite.IMPLEMENTER_ESCALATION_RESUME
    ),
    SessionCause(K.CONFLICT, merge_request_id="req-2").at(SpawnSite.MERGER_CONFLICT),
]


def test_the_round_trip_samples_cover_every_kind():
    assert {t.cause.kind for t in ONE_TRIGGER_PER_KIND} == set(TriggerKind)


@pytest.mark.parametrize("resumed_from", [None, "sess-abc"])
@pytest.mark.parametrize("trigger", ONE_TRIGGER_PER_KIND, ids=lambda t: t.site.value)
def test_a_trigger_round_trips_through_its_flat_json_payload(trigger, resumed_from):
    if resumed_from is not None:
        trigger = trigger.resumed(resumed_from)

    payload = trigger.to_event_data()

    assert set(payload) == {
        "kind",
        "site",
        "event_id",
        "escalation_ids",
        "merge_request_id",
        "review_cycle",
        "resumed_session_id",
    }
    assert isinstance(payload["escalation_ids"], list)
    assert json.loads(json.dumps(payload)) == payload
    assert SessionTrigger.from_event_data(json.loads(json.dumps(payload))) == trigger


def _payload(**overrides):
    base = SessionCause(K.FIRST_ATTEMPT).at(SpawnSite.ARCHITECT_PLAN).to_event_data()
    return {**base, **overrides}


@pytest.mark.parametrize(
    ("payload", "named"),
    [
        (_payload(kind="merge_failure"), "merge_failure"),
        (_payload(site="deep_reviewer"), "deep_reviewer"),
        (_payload(event_id=3), "event_id"),
        (_payload(kind="review_issues", review_cycle=0), "review_cycle"),
        (_payload(site="debugger"), "debugger"),
        ({k: v for k, v in _payload().items() if k != "kind"}, "kind"),
        (_payload(cause="first_attempt"), "cause"),
        (_payload(escalation_ids=""), "escalation_ids"),
        (_payload(escalation_ids=0), "escalation_ids"),
        (_payload(escalation_ids={}), "escalation_ids"),
        (_payload(escalation_ids=False), "escalation_ids"),
    ],
)
def test_a_read_enforces_the_same_invariants_as_construction(payload, named):
    with pytest.raises(ValueError, match=named):
        SessionTrigger.from_event_data(payload)


def test_resumed_keeps_cause_and_site_and_names_the_resumed_session():
    trigger = SessionCause(K.TASK_VERIFY_RED, event_id=4).at(SpawnSite.DEBUGGER)

    resumed = trigger.resumed("sess-1")

    assert resumed.cause == trigger.cause
    assert resumed.site is trigger.site
    assert resumed.resumed_session_id == "sess-1"
    assert trigger.resumed_session_id is None


def test_resumed_refuses_an_empty_session_id():
    trigger = SessionCause(K.FIRST_ATTEMPT).at(SpawnSite.REVIEWER)

    with pytest.raises(ValueError, match="resumed_session_id"):
        trigger.resumed("")


def test_at_builds_the_trigger_of_that_cause_at_that_site():
    cause = SessionCause(K.REVIEW_ISSUES, review_cycle=1)

    assert cause.at(SpawnSite.IMPLEMENTER_ITERATION) == SessionTrigger(
        cause, SpawnSite.IMPLEMENTER_ITERATION
    )


@pytest.mark.parametrize("trigger", ONE_TRIGGER_PER_KIND, ids=lambda t: t.site.value)
def test_a_cause_round_trips_through_the_cause_keys_of_its_trigger_payload(trigger):
    payload = trigger.cause.to_event_data()

    assert payload == {
        k: v for k, v in trigger.to_event_data().items() if k not in ("site", "resumed_session_id")
    }
    assert SessionCause.from_event_data(json.loads(json.dumps(payload))) == trigger.cause


@pytest.mark.parametrize(
    ("payload", "named"),
    [
        ({"kind": "merge_failure"}, "merge_failure"),
        ({"kind": "first_attempt", "site": "architect_plan"}, "site"),
        ({"kind": "review_issues"}, "review_cycle"),
        ({}, "kind"),
    ],
)
def test_a_cause_read_enforces_the_same_invariants_as_construction(payload, named):
    with pytest.raises(ValueError, match=named):
        SessionCause.from_event_data(payload)
