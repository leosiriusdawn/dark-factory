"""Contract tests for the shared ``_usage_gate_test_helpers`` module.

Locks the runtime behaviour of the extracted usage-gate test helpers
(``make_gate`` / ``make_mock_cost_store`` / ``set_scope_cap`` /
``scripted_invoke`` / ``cap_result`` / ``cap_banner`` / ``ok_result`` /
``park_records`` / ``SCOPE``) so the
dedup refactor across the scope + cap-retry suites cannot silently drift
their construction semantics. Runtime-behaviour assertions only.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from _usage_gate_test_helpers import (
    GATE_LOGGER,
    PARK_EVENT,
    SCOPE,
    cap_banner,
    cap_result,
    make_gate,
    make_mock_cost_store,
    observed_reset,
    ok_result,
    park_records,
    scripted_invoke,
    set_scope_cap,
)

from shared.account_state import ScopeCap
from shared.cli_result import AgentResult
from shared.invocation_outcome import CapHit, InvocationOutcome, classify_invocation
from shared.testing import observe_alone, snapshot_of


def test_make_gate_defaults_wait_for_reset_false_and_single_account():
    gate = make_gate(['a'])
    assert gate._config.wait_for_reset is False
    assert len(gate._accounts) == 1


def test_make_gate_threads_cost_store():
    sentinel = object()
    gate = make_gate(['a'], cost_store=sentinel)
    assert gate._cost_store is sentinel


def test_make_mock_cost_store_exposes_async_hooks():
    store = make_mock_cost_store()
    assert isinstance(store.save_account_event, AsyncMock)
    assert isinstance(store.save_invocation, AsyncMock)


def test_set_scope_cap_installs_capped_overlay():
    assert SCOPE == 'claude-fable-5'
    gate = make_gate(['a'])
    acct = gate._accounts[0]
    sc = set_scope_cap(acct)
    assert isinstance(sc, ScopeCap)
    assert acct.scope_caps[SCOPE].capped is True


async def test_scripted_invoke_yields_in_order_and_records_calls():
    r_ok = ok_result()
    r_cap = cap_result('x')
    si = scripted_invoke(r_ok, r_cap)
    first = await si(model='m')
    second = await si(model='m')
    assert first is r_ok
    assert second is r_cap
    assert si.calls == [{'model': 'm'}, {'model': 'm'}]


def test_cap_result_shape():
    r = cap_result('x')
    assert isinstance(r, AgentResult)
    assert r.success is False
    assert r.stderr == 'x'


def test_ok_result_shape():
    r = ok_result()
    assert isinstance(r, AgentResult)
    assert r.success is True
    assert r.output == 'complete'


# ── cap_banner: the kit's one owner of the test-side cap banner text ────────


def _classified(stderr: str) -> InvocationOutcome:
    """Classify *stderr* the way the gate's observe does (strict confirm)."""
    return classify_invocation(
        AgentResult(success=False, output='', stderr=stderr), strict_confirm=True,
    )


def test_cap_banner_without_a_reset_classifies_as_a_cap_with_no_reset():
    outcome = _classified(cap_banner())
    assert isinstance(outcome, CapHit)
    assert outcome.resets_at is None


def test_cap_banner_hours_out_classifies_as_a_cap_resetting_that_far_ahead():
    resets_in = timedelta(hours=5)
    before = datetime.now(UTC)
    outcome = _classified(cap_banner(resets_in))
    after = datetime.now(UTC)
    assert isinstance(outcome, CapHit)
    assert outcome.resets_at is not None
    slack = timedelta(seconds=5)
    assert before + resets_in - slack <= outcome.resets_at <= after + resets_in + slack


def test_cap_banner_zero_classifies_as_an_already_due_cap():
    outcome = _classified(cap_banner(timedelta(0)))
    after = datetime.now(UTC)
    assert isinstance(outcome, CapHit)
    assert outcome.resets_at is not None
    assert outcome.resets_at <= after


@pytest.mark.parametrize(
    'resets_in',
    [timedelta(seconds=30), timedelta(minutes=-1)],
    ids=['sub-minute', 'negative'],
)
def test_cap_banner_refuses_a_reset_no_banner_can_spell(resets_in):
    with pytest.raises(ValueError) as raised:
        cap_banner(resets_in)
    assert repr(resets_in) in str(raised.value)


# ── observed_reset: the reset a Decision's observed cap carries ─────────────


def test_observed_reset_is_the_reset_the_gate_recorded():
    gate = make_gate(['a'])
    decision = observe_alone(gate, 'a', cap_result(cap_banner(timedelta(hours=1))))
    assert observed_reset(decision) == snapshot_of(gate, 'a').resets_at


def test_observed_reset_fails_for_a_decision_that_observed_no_dated_cap():
    gate = make_gate(['a', 'b'])
    served = observe_alone(gate, 'a', ok_result())
    undated = observe_alone(gate, 'b', cap_result(cap_banner()))
    for decision in (served, undated):
        with pytest.raises(AssertionError):
            observed_reset(decision)


# ── park_records: the kit's one reader of the gate's park heartbeats ────────


def _log_heartbeat(logger_name: str, event: str, **fields: object) -> None:
    logging.getLogger(logger_name).warning(json.dumps({'event': event, **fields}))


def test_park_records_decodes_the_gate_s_structured_park_event(caplog):
    caplog.set_level(logging.DEBUG, logger=GATE_LOGGER)
    logging.getLogger(GATE_LOGGER).info('All accounts capped -- a plain-string log')
    _log_heartbeat(GATE_LOGGER, PARK_EVENT, elapsed_s=0.0)

    [(rec, payload)] = park_records(caplog)

    assert rec.name == GATE_LOGGER and rec.levelno == logging.WARNING
    assert payload == {'event': PARK_EVENT, 'elapsed_s': 0.0}


def test_park_records_matches_the_decoded_event_not_a_message_substring(caplog):
    caplog.set_level(logging.DEBUG, logger=GATE_LOGGER)
    # Names the event in its text, but is not a record OF that event.
    logging.getLogger(GATE_LOGGER).warning(f'{PARK_EVENT} mentioned in prose')
    _log_heartbeat(GATE_LOGGER, 'scoped_park', note=PARK_EVENT)

    assert park_records(caplog) == []
    assert [payload['event'] for _, payload in park_records(caplog, 'scoped_park')] == [
        'scoped_park',
    ]


def test_park_records_ignores_another_logger_s_record_of_the_same_shape(caplog):
    caplog.set_level(logging.DEBUG)
    _log_heartbeat('shared.cli_invoke', PARK_EVENT)

    assert park_records(caplog) == []
