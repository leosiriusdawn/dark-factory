"""``mcp_connect_report`` — did THIS CLI process's required MCP servers fail to connect?

Only records stamped at or after the process's spawn count: a resumed session
appends to the transcript the previous process wrote, and that process's delta
must not decide for this one. See ``_deferred_tools_delta`` for the measured
record shapes.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from _deferred_tools_delta import assistant, delta, failed_entry, user

from shared.mcp_connect_status import (
    FailedMcpServer,
    McpConnectReport,
    latest_failed_servers,
    mcp_connect_report,
)

SINCE = datetime(2026, 12, 15, 12, 0, 0, tzinfo=UTC)
REQUIRED = frozenset({'plan-tools'})
PLAN_TOOL = 'mcp__plan-tools__create_plan'


def _at(offset_secs: float) -> datetime:
    return SINCE + timedelta(seconds=offset_secs)


def _report(records: list[dict]) -> McpConnectReport:
    return mcp_connect_report(records, required=REQUIRED, since=SINCE)


def _earlier_process(filler: int = 0) -> list[dict]:
    """A previous process's history: its failing delta, filler turns, all before SINCE."""
    records = [
        user(_at(-3600)),
        delta(
            timestamp=_at(-3590),
            failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT'), failed_entry('reify-debug', 'ECONNREFUSED')],
        ),
    ]
    for index in range(filler):
        records.append(assistant(_at(-3000 + index)))
        records.append(user(_at(-3000 + index)))
    records.append(assistant(_at(-60)))
    return records


def test_first_start_failing_required_server_is_reported() -> None:
    report = _report([
        user(_at(1)),
        delta(timestamp=_at(25), failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')]),
    ])
    assert report.settled
    assert report.failed_required == (FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),)


def test_optional_server_failure_is_not_reported() -> None:
    report = _report([
        user(_at(1)),
        delta(
            timestamp=_at(25),
            added=[PLAN_TOOL],
            failed=[failed_entry('reify-debug', 'ECONNREFUSED', will_retry='on_reach')],
        ),
    ])
    assert report.settled
    assert report.failed_required == ()


def test_both_failed_names_only_the_required_server() -> None:
    report = _report([
        user(_at(1)),
        delta(
            timestamp=_at(25),
            failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT'), failed_entry('reify-debug', 'ECONNREFUSED')],
        ),
    ])
    assert report.failed_required == (FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),)


def test_resume_without_its_own_delta_is_not_settled() -> None:
    report = _report(_earlier_process())
    assert not report.settled
    assert report.failed_required == ()


def test_resume_whose_delta_reconnects_is_settled_without_failure() -> None:
    report = _report([
        *_earlier_process(),
        delta(
            timestamp=_at(30),
            added=[PLAN_TOOL],
            failed=[failed_entry('reify-debug', 'ECONNREFUSED')],
        ),
    ])
    assert report.settled
    assert report.failed_required == ()


def test_resume_whose_delta_fails_again_is_reported_despite_long_history() -> None:
    report = _report([
        *_earlier_process(filler=300),
        delta(
            timestamp=_at(30),
            removed=[PLAN_TOOL],
            failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT'), failed_entry('reify-debug', 'ECONNREFUSED')],
        ),
    ])
    assert report.settled
    assert report.failed_required == (FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),)


def test_delta_without_failed_field_means_no_failure() -> None:
    report = _report([user(_at(1)), delta(timestamp=_at(25), failed=None)])
    assert report.settled
    assert report.failed_required == ()


def test_latest_delta_of_this_process_wins() -> None:
    report = _report([
        delta(timestamp=_at(10), failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')]),
        delta(timestamp=_at(20), added=[PLAN_TOOL], failed=[failed_entry('reify-debug', 'ECONNREFUSED')]),
    ])
    assert report.settled
    assert report.failed_required == ()


def test_assistant_turn_of_this_process_settles_without_delta() -> None:
    assert _report([user(_at(1)), assistant(_at(5))]) == McpConnectReport(settled=True)
    assert _report([user(_at(-5)), assistant(_at(-1))]) == McpConnectReport(settled=False)
    assert _report([]) == McpConnectReport(settled=False)


@pytest.mark.parametrize('timestamp', [None, '2026-12-15T12:00:30', 'not-a-time', 12345])
def test_delta_without_aware_timestamp_is_ignored(timestamp: object) -> None:
    record = delta(timestamp=None, failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')])
    if timestamp is not None:
        record['timestamp'] = timestamp
    assert _report([record]) == McpConnectReport(settled=False)


def test_malformed_failed_entries_are_skipped() -> None:
    report = _report([
        delta(
            timestamp=_at(25),
            failed=['plan-tools', {'errorCode': 'X'}, {'name': 7}, failed_entry('plan-tools', None)],
        ),
    ])
    assert report.failed_required == (FailedMcpServer('plan-tools', None),)


def test_non_list_failed_field_means_no_failure() -> None:
    record = delta(timestamp=_at(25), failed=[])
    record['attachment']['failedMcpServers'] = 'plan-tools'
    assert _report([record]) == McpConnectReport(settled=True)


def test_report_invariant_failure_implies_settled() -> None:
    with pytest.raises(ValueError, match='settled.*failed_required|failed_required.*settled'):
        McpConnectReport(settled=False, failed_required=(FailedMcpServer('plan-tools', None),))


def test_latest_failed_servers_over_resumed_history() -> None:
    records = [
        delta(
            timestamp=_at(-3590),
            failed=[failed_entry('plan-tools', 'CONNECTION_CLOSED'), failed_entry('reify-debug', 'ECONNREFUSED')],
        ),
        delta(timestamp=_at(-100), added=[PLAN_TOOL], failed=[]),
        delta(
            timestamp=_at(30),
            removed=[PLAN_TOOL],
            failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')],
        ),
    ]
    assert latest_failed_servers(records) == {
        'plan-tools': 'CONNECT_TIMEOUT',
        'reify-debug': 'ECONNREFUSED',
    }


def test_since_must_be_timezone_aware() -> None:
    with pytest.raises(ValueError, match='since'):
        mcp_connect_report([], required=REQUIRED, since=datetime(2026, 12, 15, 12, 0, 0))
