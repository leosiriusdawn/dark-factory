"""The resource report's ``costs`` subcommand: what verify runs and agent attempts cost.

PRD ``plans/per-consumer-resource-recording-prd.md`` leaf 8. Every run goes
through ``resource_report.main`` with an injected ``now``. Every verify run and
agent attempt is written by its real producer (scripts/tests/resource_report_fixtures.py),
so a payload or column drift in a producer fails here. Verify events carry the
wall clock, so their window tests pass an explicit ``--since``.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import _checkout as _checkout
import pytest
import resource_report
from resource_report_fixtures import (
    AgentAttempt,
    project_root,
    verify_record,
    write_agent_attempts,
    write_verify_runs,
)
from resource_report_holds_render import format_utc
from shared.cgroup_placement import AttemptResources, CgroupCapture
from shared.project_layout import runs_db

pytestmark = pytest.mark.medium

NOW = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
NO_PRODUCER = 'no producer has written here'
VERIFY = 'verify runs'
AGENTS = 'agent attempts'


def run_costs(capsys: pytest.CaptureFixture[str], *roots: Path, extra: tuple[str, ...] = ()) -> str:
    root_args = [arg for root in roots for arg in ('--project-root', str(root))]
    rc = resource_report.main(['costs', *root_args, *extra], now=NOW)
    out = capsys.readouterr().out
    assert rc == 0
    return out


def costs_json(capsys: pytest.CaptureFixture[str], *roots: Path, extra: tuple[str, ...] = ()) -> dict[str, Any]:
    return json.loads(run_costs(capsys, *roots, extra=(*extra, '--json')))


def project(report: dict[str, Any], root: Path) -> dict[str, Any]:
    return next(entry for entry in report['projects'] if entry['root'] == str(root))


def section(out: str, root: Path) -> list[str]:
    """The lines under *root*'s heading, up to the next blank line."""
    lines = out.splitlines()
    start = lines.index(str(root)) + 1
    end = next((i for i in range(start, len(lines)) if not lines[i].strip()), len(lines))
    return lines[start:end]


def source_text(out: str, root: Path, label: str) -> str:
    """*root*'s *label* source: its heading line and everything indented under it."""
    lines = section(out, root)
    start = next(i for i, line in enumerate(lines) if line.startswith(f'  {label}:'))
    end = next(
        (i for i in range(start + 1, len(lines)) if not lines[i].startswith('   ')), len(lines)
    )
    return '\n'.join(lines[start:end])


def unrelated_table_only(path: Path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute('CREATE TABLE unrelated (x INTEGER)')
        conn.commit()
    finally:
        conn.close()


def newest_event_time(root: Path) -> datetime:
    conn = sqlite3.connect(runs_db(root))
    try:
        (stamp,) = conn.execute('SELECT MAX(timestamp) FROM events').fetchone()
    finally:
        conn.close()
    return datetime.fromisoformat(stamp)


def measured(cpu_seconds: int, peak_bytes: int, capture: CgroupCapture = CgroupCapture.EXIT) -> AttemptResources:
    return AttemptResources(
        cgroup_capture=capture, cgroup_capture_reason='read at exit',
        cpu_usec=cpu_seconds * 1_000_000, memory_peak_bytes=peak_bytes,
    )


class TestNoProducer:
    def test_an_old_schema_runs_db_says_no_producer_for_both_sources(
        self, tmp_path, make_runs_db, capsys
    ):
        root = project_root(tmp_path, 'dark-factory')
        make_runs_db([], directory=runs_db(root).parent)

        out = run_costs(capsys, root)
        report = costs_json(capsys, root)

        for label in (VERIFY, AGENTS):
            text = source_text(out, root, label)
            assert text.startswith(f'  {label}: {NO_PRODUCER} (')
            assert 'CPU' not in text
            assert 'peak' not in text
        entry = project(report, root)
        for source in (entry['verify'], entry['agents']):
            assert source['state'] == 'no_producer'
            assert source['rows'] == []
            assert source['detail']

    def test_a_runs_db_of_another_schema_is_read_and_has_no_producer(self, tmp_path, capsys):
        root = project_root(tmp_path, 'dark-factory')
        unrelated_table_only(runs_db(root))

        report = costs_json(capsys, root)

        assert report['roots'][0]['status'] == 'read'
        entry = project(report, root)
        assert (entry['verify']['state'], entry['agents']['state']) == ('no_producer', 'no_producer')

    def test_attempts_no_placement_read_are_counted_unplaced_not_measured(self, tmp_path, capsys):
        root = project_root(tmp_path, 'dark-factory')
        write_agent_attempts(
            root,
            [AgentAttempt('implementer', 'opus', NOW - timedelta(hours=h), None) for h in (1, 2, 3)],
        )

        out = run_costs(capsys, root)
        agents = project(costs_json(capsys, root), root)['agents']

        assert agents['state'] == 'no_producer'
        assert agents['unplaced'] == 3
        assert agents['rows'] == []
        text = source_text(out, root, AGENTS)
        assert NO_PRODUCER in text
        assert '3 unplaced attempts' in text


class TestQuiet:
    def test_verify_runs_written_before_the_window_are_quiet_not_unproduced(self, tmp_path, capsys):
        root = project_root(tmp_path, 'dark-factory')
        write_verify_runs(root, [verify_record(), verify_record(leg='lint')])
        after = datetime.now(UTC)
        since = ('--since', after.isoformat())

        out = run_costs(capsys, root, extra=since)
        verify = project(costs_json(capsys, root, extra=since), root)['verify']

        latest = format_utc(newest_event_time(root))
        assert verify['state'] == 'quiet'
        assert verify['latest'] == latest
        assert verify['rows'] == []
        text = source_text(out, root, VERIFY)
        assert f'nothing written since {format_utc(after)}; the latest was {latest}' in text
        assert NO_PRODUCER not in text

    def test_agent_attempts_completed_before_the_window_are_quiet(self, tmp_path, capsys):
        root = project_root(tmp_path, 'dark-factory')
        completed = NOW - timedelta(days=10)
        write_agent_attempts(root, [AgentAttempt('implementer', 'opus', completed, measured(5, 2**30))])

        out = run_costs(capsys, root)
        agents = project(costs_json(capsys, root), root)['agents']

        assert agents['state'] == 'quiet'
        assert agents['latest'] == format_utc(completed)
        text = source_text(out, root, AGENTS)
        assert f'nothing written since {format_utc(NOW - timedelta(days=7))}' in text
        assert f'the latest was {format_utc(completed)}' in text
        assert NO_PRODUCER not in text
