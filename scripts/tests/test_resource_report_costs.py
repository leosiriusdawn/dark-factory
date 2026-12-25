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
from orchestrator.event_store import EventStore
from orchestrator.verify_command_resources import Capture, CommandResources
from resource_report_costs import SourceRead, SourceState
from resource_report_fixtures import (
    AgentAttempt,
    costs_argv,
    project_root,
    verify_record,
    write_agent_attempts,
    write_verify_runs,
)
from resource_report_holds_render import format_utc
from shared.cgroup_placement import AttemptResources, CgroupCapture
from shared.project_layout import runs_db
from shared.run_events import EventType

pytestmark = pytest.mark.medium

NOW = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
NO_PRODUCER = 'no producer has written here'
MiB = 2**20
GiB = 2**30
VERIFY = 'verify runs'
AGENTS = 'agent attempts'


def run_costs(capsys: pytest.CaptureFixture[str], *roots: Path, extra: tuple[str, ...] = ()) -> str:
    rc = resource_report.main(list(costs_argv(*roots, extra=extra)), now=NOW)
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

    def test_a_window_of_only_unplaced_attempts_is_quiet_and_counts_them(self, tmp_path, capsys):
        root = project_root(tmp_path, 'dark-factory')
        completed = NOW - timedelta(days=10)
        write_agent_attempts(root, [
            AgentAttempt('implementer', 'opus', completed, measured(5, GiB)),
            *(AgentAttempt('implementer', 'opus', NOW - timedelta(hours=h), None) for h in (1, 2)),
        ])

        out = run_costs(capsys, root)
        agents = project(costs_json(capsys, root), root)['agents']

        assert (agents['state'], agents['unplaced'], agents['rows']) == ('quiet', 2, [])
        assert agents['latest'] == format_utc(completed)
        text = source_text(out, root, AGENTS)
        assert f'the latest was {format_utc(completed)}; 2 unplaced attempts' in text
        assert NO_PRODUCER not in text


def emit_undecodable_verify_event(root: Path) -> None:
    """A verify event whose C4 record lacks every field but its capture."""
    EventStore(runs_db(root), 'run-1').emit(
        EventType.verify_command_resources, data={'runner': 'local', 'record': {'capture': 'exit'}}
    )


def since_now() -> tuple[str, str]:
    """``--since`` the wall clock now, which bounds the verify events written after it."""
    return ('--since', datetime.now(UTC).isoformat())


def verify_row(source: dict[str, Any], role: str, leg: str, host: str) -> dict[str, Any]:
    return next(
        row for row in source['rows'] if (row['role'], row['leg'], row['host']) == (role, leg, host)
    )


def table_row(text: str, *cells: str) -> list[str]:
    """The cells of the one table line in *text* that starts with *cells*."""
    rows = [line.split() for line in text.splitlines() if line.split()[: len(cells)] == list(cells)]
    assert len(rows) == 1, text
    return rows[0]


def unavailable(**overrides: Any) -> CommandResources:
    return verify_record(
        capture=Capture.UNAVAILABLE, capture_reason='no cgroup to read', cpu_usec=None,
        memory_peak_bytes=None, **overrides,
    )


class TestVerifyCosts:
    @pytest.fixture
    def two_roots(self, tmp_path: Path) -> tuple[Path, Path, tuple[str, str]]:
        since = since_now()
        a = project_root(tmp_path, 'dark-factory')
        b = project_root(tmp_path, 'reify')
        write_verify_runs(a, [
            *(
                verify_record(host='host-a', cpu_usec=k * 1_000_000, memory_peak_bytes=k * 100 * MiB)
                for k in range(1, 11)
            ),
            unavailable(host='host-a'),
            verify_record(role='merge', leg='lint', host='host-b', cpu_usec=2_000_000),
        ])
        write_verify_runs(
            a, [verify_record(role='merge', leg='lint', host='host-b', cpu_usec=3_000_000)], runner='laptop'
        )
        write_verify_runs(b, [verify_record(host='host-a', cpu_usec=7_000_000)])
        return a, b, since

    def test_rows_group_by_role_leg_and_host_with_nearest_rank_figures(self, two_roots, capsys):
        a, b, since = two_roots

        report = costs_json(capsys, a, b, extra=since)

        verify = project(report, a)['verify']
        assert verify['state'] == 'rows'
        assert [(row['role'], row['leg'], row['host']) for row in verify['rows']] == [
            ('merge', 'lint', 'host-b'),
            ('task', 'test', 'host-a'),
        ]
        assert verify_row(verify, 'task', 'test', 'host-a') == {
            'role': 'task',
            'leg': 'test',
            'host': 'host-a',
            'runs': 11,
            'captures': {'exit': 10, 'unavailable': 1},
            'cpu_seconds': {'total': 55.0, 'p50': 5.0, 'p90': 9.0, 'max': 10.0},
            'memory_peak_bytes': {'p50': 500 * MiB, 'p90': 900 * MiB, 'max': 1000 * MiB},
        }
        assert verify_row(verify, 'merge', 'lint', 'host-b')['runs'] == 2
        assert verify['cpu_seconds_total'] == 60.0

    def test_a_root_counts_only_the_runs_its_own_runs_db_holds(self, two_roots, capsys):
        a, b, since = two_roots

        report = costs_json(capsys, a, b, extra=since)

        other = project(report, b)['verify']
        assert [(row['role'], row['leg'], row['host'], row['runs']) for row in other['rows']] == [
            ('task', 'test', 'host-a', 1)
        ]
        assert other['cpu_seconds_total'] == 7.0
        assert verify_row(project(report, a)['verify'], 'task', 'test', 'host-a')['runs'] == 11

    def test_a_group_of_unavailable_runs_counts_its_runs_and_prints_no_figure(self, tmp_path, capsys):
        since = since_now()
        root = project_root(tmp_path, 'dark-factory')
        write_verify_runs(root, [unavailable(role='merge', leg='lint', host='host-b')] * 2)

        out = run_costs(capsys, root, extra=since)
        verify = project(costs_json(capsys, root, extra=since), root)['verify']

        row = verify_row(verify, 'merge', 'lint', 'host-b')
        assert row['runs'] == 2
        assert row['captures'] == {'unavailable': 2}
        assert row['cpu_seconds'] == {'total': None, 'p50': None, 'p90': None, 'max': None}
        assert row['memory_peak_bytes'] == {'p50': None, 'p90': None, 'max': None}
        assert verify['cpu_seconds_total'] is None
        cells = table_row(source_text(out, root, VERIFY), 'merge', 'lint', 'host-b')
        assert cells[3] == '2'
        assert cells[-7:] == ['n/a'] * 7
        assert not {'0', '0.0'} & set(cells)

    def test_only_runs_written_since_the_start_are_counted(self, tmp_path, capsys):
        root = project_root(tmp_path, 'dark-factory')
        write_verify_runs(root, [verify_record(leg='lint')])
        since = since_now()
        write_verify_runs(root, [verify_record(leg='test')])

        verify = project(costs_json(capsys, root, extra=since), root)['verify']

        assert [(row['leg'], row['runs']) for row in verify['rows']] == [('test', 1)]

    def test_an_event_whose_record_does_not_decode_is_skipped_and_said(self, tmp_path, capsys):
        since = since_now()
        root = project_root(tmp_path, 'dark-factory')
        write_verify_runs(root, [verify_record()])
        emit_undecodable_verify_event(root)

        out = run_costs(capsys, root, extra=since)
        verify = project(costs_json(capsys, root, extra=since), root)['verify']

        assert verify['skipped'] == 1
        assert [row['runs'] for row in verify['rows']] == [1]
        assert '1 skipped' in source_text(out, root, VERIFY).splitlines()[0]

    def test_a_window_where_no_event_decodes_has_rows_state_and_no_table(self, tmp_path, capsys):
        since = since_now()
        root = project_root(tmp_path, 'dark-factory')
        emit_undecodable_verify_event(root)

        out = run_costs(capsys, root, extra=since)
        verify = project(costs_json(capsys, root, extra=since), root)['verify']

        assert (verify['state'], verify['rows'], verify['skipped']) == ('rows', [], 1)
        assert verify['cpu_seconds_total'] is None
        stamp = format_utc(datetime.fromisoformat(since[1]))
        assert source_text(out, root, VERIFY) == (
            f'  {VERIFY}: 0 since {stamp}, CPU n/a; 1 skipped, did not decode'
        )

    def test_the_text_gives_the_runs_and_cpu_and_a_row_per_group(self, two_roots, capsys):
        a, b, since = two_roots
        stamp = datetime.fromisoformat(since[1])

        text = source_text(run_costs(capsys, a, b, extra=since), a, VERIFY)

        heading = text.splitlines()[0]
        assert heading == f'  {VERIFY}: 13 since {format_utc(stamp)}, CPU 60.0 s'
        assert 'peak memory includes file cache' in text
        assert table_row(text, 'task', 'test', 'host-a') == [
            'task', 'test', 'host-a', '11', 'exit=10,unavailable=1',
            '55.0', '5.0', '9.0', '10.0', '500.0', 'MiB', '900.0', 'MiB', '1000.0', 'MiB',
        ]
        assert table_row(text, 'merge', 'lint', 'host-b')[:5] == ['merge', 'lint', 'host-b', '2', 'exit=2']


def agent_row(source: dict[str, Any], role: str, model: str) -> dict[str, Any]:
    return next(row for row in source['rows'] if (row['role'], row['model']) == (role, model))


def within(hours: int) -> datetime:
    return NOW - timedelta(hours=hours)


class TestAgentCosts:
    @pytest.fixture
    def root(self, tmp_path: Path) -> Path:
        root = project_root(tmp_path, 'dark-factory')
        write_agent_attempts(root, [
            *(
                AgentAttempt('implementer', 'opus', within(k), measured(2 * k, k * GiB))
                for k in (1, 2, 3)
            ),
            AgentAttempt('implementer', 'opus', within(4), measured(8, 4 * GiB, CgroupCapture.LINGERING)),
            AgentAttempt(
                'reviewer_comprehensive', 'sonnet', within(5),
                AttemptResources.unavailable('agent cgroup unreadable'),
            ),
        ])
        return root

    def test_rows_group_by_role_and_model_with_nearest_rank_figures(self, root, capsys):
        agents = project(costs_json(capsys, root), root)['agents']

        assert agents['state'] == 'rows'
        assert [(row['role'], row['model']) for row in agents['rows']] == [
            ('implementer', 'opus'),
            ('reviewer_comprehensive', 'sonnet'),
        ]
        assert agent_row(agents, 'implementer', 'opus') == {
            'role': 'implementer',
            'model': 'opus',
            'runs': 4,
            'captures': {'exit': 3, 'lingering': 1},
            'cpu_seconds': {'total': 20.0, 'p50': 4.0, 'p90': 8.0, 'max': 8.0},
            'memory_peak_bytes': {'p50': 2 * GiB, 'p90': 4 * GiB, 'max': 4 * GiB},
        }
        reviewer = agent_row(agents, 'reviewer_comprehensive', 'sonnet')
        assert (reviewer['runs'], reviewer['captures']) == (1, {'unavailable': 1})
        assert reviewer['cpu_seconds'] == {'total': None, 'p50': None, 'p90': None, 'max': None}
        assert reviewer['memory_peak_bytes'] == {'p50': None, 'p90': None, 'max': None}
        assert agents['cpu_seconds_total'] == 20.0

    def test_an_unavailable_attempt_prints_no_figure(self, root, capsys):
        text = source_text(run_costs(capsys, root), root, AGENTS)

        cells = table_row(text, 'reviewer_comprehensive', 'sonnet')
        assert cells[2:4] == ['1', 'unavailable=1']
        assert cells[-7:] == ['n/a'] * 7

    def test_a_discarded_attempt_is_counted_beside_the_returned_one(self, tmp_path, capsys):
        root = project_root(tmp_path, 'dark-factory')
        write_agent_attempts(root, [
            AgentAttempt(
                'implementer', 'opus', within(2), measured(3, GiB),
                invocation_id='call-1', attempt=1, returned=False,
            ),
            AgentAttempt(
                'implementer', 'opus', within(1), measured(5, GiB),
                invocation_id='call-1', attempt=2, returned=True,
            ),
        ])

        agents = project(costs_json(capsys, root), root)['agents']

        row = agent_row(agents, 'implementer', 'opus')
        assert row['runs'] == 2
        assert row['cpu_seconds']['total'] == 8.0

    def test_unplaced_attempts_are_counted_beside_measured_rows_and_in_none(self, root, capsys):
        write_agent_attempts(
            root, [AgentAttempt('implementer', 'opus', within(h), None) for h in (6, 7)]
        )

        out = run_costs(capsys, root)
        agents = project(costs_json(capsys, root), root)['agents']

        assert agents['unplaced'] == 2
        assert agent_row(agents, 'implementer', 'opus')['runs'] == 4
        assert sum(row['runs'] for row in agents['rows']) == 5
        assert '2 unplaced attempts' in source_text(out, root, AGENTS).splitlines()[0]

    def test_only_attempts_completed_since_the_start_are_counted(self, root, capsys):
        write_agent_attempts(
            root, [AgentAttempt('implementer', 'opus', NOW - timedelta(days=8), measured(100, GiB))]
        )

        agents = project(costs_json(capsys, root), root)['agents']

        assert agent_row(agents, 'implementer', 'opus')['runs'] == 4

    def test_a_stored_reading_that_breaks_its_invariant_is_skipped(self, root, capsys):
        write_agent_attempts(
            root, [AgentAttempt('implementer', 'opus', within(1), measured(9, GiB), invocation_id='broken')]
        )
        conn = sqlite3.connect(runs_db(root))
        try:
            conn.execute("UPDATE invocations SET cpu_usec = NULL WHERE invocation_id = 'broken'")
            conn.commit()
        finally:
            conn.close()

        out = run_costs(capsys, root)
        agents = project(costs_json(capsys, root), root)['agents']

        assert agents['skipped'] == 1
        assert agent_row(agents, 'implementer', 'opus')['runs'] == 4
        assert '1 skipped' in source_text(out, root, AGENTS).splitlines()[0]

    def test_the_text_gives_the_attempts_and_cpu_and_labels_the_peak(self, root, capsys):
        text = source_text(run_costs(capsys, root), root, AGENTS)

        assert text.splitlines()[0] == (
            f'  {AGENTS}: 5 since {format_utc(NOW - timedelta(days=7))}, CPU 20.0 s'
        )
        assert 'peak memory includes file cache' in text
        assert table_row(text, 'implementer', 'opus') == [
            'implementer', 'opus', '4', 'exit=3,lingering=1',
            '20.0', '4.0', '8.0', '8.0', '2.00', 'GiB', '4.00', 'GiB', '4.00', 'GiB',
        ]


class TestUnreadableSource:
    def test_a_source_sqlite_cannot_read_leaves_the_other_source_standing(self, tmp_path, capsys):
        since = since_now()
        root = project_root(tmp_path, 'dark-factory')
        write_verify_runs(root, [verify_record()])
        write_agent_attempts(root, [AgentAttempt('implementer', 'opus', within(1), measured(5, GiB))])
        conn = sqlite3.connect(runs_db(root))
        try:
            conn.execute('ALTER TABLE invocations RENAME COLUMN model TO model_alias')
            conn.commit()
        finally:
            conn.close()

        out = run_costs(capsys, root, extra=since)
        report = costs_json(capsys, root, extra=since)

        assert report['roots'][0]['status'] == 'read'
        entry = project(report, root)
        assert (entry['agents']['state'], entry['agents']['rows']) == ('unreadable', [])
        assert 'model' in entry['agents']['detail']
        assert entry['verify']['state'] == 'rows'
        assert [row['runs'] for row in entry['verify']['rows']] == [1]
        assert source_text(out, root, AGENTS) == f'  {AGENTS}: unreadable ({entry["agents"]["detail"]})'


class TestSourceReadInvariant:
    @pytest.mark.parametrize('state', [SourceState.NO_PRODUCER, SourceState.UNREADABLE])
    def test_a_state_that_explains_itself_refuses_no_detail(self, state):
        with pytest.raises(ValueError, match=f'a {state} source must say why'):
            SourceRead(state, None, None)

    @pytest.mark.parametrize('state', [SourceState.ROWS, SourceState.QUIET])
    def test_a_state_that_explains_nothing_refuses_detail(self, state):
        with pytest.raises(ValueError, match=f'a {state} source carries no detail'):
            SourceRead(state, 'why', NOW)

    @pytest.mark.parametrize(
        ('state', 'detail'),
        [(SourceState.QUIET, None), (SourceState.NO_PRODUCER, 'why'), (SourceState.UNREADABLE, 'why')],
    )
    def test_only_rows_holds_window_rows(self, state, detail):
        with pytest.raises(ValueError, match=f'a {state} source holds no window rows'):
            SourceRead(state, detail, None, skipped=1)
