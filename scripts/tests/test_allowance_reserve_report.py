"""scripts/allowance_reserve_report.py: the --state predicate and the weekly reserve report,
read from stores the real producers wrote."""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import warnings
from collections.abc import Sequence
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import allowance_reserve_report as report
import pytest
from allowance_reserve_report_fixtures import (
    RECON_CALL_USD,
    SCRIPT,
    Fleet,
    build_fleet,
    fleet_args,
    project_store_with_config,
    project_store_with_waits,
    project_store_without_reserve,
    protected_block,
    real_now,
    record_run_slots,
    report_env,
    rotated_proxy_log,
    run_report,
    store_with_config,
    write_rotated_proxy_log,
)
from fused_memory.models.invocation_ledger import INVOCATIONS_LEDGER_FILENAME
from fused_memory.reconciliation.reserve_step_aside import RECONCILIATION_WORK_CLASS
from orchestrator.event_store import EventType
from shared.account_reserve import ReserveEvent
from shared.cost_store import CostStore
from shared.invocation_attempts import returned_attempt_sql_sync
from shared.project_layout import runs_db
from shared.testing_reserve import DEFAULT_RESERVE_BLOCK

pytestmark = pytest.mark.medium


class TestLocalCopies:
    def test_account_event_names_are_the_producers(self):
        assert {e.value for e in report.AccountEvent} == {e.value for e in ReserveEvent}

    def test_orchestrator_event_names_are_the_producers(self):
        assert {e.value for e in report.OrchestratorEvent} == {
            EventType.dispatch_reserve_hold.value,
            EventType.reserve_slot_wait.value,
            EventType.run_slots_opened.value,
        }

    def test_store_path_is_the_project_layouts(self, tmp_path: Path):
        assert report.project_store(tmp_path) == runs_db(tmp_path)

    def test_returned_attempt_predicate_is_the_shared_one(self, make_runs_db):
        async def migrate(path: Path) -> None:
            async with CostStore(path):
                pass

        legacy = make_runs_db(name='legacy.db')
        migrated = make_runs_db(name='migrated.db')
        asyncio.run(migrate(migrated))

        for path in (legacy, migrated):
            with closing(sqlite3.connect(path)) as conn:
                assert report.returned_attempt_sql_sync(conn) == returned_attempt_sql_sync(conn), path

    def test_reconciliation_role_is_the_recon_work_class_role(self):
        assert RECONCILIATION_WORK_CLASS.role == report.RECONCILIATION_ROLE

    def test_memory_service_store_name_is_its_invocations_ledgers(self):
        assert report.MEMORY_SERVICE_STORE_NAME == INVOCATIONS_LEDGER_FILENAME

    def test_default_calendar_is_the_shipped_default_block(self):
        calendar = report.DEFAULT_CALENDAR
        assert calendar.account == DEFAULT_RESERVE_BLOCK['account']
        assert calendar.weekly_reset_text() == DEFAULT_RESERVE_BLOCK['weekly_reset_utc']
        assert calendar.release_hours == DEFAULT_RESERVE_BLOCK['release_hours']


T = datetime(2026, 11, 30, 21, 0, tzinfo=UTC)


def _wait(task_id: str, waited_secs: float, ended_at: datetime) -> report.WaitRow:
    return report.WaitRow(
        store='store',
        run_id='run-1',
        project_id='project',
        tier='low',
        kind='task',
        role=None,
        task_id=task_id,
        unclassified=False,
        waited_secs=waited_secs,
        ended_at=ended_at,
    )


def _spans(periods: Sequence[report.Period]) -> list[tuple[datetime, float]]:
    return [(period.start, period.seconds) for period in periods]


class TestWaitSweep:
    def test_a_wait_that_lasted_no_time_holds_no_slot(self):
        waits = [
            _wait('t1', 0.0, T),
            _wait('t2', 10.0, T + timedelta(seconds=110)),
            _wait('t3', 10.0, T + timedelta(seconds=210)),
        ]

        assert report.peak_waiting(waits) == 1
        assert report.full_periods(waits, 2) == []
        assert _spans(report.full_periods(waits, 1)) == [
            (T + timedelta(seconds=100), 10.0),
            (T + timedelta(seconds=200), 10.0),
        ]

    def test_a_wait_that_lasted_no_time_inside_another_adds_no_waiter(self):
        waits = [_wait('t1', 0.0, T + timedelta(seconds=105)), _wait('t2', 10.0, T + timedelta(seconds=110))]

        assert report.peak_waiting(waits) == 1
        assert report.full_periods(waits, 2) == []

    def test_overlapping_waits_of_two_tasks_fill_two_slots_for_their_overlap(self):
        waits = [_wait('t1', 10.0, T + timedelta(seconds=10)), _wait('t2', 10.0, T + timedelta(seconds=15))]

        assert report.peak_waiting(waits) == 2
        assert _spans(report.full_periods(waits, 2)) == [(T + timedelta(seconds=5), 5.0)]

    def test_touching_waits_never_wait_at_once(self):
        waits = [_wait('t1', 10.0, T + timedelta(seconds=10)), _wait('t2', 10.0, T + timedelta(seconds=20))]

        assert report.peak_waiting(waits) == 1


WEEK = report.Week(T, T + timedelta(days=7), T + timedelta(days=5, hours=12), in_progress=False)
NEXT_WEEK = report.Week(WEEK.end, WEEK.end + timedelta(days=7), WEEK.end + timedelta(days=5, hours=12), False)
MID_DEFAULT_WEEK = report.DEFAULT_CALENDAR.last_reset(T) + report.WEEK / 2


def _report_at(now: datetime, stores: list[report.Store], weeks: int, capsys: pytest.CaptureFixture[str]) -> str:
    assert report.run_report(stores, weeks, now) == 0
    return capsys.readouterr().out


def _config(state: str, created_at: datetime) -> report.ConfigRow:
    active = state == 'active'
    return report.ConfigRow(
        store='store',
        run_id=f'run-{created_at:%m%d%H}',
        created_at=created_at,
        state=state,
        account='max-h' if active else None,
        next_reset=None,
        release_at=None,
        reason=None if active else "'max-z' names no listed account",
    )


def _reading(
    configs: Sequence[report.ConfigRow],
    waits: Sequence[report.WaitRow] = (),
    scheduler: report.SchedulerEvents | None = None,
) -> report.StoreReading:
    return report.StoreReading(
        store=report.Store('store', Path('store.db')),
        configs=tuple(configs),
        caps=(),
        drifts=(),
        served=(),
        invocations=(),
        waits=tuple(waits),
        wait_starts=(),
        scheduler=scheduler,
    )


def _report_of(reading: report.StoreReading) -> report.Report:
    return report.Report(
        now=NEXT_WEEK.end,
        choice=report.CalendarChoice(report.DEFAULT_CALENDAR, 'test'),
        weeks=(WEEK, NEXT_WEEK),
        lower=WEEK.start - report.SQL_SLACK,
        readings=(reading,),
        proxy=None,
        unreadable=(),
    )


class TestStoreActiveInWeek:
    def test_a_restart_to_an_invalid_block_mid_week_leaves_that_week_active(self):
        reading = _reading(
            [_config('active', T - timedelta(days=1)), _config('invalid', T + timedelta(days=3))],
            [_wait('t1', 10.0, T + timedelta(days=1))],
        )

        assert reading.active_in(WEEK)
        assert report.render_store_waits(_report_of(reading), reading, WEEK).startswith('store: 1 wait;')
        assert report.render_store_scheduler(reading, WEEK) == 'store: records no scheduler events'

    def test_the_week_after_a_restart_to_an_invalid_block_is_not_active(self):
        reading = _reading([_config('active', T - timedelta(days=1)), _config('invalid', T + timedelta(days=3))])

        assert not reading.active_in(NEXT_WEEK)
        assert report.render_store_waits(_report_of(reading), reading, NEXT_WEEK) == f'store: {report.NOT_ACTIVE}'

    def test_a_switch_on_mid_week_makes_that_week_active(self):
        reading = _reading([_config('invalid', T - timedelta(days=1)), _config('active', T + timedelta(days=3))])

        assert reading.active_in(WEEK)

    def test_a_week_with_no_active_report_in_or_before_it_is_not_active(self):
        assert not _reading([]).active_in(WEEK)
        assert not _reading([_config('invalid', T - timedelta(days=1))]).active_in(WEEK)
        assert not _reading([_config('active', WEEK.end)]).active_in(WEEK)


def _scheduler(
    *, recorded: Sequence[tuple[int, datetime]] = (), slot_waits: Sequence[tuple[int, datetime]] = ()
) -> report.SchedulerEvents:
    """Slot counts as (count, instant): *recorded* by run_slots_opened rows, or named by *slot_waits*."""
    return report.SchedulerEvents(
        holds=(),
        slot_waits=tuple(report.SlotWaitRow(waited_secs=90.0, slots=n, outcome='started', at=at) for n, at in slot_waits),
        run_slots=tuple(report.RunSlotsRow(slots=n, created_at=at) for n, at in recorded),
    )


class TestSlotsInWeek:
    def test_a_count_recorded_before_the_week_stands_until_a_newer_one(self):
        reading = _reading([], scheduler=_scheduler(recorded=[(24, T - timedelta(days=1))]))

        assert reading.slots_in(WEEK) == 24
        assert reading.slots_in(NEXT_WEEK) == 24

    def test_a_week_the_count_changed_in_has_the_largest_and_the_next_week_the_newest(self):
        reading = _reading(
            [], scheduler=_scheduler(recorded=[(36, T - timedelta(days=1)), (24, T + timedelta(days=3))])
        )

        assert reading.slots_in(WEEK) == 36
        assert reading.slots_in(NEXT_WEEK) == 24

    def test_a_week_before_the_first_recorded_count_has_none(self):
        reading = _reading(
            [_config('active', T - timedelta(days=1))],
            scheduler=_scheduler(recorded=[(24, NEXT_WEEK.start + timedelta(days=3))]),
        )

        assert reading.slots_in(WEEK) is None
        assert 'not known without a slot count' in report.render_store_waits(_report_of(reading), reading, WEEK)

    def test_with_none_recorded_a_slot_wait_names_the_count_for_its_own_week_only(self):
        reading = _reading([], scheduler=_scheduler(slot_waits=[(24, T + timedelta(days=1))]))

        assert reading.slots_in(WEEK) == 24
        assert reading.slots_in(NEXT_WEEK) is None

    def test_a_recorded_count_wins_over_the_one_a_slot_wait_names(self):
        reading = _reading(
            [],
            scheduler=_scheduler(
                recorded=[(24, T - timedelta(days=1))], slot_waits=[(36, T + timedelta(days=1))]
            ),
        )

        assert reading.slots_in(WEEK) == 24

    def test_a_store_with_no_events_table_has_none(self):
        assert _reading([]).slots_in(WEEK) is None



# One invocations row per attempt (S20 ζ): a call is counted by the attempt it
# returned, and its dollars cover every attempt.

RESERVE = report.DEFAULT_CALENDAR.account
# Completed inside WEEK and after its release_at, so both spend tallies see them.
AFTER_RELEASE = WEEK.release_at + timedelta(hours=6)


def _pre_attempt_store(make_runs_db, name: str) -> Path:
    """A runs.db at the pre-ζ invocations shape this reader reads: model_id but no attempt columns."""
    path = make_runs_db(name=name)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute('ALTER TABLE invocations ADD COLUMN model_id TEXT')
    return path


# Project alpha's one call on the reserve, as three attempts: 0.5 and 0.25 discarded, 1.25 returned.
# The keyword arguments of the save_invocation_attempts fixture (scripts/tests/conftest.py).
ALPHA_CALL = {
    'model': 'opus',
    'task_id': 't1',
    'invocation_id': 'inv-1',
    'attempts': [
        (
            cost_usd,
            (AFTER_RELEASE + timedelta(minutes=attempt, seconds=-1)).isoformat(),
            (AFTER_RELEASE + timedelta(minutes=attempt)).isoformat(),
        )
        for attempt, cost_usd in ((1, 0.5), (2, 0.25), (3, 1.25))
    ],
    'role': 'implementer',
    'project_id': 'alpha',
    'account_name': RESERVE,
    'run_id': 'run-a1',
}


def _seed_legacy_calls(path: Path, costs: Sequence[float]) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        for minute, cost_usd in enumerate(costs):
            completed_at = (AFTER_RELEASE + timedelta(minutes=minute)).isoformat()
            conn.execute(
                'INSERT INTO invocations (run_id, project_id, account_name, model, role, cost_usd, '
                'started_at, completed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                ('run-b1', 'beta', RESERVE, 'opus', 'implementer', cost_usd, completed_at, completed_at),
            )


def _invocations_report(*paths: Path) -> report.Report:
    readings = []
    for path in paths:
        store = report.Store(path.name, path)
        with report.read_only(store) as conn:
            rows = report.read_invocations(conn, store, RESERVE, WEEK.start - report.SQL_SLACK)
        readings.append(dataclasses.replace(_reading([]), store=store, invocations=tuple(rows)))
    return dataclasses.replace(_report_of(readings[0]), readings=tuple(readings))


class TestCallsAreReturnedAttempts:
    def test_three_attempts_of_one_call_are_one_call_costing_all_three(
        self, make_runs_db, save_invocation_attempts,
    ):
        path = _pre_attempt_store(make_runs_db, 'alpha.db')
        save_invocation_attempts(path, **ALPHA_CALL)

        rep = _invocations_report(path)

        assert report.render_spend_by_project(rep, WEEK)[1:] == ['  alpha: 1 call, $2.00']
        assert report.render_spend_by_window(rep, WEEK)[-1] == '  alpha: 1 call, $2.00'
        assert f'recorded spend on {RESERVE} $2.00 ' in report.render_limit(rep, WEEK)

    def test_an_unmigrated_store_still_counts_every_row_as_a_call(
        self, make_runs_db, save_invocation_attempts,
    ):
        migrated = _pre_attempt_store(make_runs_db, 'alpha.db')
        save_invocation_attempts(migrated, **ALPHA_CALL)
        unmigrated = _pre_attempt_store(make_runs_db, 'beta.db')
        _seed_legacy_calls(unmigrated, (0.5, 0.75))

        rep = _invocations_report(migrated, unmigrated)

        assert report.render_spend_by_project(rep, WEEK)[1:] == [
            '  alpha: 1 call, $2.00',
            '  beta: 2 calls, $1.25',
        ]
        assert f'recorded spend on {RESERVE} $3.25 ' in report.render_limit(rep, WEEK)


USAGE_ERROR = 2


async def _active_fleet(tmp_path: Path, now: datetime) -> tuple[Path, Path, Path]:
    alpha, beta = tmp_path / 'alpha', tmp_path / 'beta'
    block = protected_block(now)
    await project_store_with_config(alpha, tmp_path, now=now, block=block, run_id='run-a1', project_id='alpha')
    await project_store_with_config(beta, tmp_path, now=now, block=block, run_id='run-b1', project_id='beta')
    curator = await store_with_config(
        tmp_path / 'curator_events.db', tmp_path, now=now, block=block, run_id='run-c1', project_id='curator'
    )
    return alpha, beta, curator


def _hour_before(now: datetime) -> str:
    return (now - timedelta(hours=1)).isoformat()


def _state_args(since: str, roots: Sequence[Path] = (), stores: Sequence[Path] = ()) -> list[str]:
    args = ['--state', '--since', since]
    for root in roots:
        args += ['--project-root', str(root)]
    for store in stores:
        args += ['--store', str(store)]
    return args


def _line_naming(stdout: str, name: Path) -> str:
    lines = [line for line in stdout.splitlines() if line.startswith(f'{name}:')]
    assert len(lines) == 1, stdout
    return lines[0]


class TestState:
    async def test_every_store_active_passes(self, tmp_path: Path):
        now = real_now()
        alpha, beta, curator = await _active_fleet(tmp_path, now)

        result = run_report(_state_args(_hour_before(now), [alpha, beta], [curator]))

        assert result.returncode == 0, result.stdout + result.stderr
        for name in (alpha, beta, curator):
            assert 'active' in _line_naming(result.stdout, name)

    async def test_a_root_with_no_config_row_fails(self, tmp_path: Path):
        now = real_now()
        alpha, beta = tmp_path / 'alpha', tmp_path / 'beta'
        await project_store_with_config(
            alpha, tmp_path, now=now, block=protected_block(now), run_id='run-a1', project_id='alpha'
        )
        await project_store_with_config(beta, tmp_path, now=now, block=None, run_id='run-b1', project_id='beta')

        result = run_report(_state_args(_hour_before(now), [alpha, beta]))

        assert result.returncode == 1, result.stdout + result.stderr
        assert 'active' in _line_naming(result.stdout, alpha)
        assert 'no reserve_config row since' in _line_naming(result.stdout, beta)

    async def test_an_invalid_block_fails_naming_its_reason(self, tmp_path: Path):
        now = real_now()
        alpha = tmp_path / 'alpha'
        block = {**protected_block(now), 'account': 'max-z'}
        await project_store_with_config(alpha, tmp_path, now=now, block=block, run_id='run-a1', project_id='alpha')

        result = run_report(_state_args(_hour_before(now), [alpha]))

        assert result.returncode == 1, result.stdout + result.stderr
        line = _line_naming(result.stdout, alpha)
        assert 'invalid' in line
        assert "'max-z' names no listed account" in line

    async def test_a_since_after_every_row_fails(self, tmp_path: Path):
        now = real_now()
        alpha, beta, curator = await _active_fleet(tmp_path, now)

        result = run_report(_state_args((now + timedelta(minutes=5)).isoformat(), [alpha, beta], [curator]))

        assert result.returncode == 1, result.stdout + result.stderr
        assert 'no reserve_config row since' in _line_naming(result.stdout, alpha)

    async def test_a_missing_store_fails_and_is_named(self, tmp_path: Path):
        now = real_now()
        alpha, beta, curator = await _active_fleet(tmp_path, now)
        missing = tmp_path / 'nowhere' / 'curator_events.db'

        result = run_report(_state_args(_hour_before(now), [alpha, beta], [curator, missing]))

        assert result.returncode == 1, result.stdout + result.stderr
        assert 'could not read' in _line_naming(result.stdout, missing)

    async def test_roots_default_to_the_dashboards_known_roots(self, tmp_path: Path):
        now = real_now()
        alpha, beta, _ = await _active_fleet(tmp_path, now)

        result = run_report(
            _state_args(_hour_before(now)),
            {'DASHBOARD_KNOWN_PROJECT_ROOTS': f' {alpha} ,, {beta},'},
        )

        assert result.returncode == 0, result.stdout + result.stderr
        assert 'active' in _line_naming(result.stdout, alpha)
        assert 'active' in _line_naming(result.stdout, beta)

    def test_no_stores_is_a_usage_error(self):
        result = run_report(_state_args(datetime.now().astimezone().isoformat()))

        assert result.returncode == USAGE_ERROR, result.stdout + result.stderr

    def test_a_since_without_an_offset_is_a_usage_error(self, tmp_path: Path):
        result = run_report(['--state', '--since', '2026-12-01T10:00:00', '--project-root', str(tmp_path)])

        assert result.returncode == USAGE_ERROR, result.stdout + result.stderr

    def test_state_without_since_is_a_usage_error(self, tmp_path: Path):
        result = run_report(['--state', '--project-root', str(tmp_path)])

        assert result.returncode == USAGE_ERROR, result.stdout + result.stderr

    async def test_runs_by_path_under_the_system_interpreter(self, tmp_path: Path):
        now = real_now()
        alpha, beta, curator = await _active_fleet(tmp_path, now)
        venv_bin = str(Path(sys.executable).parent)
        env = {
            k: v
            for k, v in report_env().items()
            if k not in {'VIRTUAL_ENV', 'PYTHONPATH', 'PYTHONHOME'}
        }
        env['PATH'] = os.pathsep.join(p for p in env.get('PATH', '').split(os.pathsep) if p != venv_bin)

        result = subprocess.run(
            [str(SCRIPT), *_state_args(_hour_before(now), [alpha, beta], [curator])],
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )

        assert result.returncode == 0, result.stdout + result.stderr



@pytest.fixture(scope='module')
def fleet(tmp_path_factory: pytest.TempPathFactory) -> Fleet:
    return asyncio.run(build_fleet(tmp_path_factory.mktemp('fleet')))


@pytest.fixture(scope='module')
def fleet_report(fleet: Fleet) -> subprocess.CompletedProcess[str]:
    result = run_report(fleet_args(fleet), {'HOME': str(fleet.home)})
    assert result.returncode == 0, result.stdout + result.stderr
    return result


def _weeks(stdout: str) -> list[str]:
    """The report's per-week sections, oldest first."""
    sections = stdout.split('\n== Week ')[1:]
    assert sections, stdout
    return sections


def _header(stdout: str) -> str:
    return stdout.split('\n== Week ')[0]


def _block(section: str, heading: str) -> list[str]:
    """The indented lines under the one line of *section* that starts with *heading*."""
    lines = section.splitlines()
    starts = [i for i, line in enumerate(lines) if line.startswith(heading)]
    assert len(starts) == 1, (heading, section)
    block = []
    for line in lines[starts[0] + 1 :]:
        if not line.startswith('  '):
            break
        block.append(line.strip())
    return block


def _line_with(section: str, text: str) -> str:
    lines = [line for line in section.splitlines() if text in line]
    assert len(lines) == 1, (text, section)
    return lines[0]


class TestWeeklyReport:
    def test_header_names_the_calendar_from_the_active_config_row(self, fleet: Fleet, fleet_report):
        line = _line_with(_header(fleet_report.stdout), 'Calendar:')
        assert 'max-h' in line
        assert str(protected_block(fleet.now)['weekly_reset_utc']) in line
        assert 'from reserve_config of' in line

    def test_reports_the_weeks_asked_for_newest_in_progress(self, fleet: Fleet, fleet_report):
        previous, current = _weeks(fleet_report.stdout)
        assert previous.startswith(report.when(fleet.previous_reset))
        assert current.startswith(report.when(fleet.reset))
        assert 'in progress' in current.splitlines()[0]
        assert 'in progress' not in previous.splitlines()[0]

    def test_the_current_week_reached_its_limit(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        line = _line_with(current, 'Limit:')
        assert 'reached its weekly limit at' in line
        hours_before = float(line.split(', ')[-1].split(' h before the reset')[0])
        assert 0 < hours_before < 7 * 24

    def test_the_previous_week_did_not_and_shows_weighted_spend(self, fleet_report):
        previous = _weeks(fleet_report.stdout)[0]
        line = _line_with(previous, 'Limit:')
        assert 'not reached' in line
        assert '$20.00' in line
        assert '$2,190' in line
        assert 'estimate' in line
        assert 'omits consumers that record no spend' in line

    def test_whole_week_spend_on_the_reserve_by_project(self, fleet_report):
        previous, current = _weeks(fleet_report.stdout)
        assert '$15.00' in _line_with(previous, 'alpha: 2 calls')
        assert '$4.00' in _line_with(current, 'alpha: 1 call,')

    def test_the_current_week_lists_cap_banner_resets_and_drift(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        observed = report.when(fleet.next_reset + timedelta(hours=1))
        assert observed in _line_with(current, 'Cap banners on max-h:')
        drift = _line_with(current, 'drift: configured')
        assert report.when(fleet.next_reset) in drift
        assert observed in drift
        assert str(fleet.alpha) in drift

    def test_protected_window_calls_by_project_tier_kind_and_role(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        served = _block(current, 'Protected window on max-h')
        assert 'alpha / high / task / implementer: 1 call, $1.25' in served
        assert 'alpha / - / essential / steward: 1 call, $0.75' in served
        assert 'dark_factory / - / essential / curator: 1 call, $0.50' in served

    def test_a_served_call_with_no_cost_is_counted_and_said_so(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        served = _block(current, 'Protected window on max-h')
        capped = [line for line in served if line.startswith('alpha / - / background / -:')]
        assert len(capped) == 1, served
        assert '1 call' in capped[0]
        assert 'no recorded cost' in capped[0]

    def test_reconciliation_in_the_protected_window_is_counted_on_its_own(self, fleet_report):
        previous, current = _weeks(fleet_report.stdout)
        heading = 'Reconciliation on max-h in the protected window'
        assert _line_with(current, heading).endswith(f': 1 call, {report.usd(RECON_CALL_USD)}')
        assert _line_with(previous, heading).endswith(': 0 calls, $0.00')

    def test_without_the_memory_services_store_reconciliation_is_not_read_rather_than_zero(self, fleet: Fleet):
        result = run_report(
            ['--weeks', '2', '--project-root', str(fleet.alpha), '--project-root', str(fleet.beta)],
            {'HOME': str(fleet.home)},
        )

        assert result.returncode == 0, result.stdout + result.stderr
        for week in _weeks(result.stdout):
            line = _line_with(week, 'Reconciliation on max-h in the protected window')
            assert line.endswith(f"not read: pass --store with the memory service's {INVOCATIONS_LEDGER_FILENAME}")
            assert 'call' not in line

    def test_release_window_calls_by_project(self, fleet_report):
        previous = _weeks(fleet_report.stdout)[0]
        assert _block(previous, 'Release window on max-h') == ['alpha: 1 call, $10.00']

    def test_a_week_with_no_calls_prints_zero(self, fleet_report):
        previous, current = _weeks(fleet_report.stdout)
        assert _block(previous, 'Protected window on max-h') == ['0 calls']
        assert _block(current, 'Release window on max-h') == ['0 calls']

    @pytest.mark.timing(reason='the report reads reserve waits the gate timed in real seconds')
    def test_waits_by_project_tier_and_kind(self, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        waits = _block(current, 'Reserve waits')
        assert len(waits) == 1, waits
        assert waits[0].startswith('alpha / low / task: 2 waits, ')
        assert _hours_in(waits[0]) > 0

    @pytest.mark.timing(reason='the report reads reserve waits the gate timed in real seconds')
    def test_unclassified_waits_by_store_and_process(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        unclassified = _block(current, 'Unclassified waits')
        assert len(unclassified) == 1, unclassified
        assert unclassified[0].startswith(f'{fleet.alpha} run run-a1: 1 wait, ')
        assert _hours_in(unclassified[0]) > 0

    @pytest.mark.timing(reason='the report reads reserve waits the gate timed in real seconds')
    def test_per_store_peak_against_slots_and_every_slot_held(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        alpha = _store_line(_block(current, 'Waits per store'), fleet.alpha)
        assert 'peak 2 waiting tasks against 2 slots' in alpha
        assert 'every slot held 1 time for ' in alpha
        assert '1 of them within 1 h of a restart' in alpha
        assert '0 waits with no recorded end' in alpha

    def test_an_active_store_with_no_waits_prints_zero(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        curator = _store_line(_block(current, 'Waits per store'), fleet.curator_store)
        assert curator.startswith(f'{fleet.curator_store}: 0 waits;')

    def test_a_store_with_no_reserve_says_so_instead_of_a_count(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        beta = _store_line(_block(current, 'Waits per store'), fleet.beta)
        assert beta == f'{fleet.beta}: reserve not active in this process'

    @pytest.mark.timing(reason='the report reads reserve waits the gate timed in real seconds')
    async def test_a_store_with_no_slot_count_says_it_is_not_recorded(self, tmp_path: Path):
        now = real_now()
        gamma = tmp_path / 'gamma'
        await project_store_with_waits(gamma, tmp_path, now=now, task_ids=('t1', 't2'))

        result = run_report(['--weeks', '1', '--project-root', str(gamma)], {'HOME': str(tmp_path)})

        assert result.returncode == 0, result.stdout + result.stderr
        line = _store_line(_block(_weeks(result.stdout)[-1], 'Waits per store'), gamma)
        assert 'peak 2 waiting tasks against a slot count not recorded' in line
        assert re.search(r'against \d+ slot', line) is None

    @pytest.mark.timing(reason='the report reads reserve waits the gate timed in real seconds')
    async def test_a_store_with_no_slot_wait_is_measured_against_its_recorded_slot_count(self, tmp_path: Path):
        gamma = tmp_path / 'gamma'
        await project_store_with_waits(gamma, tmp_path, now=real_now(), task_ids=('t1', 't2'))
        record_run_slots(gamma, 2)

        result = run_report(['--weeks', '1', '--project-root', str(gamma)], {'HOME': str(tmp_path)})

        assert result.returncode == 0, result.stdout + result.stderr
        current = _weeks(result.stdout)[-1]
        line = _store_line(_block(current, 'Waits per store'), gamma)
        assert 'peak 2 waiting tasks against 2 slots' in line
        assert 'every slot held 1 time for ' in line
        assert 'not known without a slot count' not in line
        assert _store_line(_block(current, 'Scheduler signals per store'), gamma).endswith('; 0 slot waits')

    def test_dispatch_holds_and_slot_waits_per_store(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        alpha = _store_line(_block(current, 'Scheduler signals per store'), fleet.alpha)
        holds, slot_waits = alpha.split('; ')
        assert holds.startswith(f'{fleet.alpha}: 2 ticks held tasks back')
        assert '2 distinct tasks' in holds
        assert 'task-ticks by tier: low 2, medium 2' in holds
        assert slot_waits.startswith('1 slot wait, ')
        assert 'longest 0.05 h' in slot_waits
        assert 'slots 2' in slot_waits
        assert 'outcomes: started 1' in slot_waits

    def test_a_store_with_no_events_table_records_no_scheduler_events(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        curator = _store_line(_block(current, 'Scheduler signals per store'), fleet.curator_store)
        assert curator == f'{fleet.curator_store}: records no scheduler events'
        assert str(fleet.curator_store) not in _lines_with(_header(fleet_report.stdout), 'Could not read')

    def test_a_store_with_no_reserve_has_no_scheduler_counts(self, fleet: Fleet, fleet_report):
        current = _weeks(fleet_report.stdout)[-1]
        beta = _store_line(_block(current, 'Scheduler signals per store'), fleet.beta)
        assert beta == f'{fleet.beta}: reserve not active in this process'

    def test_interactive_proxy_requests_to_the_reserve_per_week(self, fleet_report):
        previous, current = _weeks(fleet_report.stdout)
        assert _line_with(current, 'Interactive proxy requests').startswith('Interactive proxy requests to max-h: 2 ')
        previous_line = _line_with(previous, 'Interactive proxy requests')
        assert previous_line.startswith('Interactive proxy requests to max-h: 1 ')
        assert 'partial' in previous_line

    def test_no_fragment_of_any_log_line_is_printed(self, fleet: Fleet, fleet_report):
        printed = fleet_report.stdout + fleet_report.stderr
        for sentinel in fleet.log_sentinels:
            assert sentinel not in printed
        for fragment in ('session-affinity', 'selector.go', 'conductor_selection', 'auth=', 'auth_file=', 'cooldown'):
            assert fragment not in printed

    def test_a_missing_proxy_log_is_named_and_not_counted(self, fleet: Fleet, tmp_path: Path):
        result = run_report(fleet_args(fleet), {'HOME': str(tmp_path)})

        assert result.returncode == 0, result.stdout + result.stderr
        assert 'proxy log' in _lines_with(_header(result.stdout), 'Could not read')
        for week in _weeks(result.stdout):
            line = _line_with(week, 'Interactive proxy requests')
            assert 'not counted' in line
            assert re.search(r'max-h: \d', line) is None

    def test_a_rotated_log_beside_main_log_completes_the_previous_week(self, fleet: Fleet, tmp_path: Path):
        home = tmp_path / 'home'
        shutil.copytree(fleet.home, home)
        sentinels = write_rotated_proxy_log(home, fleet.previous_reset, rotated_at=fleet.reset - timedelta(days=2))

        result = run_report(fleet_args(fleet), {'HOME': str(home)})

        assert result.returncode == 0, result.stdout + result.stderr
        previous, current = _weeks(result.stdout)
        assert _line_with(previous, 'Interactive proxy requests') == 'Interactive proxy requests to max-h: 2 requests'
        assert _line_with(current, 'Interactive proxy requests') == 'Interactive proxy requests to max-h: 2 requests'
        assert 'Could not read' not in _header(result.stdout)
        printed = result.stdout + result.stderr
        assert [sentinel for sentinel in sentinels if sentinel in printed] == []

    def test_a_rotated_log_that_cannot_be_read_is_named_and_the_rest_counted(self, fleet: Fleet, tmp_path: Path):
        home = tmp_path / 'home'
        shutil.copytree(fleet.home, home)
        unreadable = rotated_proxy_log(home, fleet.previous_reset)
        unreadable.mkdir()

        result = run_report(fleet_args(fleet), {'HOME': str(home)})

        assert result.returncode == 0, result.stdout + result.stderr
        assert str(unreadable) in _lines_with(_header(result.stdout), 'Could not read proxy log')
        current = _weeks(result.stdout)[-1]
        assert _line_with(current, 'Interactive proxy requests') == 'Interactive proxy requests to max-h: 2 requests'

    def test_a_week_before_the_log_starts_is_not_covered(self, fleet: Fleet):
        result = run_report(fleet_args(fleet, weeks=3), {'HOME': str(fleet.home)})

        assert result.returncode == 0, result.stdout + result.stderr
        oldest = _weeks(result.stdout)[0]
        assert 'does not cover' in _line_with(oldest, 'Interactive proxy requests')


class TestReportStates:
    def test_the_header_keeps_the_three_states_apart(self, fleet: Fleet, fleet_report):
        stores = _block(_header(fleet_report.stdout), 'Stores')
        assert _store_line(stores, fleet.alpha).startswith(f'{fleet.alpha}: active')
        assert _store_line(stores, fleet.curator_store).startswith(f'{fleet.curator_store}: active')
        assert _store_line(stores, fleet.beta) == f'{fleet.beta}: reserve not active in this process'
        for consumer in ('the nightly census', 'evals'):
            assert f'{consumer}: not recorded (keeps no store)' in stores
        assert 'reconciliation: not recorded (keeps no store)' not in stores

    def test_unreadable_stores_are_named_and_the_rest_still_prints(self, fleet: Fleet, tmp_path: Path):
        not_a_db = tmp_path / 'not_a_database.db'
        not_a_db.write_text('this is not sqlite\n')
        missing = tmp_path / 'missing' / 'runs.db'

        result = run_report(
            [*fleet_args(fleet), '--store', str(not_a_db), '--store', str(missing)], {'HOME': str(fleet.home)}
        )

        assert result.returncode == 0, result.stdout + result.stderr
        unread = _lines_with(_header(result.stdout), 'Could not read')
        assert str(not_a_db) in unread
        assert str(missing) in unread
        previous, current = _weeks(result.stdout)
        assert 'not reached' in _line_with(previous, 'Limit:')
        assert 'reached its weekly limit' in _line_with(current, 'Limit:')
        assert _block(current, 'Waits per store')
        assert _line_with(current, 'Interactive proxy requests').startswith('Interactive proxy requests to max-h: 2 ')

    async def test_a_store_reached_twice_is_read_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ):
        now = MID_DEFAULT_WEEK
        delta = tmp_path / 'delta'
        await project_store_without_reserve(delta, tmp_path, now=now, spent_usd=3.0)
        monkeypatch.setenv('HOME', str(tmp_path))

        stdout = _report_at(now, report.discover_stores([delta, delta], [runs_db(delta)], {}), 1, capsys)

        assert _store_line(_block(_header(stdout), 'Stores'), delta) == f'{delta}: {report.NOT_ACTIVE}'
        assert str(runs_db(delta)) not in stdout
        assert _block(_weeks(stdout)[-1], 'Recorded spend on max-h by project') == ['delta: 1 call, $3.00']

    def test_a_file_that_is_not_a_store_is_left_closed(self, tmp_path: Path):
        not_a_db = tmp_path / 'not_a_database.db'
        not_a_db.write_text('this is not sqlite\n')

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            with pytest.raises(report.UnreadableStore):
                report.config_rows_of(report.Store(str(not_a_db), not_a_db))
            gc.collect()

        assert [str(w.message) for w in caught if str(w.message).startswith('unclosed database')] == []

    async def test_before_switch_on_the_defaults_still_give_limit_and_spend(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ):
        now = MID_DEFAULT_WEEK
        delta, epsilon = tmp_path / 'delta', tmp_path / 'epsilon'
        await project_store_without_reserve(delta, tmp_path, now=now, spent_usd=3.0)
        await project_store_without_reserve(epsilon, tmp_path, now=now, spent_usd=2.0)
        monkeypatch.setenv('HOME', str(tmp_path))

        stdout = _report_at(now, report.discover_stores([delta, epsilon], None, {}), 2, capsys)

        header = _header(stdout)
        calendar = _line_with(header, 'Calendar:')
        assert 'defaults: no store has an active reserve_config row' in calendar
        assert report.DEFAULT_CALENDAR.weekly_reset_text() in calendar
        stores = _block(header, 'Stores')
        for root in (delta, epsilon):
            assert _store_line(stores, root) == f'{root}: reserve not active in this process'
        weeks = _weeks(stdout)
        for week in weeks:
            assert _line_with(week, 'Limit:')
            assert _block(week, 'Recorded spend on max-h by project')
            for root in (delta, epsilon):
                assert _store_line(_block(week, 'Waits per store'), root) == f'{root}: {report.NOT_ACTIVE}'
        current = _block(weeks[-1], 'Recorded spend on max-h by project')
        assert current == ['delta: 1 call, $3.00', 'epsilon: 1 call, $2.00']
        assert '$5.00' in _line_with(weeks[-1], 'Limit:')

    @pytest.mark.timing(reason='the report reads reserve waits the gate timed in real seconds')
    async def test_a_process_started_before_the_reported_weeks_is_active(self, tmp_path: Path):
        zeta = tmp_path / 'zeta'
        await project_store_with_waits(
            zeta, tmp_path, now=real_now(), task_ids=('t1', 't2'), started_ago=timedelta(days=8)
        )

        result = run_report(['--weeks', '2', '--project-root', str(zeta)], {'HOME': str(tmp_path)})

        assert result.returncode == 0, result.stdout + result.stderr
        assert _store_line(_block(_header(result.stdout), 'Stores'), zeta).startswith(f'{zeta}: active')
        previous, current = _weeks(result.stdout)
        waits = _store_line(_block(current, 'Waits per store'), zeta)
        assert waits.startswith(f'{zeta}: 2 waits;')
        assert 'peak 2 waiting tasks' in waits
        scheduler = _store_line(_block(current, 'Scheduler signals per store'), zeta)
        assert scheduler == f'{zeta}: records no scheduler events'
        assert _store_line(_block(previous, 'Waits per store'), zeta).startswith(f'{zeta}: 0 waits;')

    @pytest.mark.timing(reason='the report reads reserve waits the gate timed in real seconds')
    async def test_a_slot_count_recorded_before_the_reported_weeks_still_stands(self, tmp_path: Path):
        zeta = tmp_path / 'zeta'
        started_ago = timedelta(days=8)
        await project_store_with_waits(
            zeta, tmp_path, now=real_now(), task_ids=('t1', 't2'), started_ago=started_ago
        )
        record_run_slots(zeta, 3, started_ago=started_ago)

        result = run_report(['--weeks', '1', '--project-root', str(zeta)], {'HOME': str(tmp_path)})

        assert result.returncode == 0, result.stdout + result.stderr
        line = _store_line(_block(_weeks(result.stdout)[-1], 'Waits per store'), zeta)
        assert 'peak 2 waiting tasks against 3 slots; every slot held 0 times' in line

    def test_a_week_before_the_switch_on_is_not_active(self, fleet: Fleet, fleet_report):
        previous = _weeks(fleet_report.stdout)[0]
        for store in (fleet.alpha, fleet.curator_store):
            for heading in ('Waits per store', 'Scheduler signals per store'):
                assert _store_line(_block(previous, heading), store) == f'{store}: {report.NOT_ACTIVE}'


def _lines_with(section: str, text: str) -> str:
    return '\n'.join(line for line in section.splitlines() if text in line)


def _hours_in(line: str) -> float:
    return float(line.rsplit(', ', 1)[1].removesuffix(' h'))


def _store_line(block: list[str], store: Path) -> str:
    lines = [line for line in block if line.startswith(f'{store}:')]
    assert len(lines) == 1, (store, block)
    return lines[0]
