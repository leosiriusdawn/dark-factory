"""The schedule's daily fit as a background service (merge test schedule, leaf A3; PRD §6.1, §6.3, S1, INV-8)."""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _merge_test_schedule_fit import model_fit
from _merge_test_schedule_fit_rows import (
    FakeEventRows,
    FakeOutcomeTotals,
    RaisingEventRows,
    class_entry,
    failing_entry,
    fit_sources,
    flake_row,
    run_totals,
    schedule_block,
)
from shared.project_layout import runs_db, verify_outcomes_db

from orchestrator.background_service import BackgroundService, BackoffPolicy
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.merge_test_schedule.fit_inputs import (
    FitInputGap,
    FitInputs,
    FitSources,
    read_fit_inputs,
)
from orchestrator.merge_test_schedule.fit_service import (
    FIT_CHECK_INTERVAL_SECS,
    FIT_SERVICE_NAME,
    FitStatus,
    ModelFitService,
    model_fit_background_service,
)
from orchestrator.merge_test_schedule.model import (
    PRICED_CLASSES,
    FileClass,
    Mode,
    ModelFit,
    fit_model,
)
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    read_model_fit,
    schedule_db_path,
    write_model_fit,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = pytest.mark.asyncio

NOW = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
A = 'orchestrator/tests/test_a.py'
LOG = MergeTestScheduleConfig(mode=Mode.LOG)
_LOGGER = 'orchestrator.merge_test_schedule.fit_service'


class _Clock:
    def __init__(self, now: datetime = NOW) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def _service(store: ScheduleStore, sources: FitSources, settings=LOG, clock=None) -> ModelFitService:
    return ModelFitService(
        settings=lambda: settings, sources=lambda: sources, store=lambda: store, clock=clock or _Clock(),
    )


def _fit_rows(store: ScheduleStore) -> list[tuple[int, dict]]:
    if not store.path.exists():
        return []
    conn = sqlite3.connect(f'{store.path.as_uri()}?mode=ro', uri=True)
    try:
        rows = conn.execute('SELECT fit_id, source_counts FROM model_fit ORDER BY fit_id').fetchall()
    finally:
        conn.close()
    return [(fit_id, json.loads(counts)) for fit_id, counts in rows]


async def _stored(store: ScheduleStore) -> ModelFit:
    fit = await read_model_fit(store)
    assert isinstance(fit, ModelFit), fit
    return fit


@pytest.fixture
def store(tmp_path) -> ScheduleStore:
    return ScheduleStore(schedule_db_path(tmp_path))


def _empty_sources() -> FitSources:
    return fit_sources(FakeOutcomeTotals([]), events=FakeEventRows())


async def test_scenario_3_a_fit_over_empty_tables_gives_every_class_its_start_hazard(tmp_path, store):
    events = EventStore(tmp_path / 'events' / 'runs.db', run_id='t')
    service = _service(store, FitSources.of_project(tmp_path, events))

    outcome = await service.run_pass()

    assert outcome.status is FitStatus.WRITTEN
    fit = await _stored(store)
    start = LOG.start_hazards()
    assert dict(fit.hazard) == {cls: start.for_class(cls) for cls in PRICED_CLASSES}
    assert dict(fit.catches) == dict.fromkeys(PRICED_CLASSES, 0)
    assert (dict(fit.seconds), fit.full_run_seconds, fit.flake_rate) == ({}, 0, None)
    assert len(_fit_rows(store)) == 1
    assert not verify_outcomes_db(tmp_path).exists()
    assert not runs_db(tmp_path).exists()


@pytest.mark.parametrize('settings', [MergeTestScheduleConfig(), MagicMock()], ids=['mode-off', 'config-double'])
async def test_mode_off_touches_no_store(store, settings):
    outcome = await _service(store, _empty_sources(), settings=settings).run_pass()

    assert outcome.status is FitStatus.MODE_OFF
    assert not store.path.exists()


async def test_a_fit_is_due_24_hours_after_the_newest_one(store):
    clock = _Clock()
    service = _service(store, _empty_sources(), clock=clock)
    assert (await service.run_pass()).status is FitStatus.WRITTEN

    clock.now = NOW + timedelta(hours=1)
    assert (await service.run_pass()).status is FitStatus.NOT_DUE
    assert len(_fit_rows(store)) == 1

    clock.now = NOW + timedelta(hours=24)
    assert (await service.run_pass()).status is FitStatus.WRITTEN
    assert len(_fit_rows(store)) == 2
    assert (await _stored(store)).fitted_at == clock.now


async def test_the_written_fit_is_the_fit_of_its_inputs(store):
    events = FakeEventRows()
    events.merge_verify(NOW - timedelta(days=3), schedule=schedule_block(by_class={'rest': class_entry(40, 10)}))
    events.merge_verify(
        NOW - timedelta(days=2), task_id='2', passed=False,
        schedule=schedule_block(failing=[failing_entry(A, 'rest')]),
    )
    sources = fit_sources(
        FakeOutcomeTotals([run_totals(A, runs=4, seconds=10.0)]), events=events,
        flake_rows=[flake_row('tests/test_a.py::t', NOW - timedelta(days=1))],
    )
    inputs = read_fit_inputs(sources, LOG, NOW)
    assert isinstance(inputs, FitInputs)
    expected = fit_model(
        inputs.file_runs, inputs.flaky_reds, inputs.exposure, inputs.catches, LOG.start_hazards(),
        LOG.hazard_prior_catches, fitted_at=NOW,
    )

    outcome = await _service(store, sources).run_pass()

    assert outcome.status is FitStatus.WRITTEN
    fit = await _stored(store)
    assert outcome.fit == fit
    assert dict(fit.seconds) == {A: pytest.approx(2.5)}
    assert fit.flake_rate is not None
    assert dict(fit.flake_rate) == {A: pytest.approx(0.25)}
    assert fit.catches[FileClass.REST] == 1
    assert dict(fit.hazard) == pytest.approx(dict(expected.hazard))
    assert fit.hazard[FileClass.REST] != LOG.start_hazards().rest
    ((_, source_counts),) = _fit_rows(store)
    assert source_counts == dict(inputs.source_counts)


@pytest.mark.parametrize(
    ('sources', 'gap'),
    [
        (fit_sources(FakeOutcomeTotals(None), events=FakeEventRows()), FitInputGap.OUTCOMES_UNREADABLE),
        (fit_sources(FakeOutcomeTotals([]), events=RaisingEventRows()), FitInputGap.EVENTS_UNREADABLE),
    ],
    ids=['outcomes-unreadable', 'events-unreadable'],
)
async def test_a_failed_read_writes_nothing_and_the_previous_fit_stays(store, caplog, sources, gap):
    previous = await write_model_fit(store, model_fit(fitted_at=NOW - timedelta(days=2)), {'file_runs': 0})

    with caplog.at_level(logging.WARNING, logger=_LOGGER):
        outcome = await _service(store, sources).run_pass()

    assert (outcome.status, outcome.gap) == (FitStatus.FAILED, gap)
    assert len(_fit_rows(store)) == 1
    assert await read_model_fit(store) == previous
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any(gap.value in message and 'stays in force' in message for message in warnings), warnings


async def test_an_undecodable_newest_fit_is_due(store):
    await write_model_fit(store, model_fit(fitted_at=NOW), {'file_runs': 0})
    conn = sqlite3.connect(store.path)
    with conn:
        conn.execute(
            'INSERT INTO model_fit (fitted_at, payload, source_counts) VALUES (?, ?, ?)',
            (NOW.isoformat(), 'not json', '{}'),
        )
    conn.close()
    assert isinstance(await read_model_fit(store), ScheduleUnavailable)

    outcome = await _service(store, _empty_sources(), clock=_Clock(NOW + timedelta(hours=1))).run_pass()

    assert outcome.status is FitStatus.WRITTEN
    assert len(_fit_rows(store)) == 3
    assert (await _stored(store)).fitted_at == NOW + timedelta(hours=1)


async def test_a_failed_write_is_failed_and_raises_nothing(tmp_path, caplog):
    directory = tmp_path / 'schedule.db'
    directory.mkdir()

    with caplog.at_level(logging.WARNING, logger=_LOGGER):
        outcome = await _service(ScheduleStore(directory), _empty_sources()).run_pass()

    assert (outcome.status, outcome.gap) == (FitStatus.FAILED, None)
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any('not written' in message and 'stays in force' in message for message in warnings), warnings


async def test_fit_hazards_off_writes_the_start_hazards_whatever_the_events_hold(store):
    events = FakeEventRows()
    events.merge_verify(NOW - timedelta(days=2), passed=False, schedule=schedule_block(failing=[failing_entry(A, 'rest')]))
    settings = MergeTestScheduleConfig(mode=Mode.LOG, fit_hazards=False)

    outcome = await _service(store, fit_sources(FakeOutcomeTotals([]), events=events), settings=settings).run_pass()

    assert outcome.status is FitStatus.WRITTEN
    fit = await _stored(store)
    assert dict(fit.hazard) == {cls: settings.start_hazards().for_class(cls) for cls in PRICED_CLASSES}
    assert dict(fit.catches) == dict.fromkeys(PRICED_CLASSES, 0)
    assert events.asked == []


async def test_the_reads_run_off_the_loop_thread(store):
    outcomes = FakeOutcomeTotals([])

    await _service(store, fit_sources(outcomes, events=FakeEventRows())).run_pass()

    assert outcomes.threads and threading.get_ident() not in outcomes.threads


async def test_the_background_service_wraps_one_pass(tmp_path):
    config = OrchestratorConfig(project_root=tmp_path, merge_test_schedule=LOG)
    events = EventStore(tmp_path / 'events' / 'runs.db', run_id='t')

    service = model_fit_background_service(
        lambda: config, lambda: events, backoff=BackoffPolicy(), stop_timeout_secs=5.0, max_failure_logs=3,
        failure_streak=None,
    )

    assert isinstance(service, BackgroundService)
    assert (service.name, service.interval_secs) == (FIT_SERVICE_NAME, FIT_CHECK_INTERVAL_SECS)
    assert FIT_SERVICE_NAME == 'merge-test-schedule-fit'
    assert await service.pass_fn() is None
    assert isinstance(await read_model_fit(ScheduleStore(schedule_db_path(Path(tmp_path)))), ModelFit)
