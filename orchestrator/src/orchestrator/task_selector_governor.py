"""The task selector's governor: a demotion caps a configured `on` selector at log until an operator resumes it.

One table in the project's ``runs.db``, ``task_selector_demotion``, holds every
demotion; at most one is active (``cleared_at`` NULL), which a unique partial index
enforces. It appears on first use via ``CREATE TABLE IF NOT EXISTS``, and only
this module touches it. No public entry point raises on a store failure: like
red_node_attribution.py, each logs with ``exc_info`` and degrades.

The stop rule (:func:`stop_verdict`) reads rolling 7-day windows newest first,
each priced by selection_recall.py::window_metrics. A condition stops the
selector when it breaches in each of its configured number of consecutive
windows, every one of them all-ON: at least one task verify, and every one
recorded with its selector on. The ``task-selector-governor`` service applies it
hourly, and only while the configured mode is on.
Rollout and stop rule: docs/task-role-pytest-floor.md.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING

from shared.project_layout import runs_db
from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from orchestrator.background_service import BackgroundService, BackoffPolicy, FailureStreakPort
from orchestrator.red_node_attribution import DiffCause
from orchestrator.selection_recall import WeeklyMetrics, WindowReading, window_metrics
from orchestrator.task_selector_config import TaskSelectorGovernorConfig
from orchestrator.verify_selection import SelectorMode

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

logger = logging.getLogger(__name__)

GOVERNOR_SERVICE_NAME = 'task-selector-governor'
#: How often the governor reads its windows.
GOVERNOR_INTERVAL_SECS = 3600.0
#: The span of one governor window.
GOVERNOR_WINDOW = timedelta(days=7)

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS task_selector_demotion (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    demoted_at    TEXT NOT NULL,   -- canonical UTC
    reason        TEXT NOT NULL,
    metrics_json  TEXT NOT NULL,
    cleared_at    TEXT             -- canonical UTC; NULL while the demotion is active
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_selector_demotion_one_active
    ON task_selector_demotion((cleared_at IS NULL)) WHERE cleared_at IS NULL;
"""


@dataclass(frozen=True)
class Demotion:
    """The active demotion: when the governor demoted the selector, which stop condition, and its evidence."""

    demoted_at: datetime
    reason: str
    metrics: Mapping[str, object] = field(hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'metrics', MappingProxyType(dict(self.metrics)))


@dataclass(frozen=True)
class ResumeRefused:
    """A resume asked for before the demotion is old enough."""

    demoted_at: datetime
    earliest_resume: datetime

    def __str__(self) -> str:
        return (
            f'the task selector was demoted at {self.demoted_at.isoformat()}; '
            f'resume is accepted from {self.earliest_resume.isoformat()}'
        )


def effective_mode(configured: SelectorMode, demotion: Demotion | None) -> SelectorMode:
    """The mode the selector runs in: a configured `on` runs as log while a demotion is active."""
    if configured is SelectorMode.ON and demotion is not None:
        return SelectorMode.LOG
    return configured


@dataclass(frozen=True)
class DemotionStore:
    """The demotion table of one runs.db."""

    db_path: Path

    def active(self) -> Demotion | None:
        """The active demotion; None when there is none or the store cannot be read."""
        try:
            with _connection(self.db_path) as conn:
                row = conn.execute(
                    'SELECT demoted_at, reason, metrics_json FROM task_selector_demotion WHERE cleared_at IS NULL',
                ).fetchone()
        except Exception:
            logger.warning('task selector governor: cannot read the demotion in %s', self.db_path, exc_info=True)
            return None
        if row is None:
            return None
        demoted_at, reason, metrics_json = row
        return Demotion(datetime.fromisoformat(demoted_at), reason, json.loads(metrics_json))

    def demote(self, reason: str, metrics: Mapping[str, object], now: datetime) -> bool:
        """Write a demotion unless one is active; True iff this call wrote it."""
        stamp = _canonical(now)
        try:
            with _connection(self.db_path) as conn, conn:
                written = conn.execute(
                    'INSERT INTO task_selector_demotion (demoted_at, reason, metrics_json) SELECT ?, ?, ? '
                    'WHERE NOT EXISTS (SELECT 1 FROM task_selector_demotion WHERE cleared_at IS NULL)',
                    (stamp, reason, json.dumps(dict(metrics), sort_keys=True)),
                ).rowcount
        except Exception:
            logger.warning('task selector governor: cannot write a demotion to %s', self.db_path, exc_info=True)
            return False
        return written == 1

    def resume(self, now: datetime, min_days: int) -> bool | ResumeRefused:
        """Clear the active demotion once it is *min_days* old: True when none is active after the call,
        a refusal when it is younger, False when the store failed."""
        stamp = _canonical(now)
        demotion = self.active()
        if demotion is not None:
            earliest = demotion.demoted_at + timedelta(days=min_days)
            if now < earliest:
                return ResumeRefused(demotion.demoted_at, earliest)
        try:
            with _connection(self.db_path) as conn, conn:
                conn.execute('UPDATE task_selector_demotion SET cleared_at = ? WHERE cleared_at IS NULL', (stamp,))
        except Exception:
            logger.warning('task selector governor: cannot clear the demotion in %s', self.db_path, exc_info=True)
            return False
        return True


def _canonical(moment: datetime) -> str:
    if moment.tzinfo is None:
        raise ValueError(f'a governor time carries a timezone: {moment!r}')
    return moment.astimezone(UTC).isoformat()


@contextmanager
def _connection(db_path: Path) -> Iterator[sqlite3.Connection]:
    """A full-durability connection to *db_path* with the schema applied, closed on exit."""
    conn = sqlite3.connect(str(db_path))
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
        conn.executescript(_SCHEMA)
        yield conn
    finally:
        conn.close()


class StopCondition(StrEnum):
    ESCAPES = 'escapes'
    RECALL = 'recall'
    DRIFT = 'drift'


@dataclass(frozen=True)
class GovernorWindow:
    """One 7-day window's metrics, and whether every task verify in it ran with its selector on."""

    metrics: WeeklyMetrics
    all_on: bool


@dataclass(frozen=True)
class StopVerdict:
    """The condition that stops the selector, its value in each breaching window (newest first), and its threshold."""

    condition: StopCondition
    values: tuple[float, ...]
    threshold: float

    def evidence(self) -> dict[str, object]:
        """The verdict as the demotion row's metrics."""
        return {'condition': str(self.condition), 'values': list(self.values), 'threshold': self.threshold}

    def __str__(self) -> str:
        return f'{self.condition} breached its threshold {self.threshold} in {len(self.values)} windows: {list(self.values)}'


@dataclass(frozen=True)
class _Rule:
    condition: StopCondition
    weeks: int
    threshold: float
    value: Callable[[WeeklyMetrics], float | None]
    breaches: Callable[[float, float], bool]


def _rules(cfg: TaskSelectorGovernorConfig) -> tuple[_Rule, ...]:
    return (
        _Rule(
            StopCondition.ESCAPES, cfg.escape_weeks, cfg.escapes_per_100_max,
            lambda metrics: metrics.escapes_per_100_landings[DiffCause.DET], lambda value, max_: value > max_,
        ),
        _Rule(
            StopCondition.RECALL, cfg.recall_weeks, cfg.recall_floor,
            lambda metrics: metrics.merge_side_recall, lambda value, floor: value < floor,
        ),
        _Rule(
            StopCondition.DRIFT, cfg.drift_weeks, cfg.drift_files_per_week_max,
            lambda metrics: metrics.registry_drift, lambda value, max_: value > max_,
        ),
    )


def governor_weeks(cfg: TaskSelectorGovernorConfig) -> int:
    """How many windows the stop rule reads: its longest streak."""
    return max(rule.weeks for rule in _rules(cfg))


def stop_verdict(windows: Sequence[GovernorWindow], cfg: TaskSelectorGovernorConfig) -> StopVerdict | None:
    """The first condition breached in each of its streak's newest *windows*, all of them all-ON; None when none is."""
    for rule in _rules(cfg):
        streak = windows[:rule.weeks]
        values = [rule.value(window.metrics) for window in streak]
        if len(streak) == rule.weeks and all(
            window.all_on and value is not None and rule.breaches(value, rule.threshold)
            for window, value in zip(streak, values, strict=True)
        ):
            return StopVerdict(rule.condition, tuple(value for value in values if value is not None), rule.threshold)
    return None


class GovernorTickStatus(StrEnum):
    NOT_ON = 'not_on'
    ALREADY_DEMOTED = 'already_demoted'
    HEALTHY = 'healthy'
    DEMOTED = 'demoted'
    FAILED = 'failed'


#: Reads one project's window [since, until] given its verify module prefixes.
WindowPort = Callable[[Path, datetime, datetime, Sequence[str]], WindowReading]


def _unpriced_window(root: Path, since: datetime, until: datetime, prefixes: Sequence[str]) -> WindowReading:
    return window_metrics(root, since=since, until=until, runtimes={}, prefixes=prefixes)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class GovernorSweep:
    """One governor pass: read the windows ending now and demote an `on` selector that breached its stop rule."""

    def __init__(self, window: WindowPort = _unpriced_window, clock: Callable[[], datetime] = _utc_now) -> None:
        self._window = window
        self._clock = clock

    async def run_tick(self, project_root: Path, config: OrchestratorConfig) -> GovernorTickStatus:
        settings = config.task_test_selector
        if settings.mode is not SelectorMode.ON:
            return GovernorTickStatus.NOT_ON
        store = DemotionStore(runs_db(project_root))
        if await asyncio.to_thread(store.active) is not None:
            return GovernorTickStatus.ALREADY_DEMOTED
        now = self._clock()
        prefixes = tuple(config.module_configs_or_empty)
        try:
            windows = await asyncio.to_thread(
                self._windows, project_root, now, prefixes, governor_weeks(settings.governor),
            )
        except Exception:
            logger.warning(
                'task selector governor: the windows of %s could not be read; no verdict this pass',
                project_root, exc_info=True,
            )
            return GovernorTickStatus.FAILED
        verdict = stop_verdict(windows, settings.governor)
        if verdict is None:
            return GovernorTickStatus.HEALTHY
        if not await asyncio.to_thread(store.demote, str(verdict.condition), verdict.evidence(), now):
            return GovernorTickStatus.FAILED
        logger.warning(
            'task selector governor: demoted the selector of %s to log: %s; '
            'resume with `orchestrator task-selector resume`', project_root, verdict,
        )
        return GovernorTickStatus.DEMOTED

    def _windows(self, root: Path, now: datetime, prefixes: tuple[str, ...], weeks: int) -> list[GovernorWindow]:
        windows = []
        for index in range(weeks):
            until = now - index * GOVERNOR_WINDOW
            reading = self._window(root, until - GOVERNOR_WINDOW, until, prefixes)
            all_on = bool(reading.records) and all(
                record.selector.mode is SelectorMode.ON for record in reading.records
            )
            windows.append(GovernorWindow(reading.metrics, all_on))
        return windows


def task_selector_governor_service(
    config: Callable[[], OrchestratorConfig],
    *,
    backoff: BackoffPolicy,
    stop_timeout_secs: float,
    max_failure_logs: int,
    streak_port: FailureStreakPort | None,
    sweep: GovernorSweep | None = None,
) -> BackgroundService:
    """The harness's hourly governor service; nothing reads *config* until a pass runs."""
    ticking = sweep if sweep is not None else GovernorSweep()

    async def pass_fn() -> None:
        current = config()
        await ticking.run_tick(Path(current.project_root), current)

    return BackgroundService(
        name=GOVERNOR_SERVICE_NAME,
        pass_fn=pass_fn,
        interval_secs=GOVERNOR_INTERVAL_SECS,
        backoff=backoff,
        stop_timeout_secs=stop_timeout_secs,
        max_failure_logs=max_failure_logs,
        streak_port=streak_port,
    )
