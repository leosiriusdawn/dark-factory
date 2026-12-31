"""The scheduled link-heal sweep as its tests run it (task 7159): the corpus a sweep
examines, the adjudicator that answers for it, and one :func:`run_sweep` over the
in-process server in ``_link_heal_harness``.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

from _link_heal_harness import (
    DF,
    PROJECTS,
    Answer,
    FakeAdjudicator,
    LinkHealHarness,
    RecordingFiler,
)

from fused_memory.maintenance.link_heal import HealAction, Verdict
from fused_memory.maintenance.link_heal_executor import RunLimits
from fused_memory.maintenance.link_heal_ledger import LinkHealLedger
from fused_memory.maintenance.link_heal_metrics import SweepMetricsTarget
from fused_memory.maintenance.link_heal_store import CreatedWindow
from fused_memory.maintenance.link_heal_sweep import SweepReport, SweepSettings, run_sweep
from fused_memory.memory_metadata import AMENDMENT_KIND, SIGHTING_KIND

LIMITS = RunLimits(
    max_actions_per_run=25, backlog_multiplier=5, write_failure_streak=3,
    misfile_share_ceiling=0.25, corrects_share_ceiling=0.60,
)
SWEEP_ACTIONS = frozenset({HealAction.DETACH, HealAction.RELABEL})
WINDOW = CreatedWindow(
    since=datetime(2026, 11, 1, tzinfo=UTC), until=datetime(2026, 11, 2, tzinfo=UTC),
)
INSIDE = '2026-11-01T12:00:00+00:00'
BEFORE = '2026-10-01T12:00:00+00:00'
NOW = datetime(2026, 11, 2, tzinfo=UTC)
DAY = timedelta(hours=24)


def link_id(prefix: str, n: int) -> str:
    return f'{prefix}-0000-4000-8000-{n:012d}'


MISFILED = link_id('aaaaaaaa', 1)
EXTENDS = link_id('aaaaaaaa', 2)
AMENDMENT_CORRECTS = link_id('aaaaaaaa', 3)
SIGHTING_CORRECTS = link_id('aaaaaaaa', 4)
OLD = link_id('aaaaaaaa', 5)
TRIAGE_CONTESTED = link_id('aaaaaaaa', 6)
HAND_CONTESTED = link_id('aaaaaaaa', 7)

ANSWERS: dict[str, Answer] = {
    'misfiled sighting': Verdict.RELATED,
    'extending sighting': Verdict.EXTENDS,
    'correcting amendment': Verdict.CORRECTS,
    'correcting sighting': Verdict.CORRECTS,
    'an old misfiled sighting': Verdict.RELATED,
    'a triage-contested sighting': Verdict.RELATED,
    'a hand-contested sighting': Verdict.RELATED,
}
SECOND_PROMPT_SHA256 = 'e' * 64
STAGED_HEALS = {
    (MISFILED, HealAction.DETACH),
    (EXTENDS, HealAction.RELABEL),
    (TRIAGE_CONTESTED, HealAction.DETACH),
}


def seed_corpus(harness: LinkHealHarness) -> None:
    links = (
        (MISFILED, 'misfiled sighting', SIGHTING_KIND, INSIDE, False, False),
        (EXTENDS, 'extending sighting', SIGHTING_KIND, INSIDE, False, False),
        (AMENDMENT_CORRECTS, 'correcting amendment', AMENDMENT_KIND, INSIDE, False, False),
        (SIGHTING_CORRECTS, 'correcting sighting', SIGHTING_KIND, INSIDE, False, False),
        (OLD, 'an old misfiled sighting', SIGHTING_KIND, BEFORE, False, False),
        (TRIAGE_CONTESTED, 'a triage-contested sighting', SIGHTING_KIND, INSIDE, False, True),
        (HAND_CONTESTED, 'a hand-contested sighting', SIGHTING_KIND, INSIDE, True, False),
    )
    for n, (child, text, kind, created_at, by_hand, by_triage) in enumerate(links):
        harness.seed_link(
            kind=kind, child=child, parent=link_id('bbbbbbbb', n), child_text=text,
            parent_text=f'the parent of {text}', meta={'created_at': created_at},
            contested=by_hand, contested_by_triage=by_triage,
        )


def seed_sighting(
    harness: LinkHealHarness, n: int, text: str, created_at: str, *, project: str = DF,
) -> str:
    child = link_id('eeeeeeee', n)
    harness.seed_link(
        kind=SIGHTING_KIND, child=child, parent=link_id('ffffffff', n), project=project,
        child_text=text, parent_text=f'the parent of {text}', meta={'created_at': created_at},
    )
    return child


def answering() -> FakeAdjudicator:
    return FakeAdjudicator(ANSWERS.__getitem__)


def answering_same() -> FakeAdjudicator:
    return FakeAdjudicator(lambda _text: Verdict.SAME)


def sweep_settings(
    *,
    writes: bool = False,
    dry_run: bool = False,
    projects: tuple[str, ...] = PROJECTS,
    max_adjudications: int = 200,
) -> SweepSettings:
    return SweepSettings(
        projects=projects, writes=writes, dry_run=dry_run, actions=SWEEP_ACTIONS, window_hours=24,
        max_adjudications=max_adjudications,
    )


async def run_one_sweep(
    harness: LinkHealHarness,
    ledger: LinkHealLedger,
    tmp_path: Path,
    *,
    settings: SweepSettings,
    filer: RecordingFiler,
    adjudicate: FakeAdjudicator | None = None,
    now: datetime = NOW,
    since: datetime | None = None,
    limits: RunLimits = LIMITS,
    reports_dir: Path | None = None,
    plan_path_for: Callable[[str], Path] | None = None,
) -> SweepReport:
    return await run_sweep(
        adjudicate=adjudicate or answering(),
        store=harness.store(),
        census=harness.mem0,
        ledger=ledger,
        limits=limits,
        settings=settings,
        filer=filer,
        reports_dir=tmp_path / 'reports' if reports_dir is None else reports_dir,
        now=now,
        since=since,
        plan_path_for=plan_path_for,
        metrics=SweepMetricsTarget(tmp_path / 'memory-evals', DF),
    )


def report_json(report: SweepReport) -> dict:
    return json.loads(report.json_path.read_text())
