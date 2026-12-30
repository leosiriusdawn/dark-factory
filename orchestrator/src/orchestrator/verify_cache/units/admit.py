"""The one admission sequence of the test-unit cache (plans/verify-result-cache-prd-a8-recorded-runs.md
R2, R3, A8.6, A8.8 row 9a): what a verify's complete session reports change in the registry.

Each step runs over every report before the next starts: the subject of every divergence, of whatever
kind and whether its class is in log or on, is evicted and pinned; the recordings the reports mark of
no use to begin are marked; then each report's runs and builds are recorded citing the verify event
and run, under the report's own host; last, the units whose recordings the reports bore out are
noted held, which only a pinned unit keeps. The evictions come first, so a recording a diverged unit
brings is kept, under its pin. A unit's pass stands alone, so a red verify, or one with no verdict,
still admits (R3). An incomplete report changes nothing. The private store's ``close``
(df_verify_units.py) and the dispatcher both admit through admit_reports.
"""
from __future__ import annotations

from collections.abc import Collection, Iterable

from orchestrator.verify_cache.units.documents import SessionReport, TestUnitClass
from orchestrator.verify_cache.units.pins import PinSubject
from orchestrator.verify_cache.units.store import TestUnitStore


async def admit_reports(
    store: TestUnitStore, reports: Iterable[SessionReport], *, evidence_event_id: int, run_id: str,
    classes: Collection[TestUnitClass],
) -> None:
    """Admit the complete ones of *reports* into *store*, citing *evidence_event_id* and *run_id*;
    the runs and builds of a class not in *classes* are not recorded."""
    complete = tuple(report for report in reports if report.complete)
    divergences = tuple(divergence for report in complete for divergence in report.divergences)
    await store.record_divergences(divergences)
    await store.mark_of_no_use_to_begin(
        citation for report in complete for citation in report.citations_of_no_use_to_begin
    )
    for report in complete:
        await store.record_runs(
            (run for run in report.recordings if run.unit_class in classes),
            host=report.host, evidence_event_id=evidence_event_id, run_id=run_id,
        )
    for report in complete:
        await store.record_builds(
            (build for build in report.builds if build.unit_class in classes),
            host=report.host, evidence_event_id=evidence_event_id, run_id=run_id,
        )
    diverged = {divergence.subject for divergence in divergences}
    await store.note_held(PinSubject.TEST_UNIT, {
        test_unit for report in complete for test_unit in report.held_units if test_unit not in diverged
    })
