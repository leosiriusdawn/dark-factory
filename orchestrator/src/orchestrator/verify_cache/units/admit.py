"""The one admission sequence of the test-unit cache (plans/verify-result-cache-prd-a8-recorded-runs.md
R2, R3, A8.6, A8.8 row 9a): what a verify's complete session reports change in the registry.

admit_reports is that sequence. Each step runs over every report before the next starts: the subject
of every divergence, of whatever kind and whether its class is in log or on, is evicted and pinned;
the recordings the reports mark of no use to begin are marked; then each report's runs and builds are
recorded citing the verify event and run, under the report's own host; last, the units and the
programs whose recordings the reports bore out are noted held, which only a pinned one keeps. The evictions come first, so a recording a diverged unit
brings is kept, under its pin. A unit's pass stands alone, so a red verify, or one with no verdict,
still admits (R3). An incomplete report changes nothing. The private store's ``close``
(df_verify_units.py) calls it alone.

admit_verify is what the dispatcher does around it with a whole verify. The verify's host comes
first: what its canaries found decides which of its sessions are believed at all, and only these
bring anything, their divergences included, since one found where observing is broken says nothing
about a test. Their evidence is kept before anything is pinned, and their reports are admitted. Then
they are counted, and last the states of the verify's classes are decided from all of it. One
admission into a registry runs at a time, whichever process makes it: a failure's eviction must not fall
between another verify's being believed and its recordings. So the caller runs it in the store's
admitting(). The offline lane's command admits its recordings through it too (offline_record.py).
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection, Iterable

from orchestrator.verify_cache.units import state
from orchestrator.verify_cache.units.documents import Divergence, SessionReport, TestUnitClass
from orchestrator.verify_cache.units.pins import PinSubject
from orchestrator.verify_cache.units.store import TestUnitStore
from orchestrator.verify_cache.units.verify_record import TestUnitsRecord


async def admit_verify(
    store: TestUnitStore, verify: TestUnitsRecord, *, evidence_event_id: int, run_id: str,
    keep_evidence: Callable[[Iterable[Divergence]], Awaitable[None]],
) -> None:
    """Admit what *verify*, event *evidence_event_id* of run *run_id*, brought into *store*, and decide the
    states of its classes; *keep_evidence* is given the divergences before they are pinned."""
    await store.note_hosts(verify)
    believed = state.believed(verify, None if verify.host is None else await store.host_record(verify.host))
    reports = believed.reports
    await keep_evidence(divergence for report in reports for divergence in report.divergences)
    await admit_reports(store, reports, evidence_event_id=evidence_event_id, run_id=run_id, classes=verify.classes)
    await store.count_verify(believed, evidence_event_id=evidence_event_id)
    await store.decide_states(verify.classes)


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
    await store.note_held(PinSubject.PROGRAM, {
        program for report in complete for program in report.held_programs if program not in diverged
    })
