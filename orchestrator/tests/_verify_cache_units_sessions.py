"""Builders of what a test-unit session leaves behind (its report, its units' lines), and of the
dispatcher's units access, shared by the dispatcher's admission, preparation, outcome and record
tests so no test module imports another."""
from __future__ import annotations

import dataclasses
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path

from _verify_cache_test_units import NOW

from orchestrator.deployed_sha import DeployedSha
from orchestrator.flake_ledger import DebtRow
from orchestrator.verify_cache.modes import VerifyRole
from orchestrator.verify_cache.registry import Registry
from orchestrator.verify_cache.units import collector, dispatch, journal
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.evidence import EvidenceFiles
from orchestrator.verify_cache.units.filing import DivergenceFiling
from orchestrator.verify_cache.units.state import ClassRecord
from orchestrator.verify_cache.units.store import TestUnitStore
from orchestrator.verify_cache.units.verify_record import LegSession, SessionUse, TestUnitsRecord
from orchestrator.verify_evidence import Leg

RUST = docs.TestUnitClass.RUST
INFRA = docs.TestUnitClass.INFRA
_HOLDING = frozenset({docs.TestUnitDecision.REPLAY, docs.TestUnitDecision.WOULD_REPLAY})


def unit_report(
    test_unit: str, *, unit_class: docs.TestUnitClass = RUST,
    decision: docs.TestUnitDecision = docs.TestUnitDecision.RUN,
    reason: docs.DecisionReason | None = None, ended: docs.TestUnitEnding | None = None,
    cites: docs.Citation | None = None, of_no_use_to_begin: bool = False, cpu_seconds: float = 0.5,
    tracer_cpu_seconds: float | None = 0.25, unheld: docs.Unheld | None = None,
    differing: tuple[docs.CommandPart, ...] = (),
) -> docs.TestUnitReport:
    """One unit of a report, consistent by construction: a replay or would-be replay is held; a
    replay ended replayed with no CPU; a unit marking its recording of no use to begin, or with
    *differing* parts, ran because its command differed (in its arguments, unless said otherwise), and
    one with *unheld* because its recording did not hold; a cited recording's CPU is given exactly when
    it is cited."""
    if reason is None:
        reason = (
            docs.DecisionReason.HELD if decision in _HOLDING
            else docs.DecisionReason.NOT_HELD if unheld is not None
            else docs.DecisionReason.COMMAND_DIFFERS if of_no_use_to_begin or differing
            else docs.DecisionReason.NO_RECORDING
        )
    replayed = decision is docs.TestUnitDecision.REPLAY
    if ended is None:
        ended = docs.TestUnitEnding.REPLAYED if replayed else docs.TestUnitEnding.PASSED
    ran = not replayed and ended is not docs.TestUnitEnding.UNENDED
    return docs.TestUnitReport(
        test_unit=test_unit, unit_class=unit_class, decision=decision, reason=reason, ended=ended,
        cpu_seconds=cpu_seconds if ran else None, tracer_cpu_seconds=tracer_cpu_seconds if ran else None,
        cites=cites, cited_cpu_seconds=None if cites is None else cpu_seconds,
        differing=(differing or (docs.CommandPart.ARGV,)) if reason is docs.DecisionReason.COMMAND_DIFFERS else (),
        differed=(), of_no_use_to_begin=of_no_use_to_begin, unheld=unheld,
    )


def divergence(
    kind: docs.DivergenceKind, subject: str, unit_class: docs.TestUnitClass = RUST,
) -> docs.Divergence:
    """A divergence of *kind* that carries no evidence."""
    return docs.Divergence(kind, subject, unit_class, None, None)


def shared_path(test_unit: str, unit_class: docs.TestUnitClass = RUST) -> docs.Divergence:
    return divergence(docs.DivergenceKind.SHARED_PATH, test_unit, unit_class)


def report(
    *, host: str = 'runner-1', units: tuple[docs.TestUnitReport, ...] = (),
    recordings: tuple[docs.RecordedRun, ...] = (), builds: tuple[docs.RecordedBuild, ...] = (),
    divergences: tuple[docs.Divergence, ...] = (), built: tuple[docs.ProgramTests, ...] = (),
    left_out: tuple[docs.LeftOutProgram, ...] = (), not_recorded: Mapping[docs.NotRecordedReason, int] | None = None,
    checked_builds: tuple[str, ...] = (), canary: docs.CanaryState = docs.CanaryState.NOT_DUE, complete: bool = True,
) -> docs.SessionReport:
    """A closed session's report; complete unless said otherwise."""
    return docs.SessionReport(
        host=host, ending=docs.SessionEnding.CLOSED, built=built, left_out=left_out, units=units,
        recordings=recordings, builds=builds, checked_builds=checked_builds, not_recorded=dict(not_recorded or {}), divergences=divergences,
        drawn=(), canary=canary, complete=complete,
    )


def reported(
    report_: docs.SessionReport, *, started_at: datetime = NOW, classes_on: frozenset[docs.TestUnitClass] = frozenset(),
) -> LegSession:
    """One test command's session, handed over at *started_at*, that left *report_*."""
    use = SessionUse.VOID if report_.void else SessionUse.REPORTED
    return LegSession('alpha', Leg.TEST, use, None, report_, False, False, False, classes_on, started_at=started_at)


def verify_record(
    *sessions: LegSession, role: VerifyRole = 'merge', host: str = 'runner-1',
    classes: frozenset[docs.TestUnitClass] = frozenset({RUST}),
) -> TestUnitsRecord:
    """The record of a *role* verify on *host* that allowed *classes*."""
    return TestUnitsRecord.of(DEPLOYED, sessions, classes=classes, role=role, host=host)


# --- the dispatcher's units access ---------------------------------------------------------------

#: The client a fake builder hands out; it is never run, only named.
CLIENT = Path('/opt/df/verify_units/bin/df_verify_units_client-0123456789abcdef')
DEPLOYED = DeployedSha(sha='d' * 40, indeterminate=False, dirty_wire_path=False)


class ClientBuilds:
    """A client builder answering its calls from *answers* in turn, the last one repeated, counting them."""

    def __init__(self, *answers: Path | dispatch.NoClient) -> None:
        self._answers = answers or (CLIENT,)
        self.calls = 0

    def __call__(self) -> Path | dispatch.NoClient:
        answer = self._answers[min(self.calls, len(self._answers) - 1)]
        self.calls += 1
        return answer


def class_record(unit_class: docs.TestUnitClass, state: docs.ClassState) -> ClassRecord:
    """The loop's record of *unit_class* in *state* since NOW, with nothing counted."""
    return dataclasses.replace(ClassRecord.started(unit_class, NOW), state=state)


def units_access(
    tmp_path: Path, *, store: TestUnitStore | None = None, registry: Registry | None = None,
    build_client: Callable[[], Path | dispatch.NoClient] | None = None,
    read_flake_debt: Callable[[], Sequence[DebtRow] | None] = list,
    persistent_lane: Callable[[Path], bool] = lambda _worktree: False,
    deployed: DeployedSha | None = DEPLOYED, clock: Callable[[], datetime] = lambda: NOW,
    collector_seams: collector.Seams = collector.REAL_SEAMS, task_server_url: str | None = None,
    host: str = 'runner-1', admission_wait_seconds: float = 30.0,
) -> dispatch.TestUnitsAccess:
    """A dispatcher's units access over a store and an A7 registry in one file under *tmp_path*, its
    sessions under tmp_path/verify_units, and a client that is built at once by default. It is
    the dispatcher of *host*. With a *task_server_url* it files its divergences there, as project tmp_path's
    or as dark-factory's. Its store waits *admission_wait_seconds* for its turn to admit."""
    db = tmp_path / 'verify_cache.db'
    store = store or TestUnitStore(db, clock=clock, admission_wait_seconds=admission_wait_seconds)
    filing = None if task_server_url is None else DivergenceFiling(
        tmp_path, store, EvidenceFiles.of(tmp_path), task_server_url,
        dark_factory_root=lambda: tmp_path / 'dark-factory', clock=clock,
    )
    return dispatch.TestUnitsAccess(
        store=store, registry=registry or Registry(db, clock=clock), filing=filing,
        deployed=deployed, sessions_root=tmp_path / 'verify_units', build_client=build_client or ClientBuilds(),
        read_flake_debt=read_flake_debt, persistent_lane=persistent_lane, clock=clock,
        collector_seams=collector_seams, host=lambda: host,
    )


# --- what a leg command leaves in its session directory ------------------------------------------


def first_use() -> journal.FirstUse:
    return journal.FirstUse(host='runner-1', pid=4242, sid=4242, cwd='/work/tree', at=NOW)


def entered(
    unit_dir: str = 'u-1', test_unit: str = 'fixture-core@debug$tests::adds', *,
    unit_temp: str = f'/nonexistent/{journal.UNIT_TEMP_PREFIX}1',
) -> journal.Entered:
    return journal.Entered(
        test_unit=test_unit, unit_class=RUST, attempt=1, limit_seconds=None, unit_dir=unit_dir, policy_key='p',
        untraced_reason=None, started_ns=1, pid=4243, cwd='/work/tree', unit_temp=unit_temp,
    )


def ended(unit_dir: str = 'u-1', *, exit_code: int | None = 0, signal: int | None = None) -> journal.Ended:
    return journal.Ended(
        unit_dir=unit_dir, exit_code=None if signal is not None else exit_code, signal=signal, stopped=False,
        cpu_seconds=0.5, wall_seconds=1.0,
    )


def replayed(test_unit: str = 'fixture-core@debug$tests::adds') -> journal.Replayed:
    return journal.Replayed(test_unit=test_unit, unit_class=RUST, attempt=1, started_ns=1, pid=4243, policy_key='p')


def leave(session_dir: Path, *records: journal.Record, report: docs.SessionReport | str | None = None) -> None:
    """Journals *records* in *session_dir* and writes *report* as its report.json, given as text when
    it is a document that does not load."""
    for record in records:
        journal.append(session_dir, record)
    if report is not None:
        text = report if isinstance(report, str) else docs.dump_report(report)
        (session_dir / journal.REPORT).write_text(text)
