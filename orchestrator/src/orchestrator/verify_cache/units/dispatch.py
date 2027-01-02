"""The dispatcher's side of the test-unit cache in a local verify
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 Which process does this, A8.6, R5, R9).

The dispatcher's units access decides once per verify, in prepare_verify, whether its test and lint
commands are handed sessions. A verify handed none names its OffReason: DF_VERIFY_CACHE=off, no
class switch at auto, the kill switch on or unreadable, no client, or a store that could not be
read. Otherwise it reads, off the event loop (I7), everything a session needs that only the
dispatcher knows: the kill switch, the store's pins, class records and recordings, and the flake
ledger. It writes the recordings once, into a verify directory under the sessions root, and leaving
the verify removes that directory.

prepare_recording does the same for an offline recording (A8.5): one class, always on, that is observed.

VerifySessions.session then gives each test or lint command a session of its own: a private
directory beside that one recordings file, holding its session.json, and the three variables that
hand it over. Only the allowed classes are in the session, each in its registry state, and those
the offline lane records are named unobserved. A command that is not its leg's first, or any command of
a retry verify, runs in a retry session. A persistent merge lane and a drift check start from a warm base. A leg env that forces the cache off is handed
nothing, and nor is a command whose session cannot be written. A session is entered when its
command's clock starts, since its stop_at counts from then. Once the command is done,
HandedSession.ended ends its session: it stops a collector still running, or, when none is, as after
a kill that took the collector too, deletes the units' temporary directories itself. It then reads
how the session ended (verify_record.LegSession) with the faults it journalled, since leaving the
session removes its directory. A session that cannot be ended or read back is unreported, with what
could be read of it, and never fails its command. The access's settle then gives the verify's record
its no-verdict: R1 from the sessions alone, else R2, every citation of a replay and of a program left
out backed by the store in one read, and none of a session that is not trusted because its host's
canary failed (state.py).
Once the verify's event is emitted, the access's admit admits what it brought (admit.py), one
admission into the registry at a time, files what the loop has to tell (notices.py), and asks for its divergences to be filed
(filing.py) in the background.

The client is built by the deployed checkout's own df_verify_units.py --build, as a subprocess,
once per access; a failed build is tried again at the next verify, and a client that is gone is built
again.
"""
from __future__ import annotations

import asyncio
import dataclasses
import functools
import logging
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

from shared.project_id import project_id_for_root
from shared.project_layout import orchestrator_data_dir
from shared.safe_io import atomic_write_text

from orchestrator import deployed_sha
from orchestrator.config import VerifyCacheConfig
from orchestrator.flake_ledger import DebtRow, ledger_db_path, read_open_debt
from orchestrator.merge_verify_facts import RunnerReason
from orchestrator.verify_cache.instants import utc_now
from orchestrator.verify_cache.modes import TestUnitClass, VerifyRole, forced_off
from orchestrator.verify_cache.registry import Registry
from orchestrator.verify_cache.units import collector, decide, journal, state
from orchestrator.verify_cache.units.admit import admit_verify
from orchestrator.verify_cache.units.documents import (
    CLIENT_VARIABLE,
    ON_VARIABLE,
    SESSION_VARIABLE,
    STOP_MARGIN_SECONDS,
    CanaryState,
    ClassState,
    DecisionReason,
    Divergence,
    FlakeDebt,
    Session,
    SessionRecordings,
    SessionReport,
    SpotCheck,
    dump_session,
    load_report,
)
from orchestrator.verify_cache.units.filing import DivergenceFiling
from orchestrator.verify_cache.units.flake_debt import units_in_debt
from orchestrator.verify_cache.units.notices import NoticeFiling
from orchestrator.verify_cache.units.pins import PinSubject
from orchestrator.verify_cache.units.state import HostRecord
from orchestrator.verify_cache.units.store import TestUnitStore
from orchestrator.verify_cache.units.verify_record import (
    CacheUse,
    LegSession,
    NoVerdict,
    OffReason,
    SessionUse,
    TestUnitsRecord,
    UnreportedReason,
)
from orchestrator.verify_evidence import Leg

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

logger = logging.getLogger(__name__)

#: The test-unit cache's entry, at the root of the deployed checkout.
ENTRY_NAME: Final = 'df_verify_units.py'
CLIENT_BUILD_TIMEOUT_SECS: Final = 300.0
#: How long the dispatcher waits for a collector still running after its command to stop.
COLLECTOR_STOP_SECONDS: Final = 60.0
#: The stop_at of a command nothing stops by a known time.
_NEVER: Final = datetime.max.replace(tzinfo=UTC)
#: What a verify event keeps of one session's faults, a row being no place for a journal.
MAX_FAULTS: Final = 8
MAX_FAULT_LENGTH: Final = 400
_CANARY_NEVER_ENDED: Final = 'the canary was due and no call of the session ended it'
#: Under the project's orchestrator data dir: the built client, and one directory per verify.
SESSIONS_ROOT_NAME: Final = 'verify_units'
_BIN_DIR: Final = 'bin'
_RECORDINGS: Final = 'recordings'
_SESSION_LEGS: Final = frozenset({Leg.TEST, Leg.LINT})
_NO_EXPORTS: Final[Mapping[str, str]] = MappingProxyType({})


@dataclass(frozen=True)
class NoClient:
    """Why the client could not be built."""

    reason: str


def build_client_in(checkout: Path | None, directory: Path) -> Path | NoClient:
    """The client built into *directory* by *checkout*'s own entry with this interpreter, as the
    path it prints; why not, in the build's first stderr line, when it cannot be."""
    if checkout is None:
        return NoClient('the running orchestrator code is in no git checkout')
    script = checkout / ENTRY_NAME
    if not script.is_file():
        return NoClient(f'{script} does not exist')
    try:
        built = subprocess.run(
            [sys.executable, str(script), '--build', str(directory)],
            cwd=checkout, capture_output=True, text=True, timeout=CLIENT_BUILD_TIMEOUT_SECS, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return NoClient(f'{script} --build did not finish: {exc}')
    if built.returncode != 0:
        return NoClient(next((line for line in built.stderr.splitlines() if line.strip()), f'exit {built.returncode}'))
    return Path(built.stdout.strip())


@dataclass(frozen=True)
class Off:
    """Why a verify, or one command of it, was handed no session, and the cause in its own words."""

    reason: OffReason
    detail: str | None = None


@dataclass(frozen=True)
class HandedSession:
    """What one leg command of *module* is handed: the variables naming its *session* directory, the
    classes on in it and when it was handed over, or none, and then why not."""

    module: str | None
    leg: Leg
    exports: Mapping[str, str]
    session: Path | Off
    classes_on: frozenset[TestUnitClass] = frozenset()
    started_at: datetime | None = None
    collector_seams: collector.Seams = field(default=collector.REAL_SEAMS, repr=False)

    def export_into(self, env: Mapping[str, str]) -> dict[str, str]:
        """*env* with this session's variables layered on."""
        return {**env, **self.exports}

    async def ended(self, *, timed_out: bool) -> LegSession:
        """How the command's session ended, once the command is done; *timed_out* is whether the
        dispatcher stopped it."""
        if isinstance(self.session, Off):
            return LegSession.off(self.module, self.leg, self.session.reason)
        session = await asyncio.to_thread(self._read, self.session, timed_out)
        if session.faults:
            logger.warning(
                'verify_cache.units.faults module=%s leg=%s ending=%s: %s',
                session.module, session.leg.value, session.use.value, '; '.join(session.faults),
            )
        return session

    def _read(self, session_dir: Path, timed_out: bool) -> LegSession:
        not_ended = _end_session(session_dir, self.collector_seams)
        journalled = _journalled(session_dir)
        faults = [*([] if not_ended is None else [not_ended]), *journalled.faults]
        report = reason = None
        if not_ended is not None or not journalled.readable:
            use, reason = SessionUse.UNREPORTED, UnreportedReason.SESSION_UNREADABLE
        elif not journalled.used:
            use = SessionUse.UNUSED
        else:
            found = _complete_report(session_dir)
            if isinstance(found, _NoReport):
                use, reason = SessionUse.UNREPORTED, found.reason
                faults.extend(found.faults)
            else:
                use, report = SessionUse.VOID if found.void else SessionUse.REPORTED, found
                faults[:0] = _left_undone(found, journalled.fell_back)
        return LegSession(
            self.module, self.leg, use, reason, report, journalled.failed_units, journalled.unended, timed_out,
            self.classes_on, _bounded(faults), started_at=self.started_at, fell_back=journalled.fell_back,
        )


def _left_undone(report: SessionReport, fell_back: Sequence[str]) -> tuple[str, ...]:
    """What no call of the session of *report*, whose units *fell_back*, did, though it needed doing for the
    cache to be used."""
    undecided = report.units_with_reason(DecisionReason.UNDECIDED)
    debt_unreadable = report.units_with_reason(DecisionReason.FLAKE_DEBT_UNREADABLE)
    return (
        *([_CANARY_NEVER_ENDED] if report.canary is CanaryState.DUE else []),
        *([f'run started {len(fell_back)} of its units, {fell_back[0]} the first, without the cache: it met a fault '
           f'before the test started'] if fell_back else []),
        *([f'no call decided {len(undecided)} of its units, {undecided[0]} the first: open or decide was not called for '
           f'them, failed or was given up on'] if undecided else []),
        *([f'the flake debt could not be read, so {len(debt_unreadable)} of its units ran, {debt_unreadable[0]} the first']
          if debt_unreadable else []),
    )


@dataclass(frozen=True)
class _Journalled:
    """What a session's journal says: whether the session was used, whether a unit ended in failure,
    whether one was left unended or given up on before it was entered (journal.units_given_up), the
    faults, a line that cannot be read among them, and the units that fell back (journal.units_fell_back);
    or, when the journal is not *readable*, only why. A session is unused only when its journal holds
    nothing but faults and runs that waited for its first use, since a line that cannot be read may have
    been that."""

    used: bool
    failed_units: bool
    unended: bool
    faults: tuple[str, ...]
    fell_back: tuple[str, ...] = ()
    readable: bool = True


def _journalled(session_dir: Path) -> _Journalled:
    try:
        lines, read_to = journal.read_lines(session_dir)
        cut_short = journal.ends_partway(session_dir, read_to)
    except Exception as exc:
        return _Journalled(True, False, False, (_said(exc),), readable=False)
    faults: list[str] = []
    records: list[journal.Record] = []
    for line in lines:
        if isinstance(line.record, journal.JournalError):
            faults.append(str(line.record))
            continue
        records.append(line.record)
        if isinstance(line.record, journal.Fault):
            faults.append(line.record.reason)
    if cut_short:
        faults.append(f'the journal ends partway through a line, at byte {read_to}')
    return _Journalled(
        used=cut_short or any(not isinstance(line.record, (journal.Fault, journal.Preparing)) for line in lines),
        failed_units=any(
            isinstance(record, journal.Ended) and (record.signal is not None or record.exit_code != 0)
            for record in records
        ),
        unended=bool(journal.units_without_end(records) or journal.units_given_up(records)),
        faults=tuple(faults),
        fell_back=journal.units_fell_back(records),
    )


def _bounded(faults: Iterable[str]) -> tuple[str, ...]:
    """The first MAX_FAULTS distinct *faults*, each cut to MAX_FAULT_LENGTH."""
    return tuple(dict.fromkeys(fault[:MAX_FAULT_LENGTH] for fault in faults))[:MAX_FAULTS]


def _end_session(session_dir: Path, seams: collector.Seams) -> str | None:
    """Ends a session whose command is done, leaving no unit's temporary directory behind; why not,
    when it could not. With no collector running only those are deleted: what it left uncollected
    nobody will read."""
    try:
        if not journal.collector_running(session_dir):
            collector.delete_unit_temps(session_dir)
            return None
        stopped = collector.stop(session_dir, seams.clock() + COLLECTOR_STOP_SECONDS, seams)
    except Exception as exc:
        return _said(exc)
    if isinstance(stopped, collector.Late):
        logger.warning('verify_cache.units.collector_late session=%s: %s', session_dir, stopped.reason)
    return None


@dataclass(frozen=True)
class _NoReport:
    """Why a used session has no complete report, and the fault reading it, if that is why."""

    reason: UnreportedReason
    faults: tuple[str, ...] = ()


def _complete_report(session_dir: Path) -> SessionReport | _NoReport:
    try:
        report = load_report((session_dir / journal.REPORT).read_bytes())
    except FileNotFoundError:
        return _NoReport(UnreportedReason.NO_REPORT)
    except Exception as exc:
        return _NoReport(UnreportedReason.REPORT_NOT_LOADED, (_said(exc),))
    return report if report.complete else _NoReport(UnreportedReason.INCOMPLETE_REPORT)


def _dispose(session_dir: Path, seams: collector.Seams) -> None:
    """Ends the session, logging why when it cannot, and removes its directory."""
    not_ended = _end_session(session_dir, seams)
    if not_ended is not None:
        logger.warning('verify_cache.units.session_not_ended session=%s: %s', session_dir, not_ended)
    shutil.rmtree(session_dir, ignore_errors=True)


@dataclass(frozen=True)
class _Asked:
    """What a run that wants sessions asks of them: a verify, or an offline recording. Its *classes* are
    those it allows, *unobserved* those of them whose units run without the tracer. In an
    *offline_recording* each is on whatever the registry says."""

    role: VerifyRole
    worktree: Path
    classes: frozenset[TestUnitClass]
    spot_check_share: float
    unobserved: frozenset[TestUnitClass] = frozenset()
    offline_recording: bool = False
    retry: bool = False
    dispatch_reason: str | None = None


@dataclass(frozen=True)
class _Prepared:
    """A verify handed sessions: its directory, the client, and the session every command's own
    session is made from, by its retry flag, spot-check seed and stop_at."""

    directory: Path
    client: Path
    template: Session
    clock: Callable[[], datetime]
    collector_seams: collector.Seams

    @property
    def classes_on(self) -> frozenset[TestUnitClass]:
        return frozenset(member for member, state in self.template.classes.items() if state is ClassState.ON)

    def exports(self, session_dir: Path) -> Mapping[str, str]:
        on = ','.join(member.value for member in TestUnitClass if member in self.classes_on)
        return MappingProxyType({CLIENT_VARIABLE: str(self.client), SESSION_VARIABLE: str(session_dir), ON_VARIABLE: on})

    def _stop_at(self, timeout: float | None) -> datetime:
        return _NEVER if timeout is None else self.clock() + timedelta(seconds=timeout + STOP_MARGIN_SECONDS)

    def write_session(
        self, leg: Leg, *, first_of_leg: bool, timeout: float | None, dispatcher_variables: frozenset[str],
    ) -> Path:
        """A new private directory for one *leg* command, holding its session.json; none is left
        when it cannot be written."""
        session_dir = Path(tempfile.mkdtemp(prefix=f'{leg.value}-', dir=self.directory))
        session = dataclasses.replace(
            self.template,
            retry=self.template.retry or not first_of_leg,
            spot_check=SpotCheck(self.template.spot_check.share, session_dir.name),
            stop_at=self._stop_at(timeout),
            dispatcher_variables=dispatcher_variables,
        )
        try:
            atomic_write_text(session_dir / journal.SESSION_FILE, dump_session(session))
        except BaseException:
            shutil.rmtree(session_dir, ignore_errors=True)
            raise
        return session_dir


@dataclass(frozen=True)
class VerifySessions:
    """One verify's sessions, or those of an *offline_recording*: prepared, or off for a reason; the deployed
    code that decides them, and the verify's role and host (None for a verify given no access)."""

    deployed: deployed_sha.DeployedSha | None
    _state: Off | _Prepared
    role: VerifyRole | None = None
    host: str | None = None
    offline_recording: bool = False

    @classmethod
    def off_for(
        cls, reason: OffReason, *, deployed: deployed_sha.DeployedSha | None, detail: str | None = None,
    ) -> VerifySessions:
        return cls(deployed, Off(reason, detail))

    @property
    def off(self) -> Off | None:
        return self._state if isinstance(self._state, Off) else None

    def second_run(self) -> VerifySessions:
        """The sessions of a verify's run again after a no-verdict: none."""
        return dataclasses.replace(self, _state=Off(OffReason.SECOND_RUN))

    def record(self, sessions: Iterable[LegSession]) -> TestUnitsRecord:
        """The record of *sessions*, run by this verify, the classes it allowed and those left unobserved."""
        state = self._state
        allowed = unobserved = frozenset()
        if isinstance(state, _Prepared):
            allowed, unobserved = frozenset(state.template.classes), state.template.unobserved_classes
        return TestUnitsRecord.of(
            self.deployed, sessions, classes=allowed, unobserved=unobserved, role=self.role, host=self.host,
            offline_recording=self.offline_recording)

    @asynccontextmanager
    async def session(
        self, module: str | None, leg: Leg, *, leg_env: Mapping[str, str], first_of_leg: bool,
        timeout: float | None, dispatcher_variables: frozenset[str] = frozenset(),
    ) -> AsyncIterator[HandedSession]:
        """What one *leg* command of *module*, run under *leg_env* for at most *timeout* seconds from
        now (None when nothing bounds it), is handed: none when its session cannot be written.
        *dispatcher_variables* are those the dispatcher gives this command alone, which its units
        therefore start without."""
        if leg not in _SESSION_LEGS:
            raise ValueError(f'the {leg.value} leg gets no test-unit session')
        state = self._state
        if isinstance(state, Off) or forced_off(leg_env):
            off = state if isinstance(state, Off) else Off(OffReason.FORCED_OFF, 'the leg env sets DF_VERIFY_CACHE=off')
            yield HandedSession(module, leg, _NO_EXPORTS, off)
            return
        started_at = state.clock()
        try:
            session_dir = await asyncio.to_thread(
                state.write_session, leg, first_of_leg=first_of_leg, timeout=timeout,
                dispatcher_variables=dispatcher_variables,
            )
        except Exception as exc:
            unwritten = _logged(Off(OffReason.NOT_PREPARED, _said(exc)))
        else:
            unwritten = None
        if unwritten is not None:
            yield HandedSession(module, leg, _NO_EXPORTS, unwritten)
            return
        try:
            yield HandedSession(
                module, leg, state.exports(session_dir), session_dir, state.classes_on, started_at, state.collector_seams)
        finally:
            await asyncio.to_thread(_dispose, session_dir, state.collector_seams)


class _ClientMemo:
    """The client once built, and the lock that builds it once."""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.path: Path | None = None


@dataclass(frozen=True, eq=False)
class TestUnitsAccess:
    """How a dispatcher's local verifies reach the test-unit cache: its store and the A7 registry
    holding the kill switch, the deployed code, where sessions are made, how divergences are filed and
    how somebody is told of the loop (None: they are not), and the seams that build the client, read
    the flake ledger, tell a persistent merge lane, tell the time and name the host its verifies run on."""

    __test__ = False

    store: TestUnitStore
    registry: Registry
    deployed: deployed_sha.DeployedSha | None
    sessions_root: Path
    build_client: Callable[[], Path | NoClient]
    read_flake_debt: Callable[[], Sequence[DebtRow] | None]
    persistent_lane: Callable[[Path], bool]
    clock: Callable[[], datetime] = utc_now
    collector_seams: collector.Seams = collector.REAL_SEAMS
    filing: DivergenceFiling | None = None
    notices: NoticeFiling | None = None
    host: Callable[[], str] = socket.gethostname
    _client: _ClientMemo = field(default_factory=_ClientMemo, init=False, repr=False)

    @classmethod
    def on_dispatcher(
        cls, project_root: Path, *, registry: Registry, deployed: deployed_sha.DeployedSha | None,
        persistent_lane: Callable[[Path], bool], task_server_url: str | None = None,
        escalation_queue: Callable[[], EscalationQueue | None] | None = None,
    ) -> TestUnitsAccess:
        """The access of the dispatcher of *project_root*, whose client its own deployed checkout builds.
        Its divergences are filed with the task server at *task_server_url*, if there is one, and its
        notices with the queue *escalation_queue* gives once there is one."""
        sessions_root = orchestrator_data_dir(project_root) / SESSIONS_ROOT_NAME
        store = TestUnitStore.of(project_root)
        return cls(
            store=store, registry=registry, deployed=deployed, sessions_root=sessions_root,
            build_client=functools.partial(build_client_in, deployed_sha.resolve_code_checkout(), sessions_root / _BIN_DIR),
            read_flake_debt=functools.partial(read_open_debt, ledger_db_path(project_root)),
            persistent_lane=persistent_lane,
            filing=None if task_server_url is None else DivergenceFiling.on_dispatcher(
                project_root, store=store, task_server_url=task_server_url),
            notices=None if escalation_queue is None else NoticeFiling(escalation_queue, project_id_for_root(project_root)),
        )

    @asynccontextmanager
    async def prepare_verify(
        self, config: VerifyCacheConfig, *, role: VerifyRole, worktree: Path, dispatch_reason: str | None,
        retry: bool, environ: Mapping[str, str] = os.environ,
    ) -> AsyncIterator[VerifySessions]:
        """One verify's sessions, under *config* as it is now; leaving removes the verify's directory."""
        classes = config.allowed_test_unit_classes()
        asked = _Asked(
            role, worktree, classes, config.units_spot_check_share,
            unobserved=classes.intersection(config.units_offline_recording), retry=retry, dispatch_reason=dispatch_reason,
        )
        async with self._sessions(asked, environ) as sessions:
            yield sessions

    @asynccontextmanager
    async def prepare_recording(
        self, config: VerifyCacheConfig, *, unit_class: TestUnitClass, worktree: Path,
        environ: Mapping[str, str] = os.environ,
    ) -> AsyncIterator[VerifySessions]:
        """The sessions of an offline recording of *unit_class* in *worktree* (A8.5), if *config* allows the
        class: it alone is in them, observed, and on, so a unit whose recording holds replays at once and only
        the rest are traced. None is drawn for a spot check, which a verify's are."""
        classes = config.allowed_test_unit_classes() & {unit_class}
        asked = _Asked('background', worktree, classes, spot_check_share=0.0, offline_recording=True)
        async with self._sessions(asked, environ) as sessions:
            yield sessions

    @asynccontextmanager
    async def _sessions(self, asked: _Asked, environ: Mapping[str, str]) -> AsyncIterator[VerifySessions]:
        state = await self._prepare(asked, environ)
        try:
            yield VerifySessions(self.deployed, state, asked.role, self.host(), asked.offline_recording)
        finally:
            if isinstance(state, _Prepared):
                await asyncio.to_thread(shutil.rmtree, state.directory, ignore_errors=True)

    async def _prepare(self, asked: _Asked, environ: Mapping[str, str]) -> Off | _Prepared:
        if forced_off(environ):
            return Off(OffReason.FORCED_OFF)
        if not asked.classes:
            return Off(OffReason.NO_CLASS_ALLOWED)
        try:
            policy = await self.registry.policy_state()
        except Exception as exc:
            return _logged(Off(OffReason.KILL_SWITCH_UNREADABLE, _said(exc)))
        if policy.is_disabled(self.clock()):
            return _logged(Off(OffReason.KILL_SWITCH, policy.reason))
        client = await self._built_client()
        if isinstance(client, NoClient):
            return _logged(Off(OffReason.NO_CLIENT, client.reason))
        try:
            return await self._read(asked, client)
        except Exception as exc:
            return _logged(Off(OffReason.NOT_PREPARED, _said(exc)))

    async def _built_client(self) -> Path | NoClient:
        memo = self._client
        async with memo.lock:
            if memo.path is None or not memo.path.is_file():
                built = await asyncio.to_thread(self.build_client)
                if isinstance(built, NoClient):
                    return built
                memo.path = built
            return memo.path

    async def _read(self, asked: _Asked, client: Path) -> _Prepared:
        recordings = await self.store.snapshot()
        pins = await self.store.pins()
        records = await self.store.class_records()
        host = await self.store.host_record(self.host())
        flake_debt = await asyncio.to_thread(self._debt_of, recordings)
        warm_base = (
            asked.dispatch_reason == RunnerReason.DRIFT_CHECK
            or await asyncio.to_thread(self.persistent_lane, asked.worktree))
        directory = await asyncio.to_thread(_write_recordings, self.sessions_root, recordings)
        template = Session(
            role=asked.role, retry=asked.retry, warm_base=warm_base,
            classes=MappingProxyType({
                member: ClassState.ON if asked.offline_recording
                else records[member].state if member in records else ClassState.LOG
                for member in TestUnitClass if member in asked.classes
            }),
            pinned_units=frozenset(pin.subject for pin in pins if pin.subject_kind is PinSubject.TEST_UNIT),
            pinned_programs=frozenset(pin.subject for pin in pins if pin.subject_kind is PinSubject.PROGRAM),
            flake_debt=flake_debt,
            spot_check=SpotCheck(asked.spot_check_share, ''),
            canary=CanaryState.DUE if state.canary_due(host, self.clock()) else CanaryState.NOT_DUE,
            stop_at=self.clock(),
            recordings=str(directory / _RECORDINGS),
            unobserved_classes=asked.unobserved,
        )
        return _Prepared(directory, client, template, self.clock, self.collector_seams)

    def _debt_of(self, recordings: SessionRecordings) -> FlakeDebt:
        return units_in_debt(
            self.read_flake_debt(), ((cited.run.unit_class, cited.run.test_unit) for cited in recordings.runs),
        )

    async def settle(self, record: TestUnitsRecord, *, passed: bool) -> TestUnitsRecord:
        """*record* with its no-verdict: R1's for a verify that *passed* or not, else R2's when a
        citation of a replay or of a program left out names no live recording, or a session that rests on
        them is not trusted. A store
        that cannot be read backs nothing."""
        no_verdict = record.no_verdict_for(passed)
        if no_verdict is not None or not record.rests_on_replays:
            return record.settled(no_verdict)
        cited = tuple(dict.fromkeys(record.replay_citations))
        try:
            doubted = record.without(state.believed(record, await self._host_of(record)))
            backed = await self.store.backed(cited) - frozenset(doubted.replay_citations)
        except Exception as exc:
            logger.warning('verify_cache.units.backing_unreadable citations=%d: %s', len(cited), _said(exc))
            return record.settled(NoVerdict.UNBACKED, cited)
        unbacked = tuple(citation for citation in cited if citation not in backed)
        return record.settled(NoVerdict.UNBACKED if unbacked or doubted.rests_on_replays else None, unbacked)

    async def _host_of(self, record: TestUnitsRecord) -> HostRecord | None:
        """The row of *record*'s host as what its own canaries found will leave it once admitted."""
        if record.host is None:
            return None
        host = await self.store.host_record(record.host)
        return state.canaries_noted(host or HostRecord(record.host), record, self.clock()).record

    async def admit(self, record: TestUnitsRecord, *, evidence_event_id: int, run_id: str) -> None:
        """Admit what *record*'s verify brought, citing verify event *evidence_event_id* of run *run_id*,
        whatever the verdict (R3), tell what there is to tell, and have what diverged filed, without
        waiting for it. A verify that asked nothing of the cache opens no store. A failure is logged and
        never raised, so it changes no verdict and no emitted row."""
        if record.cache_use is CacheUse.NOT_ASKED:
            return
        try:
            await self.admit_or_raise(record, evidence_event_id=evidence_event_id, run_id=run_id)
        except Exception as exc:
            logger.warning(
                'verify_cache.units.not_admitted event=%d reports=%d: %s', evidence_event_id, len(record.reports), _said(exc),
            )
        if self.notices is not None:
            try:
                await self.notices.file_pending(self.store)
            except Exception as exc:
                logger.warning('verify_cache.units.nothing_told event=%d: %s', evidence_event_id, _said(exc))
        if self.filing is not None and record.reports:
            self.filing.ask(run_id)

    async def admit_or_raise(self, record: TestUnitsRecord, *, evidence_event_id: int, run_id: str) -> None:
        """Admit what *record* brought, citing event *evidence_event_id* of run *run_id*, when it is this
        access's turn. What diverged is pinned with its evidence kept, and neither filed nor told: admit does
        that after a verify, for whatever is waiting."""
        async with self.store.admitting():
            await admit_verify(
                self.store, record, evidence_event_id=evidence_event_id, run_id=run_id,
                keep_evidence=self._keep_evidence,
            )

    async def _keep_evidence(self, divergences: Iterable[Divergence]) -> None:
        if self.filing is not None:
            await self.filing.keep_evidence(divergences)


def _write_recordings(sessions_root: Path, recordings: SessionRecordings) -> Path:
    """A new verify directory under *sessions_root* holding *recordings*, its slices beside them."""
    sessions_root.mkdir(parents=True, exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix='verify-', dir=sessions_root.absolute()))
    try:
        decide.write_recordings(directory / _RECORDINGS, recordings)
    except BaseException:
        shutil.rmtree(directory, ignore_errors=True)
        raise
    return directory


def _said(exc: BaseException) -> str:
    return f'{type(exc).__name__}: {exc}'


def _logged(off: Off) -> Off:
    logger.warning('verify_cache.units.off reason=%s detail=%s', off.reason.value, off.detail)
    return off
