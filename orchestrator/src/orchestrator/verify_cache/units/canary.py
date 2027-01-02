"""The canary of the test-unit cache (plans/verify-result-cache-prd-a8-recorded-runs.md A8.6): a small
program of dark-factory's own that shows, once a day on each host, that observing, checking and
classifying work there.

Its one unit passes while ``hidden`` has the size it was recorded at, which it only asks about, so no
observation keeps it, and it reads the content of ``visible``, which one does. run_canary makes it a
git checkout of its own and runs three sessions over it: one records the unit; in the next the size of
``hidden`` has changed, so the recording must still hold and the unit's failure must come out as one
missed input; in the last the content of ``visible`` has changed, so the recording must not hold. What
decides, collects and reports is the code a verify runs, called in this process. Only the client and
the later-run calls it makes are processes, since starting a Python per call is most of a canary's
cost on a loaded host.

Everything it makes lies in a new directory under the one it is given, no registry is involved, and
nothing is pinned, filed or counted. It raises for nothing: a canary that could not finish has failed.
"""
from __future__ import annotations

import os
import signal
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Final

from df_child_trace import NotTracing, Tracer, probe_tracer

from orchestrator.verify_cache.instants import utc_now
from orchestrator.verify_cache.units import client_setup, collector, decide, journal
from orchestrator.verify_cache.units import session as session_report
from orchestrator.verify_cache.units.client_setup import CanaryRun
from orchestrator.verify_cache.units.documents import (
    POLICY_SCHEMA,
    SESSION_VARIABLE,
    SESSION_VARIABLE_PREFIX,
    STARTER_VARIABLE,
    CanaryState,
    Citation,
    CitedRun,
    ClassState,
    DivergenceKind,
    FlakeDebt,
    Session,
    SessionRecordings,
    SessionReport,
    SpotCheck,
    TestUnitClass,
    TestUnitDecision,
    dump_session,
)
from orchestrator.verify_cache.units.observations import Ask, Checkout

#: How long a canary may take. It costs seconds, or a minute on a very loaded host, so only one that
#: hangs meets this.
CANARY_SECONDS: Final = 300.0
#: How long the processes of a client stopped at the bound have to be gone.
_GONE_SECONDS: Final = 10.0
_LOOK_AGAIN_SECONDS: Final = 0.01
_UNIT: Final = 'canary.sh'
_VISIBLE, _HIDDEN = 'visible', 'hidden'
_HIDDEN_AS_RECORDED: Final = 'hidden\n'
_SCRIPT: Final = f'cat {_VISIBLE} > /dev/null\ntest "$(stat -c %s {_HIDDEN})" = {len(_HIDDEN_AS_RECORDED)}\n'
#: Linux's CLOCK_REALTIME_COARSE, which Python's time module does not name: the clock a unit's start,
#: and a file's change, are taken from.
_CLOCK_REALTIME_COARSE: Final = 5


@dataclass(frozen=True)
class Seams:
    """What a canary asks of the world: the tracer's *shim* and its probe, how an observation is asked
    again in a checkout, the wall clock, how long it may take and how long its sessions last."""

    shim: Path
    probe: Callable[[Path], Tracer | NotTracing] = probe_tracer
    ask_in: Callable[[Checkout], Ask] = decide.ask_in
    clock: Callable[[], datetime] = utc_now
    seconds: float = CANARY_SECONDS
    session_lasts: timedelta = timedelta(hours=1)


class _Failed(Exception):
    """What did not work, for a reader."""


def run_canary(directory: Path, client: Path, seams: Seams) -> CanaryRun:
    """Runs the canary with the built *client* in a new directory under *directory*, where what an earlier
    one that was cut off left cannot meet it. Everything it starts has ended when it returns. When this
    process is killed first, the client and its unit are killed with it, and what they started ends by
    itself."""
    try:
        directory.mkdir(parents=True, exist_ok=True)
        _Canary(Path(tempfile.mkdtemp(dir=directory)), client, seams).run()
    except _Failed as failed:
        return CanaryRun(CanaryState.FAILED, str(failed))
    except Exception as exc:
        return CanaryRun(CanaryState.FAILED, f'{type(exc).__name__}: {exc}')
    return CanaryRun(CanaryState.PASSED)


@dataclass(frozen=True)
class _Canary:
    directory: Path
    client: Path
    seams: Seams
    _started: float = field(default_factory=time.monotonic)

    @property
    def _checkout(self) -> Path:
        return self.directory / 'checkout'

    def run(self) -> None:
        self._make_checkout()
        recorded = self._record()
        self._check_hidden(recorded)
        self._check_visible(recorded)

    def _make_checkout(self) -> None:
        (self.directory / 'tmp').mkdir()
        self._checkout.mkdir()
        self._write('policy.toml', f'schema = "{POLICY_SCHEMA}"\n')
        self._write(_UNIT, _SCRIPT)
        self._write(_VISIBLE, 'visible\n')
        self._write(_HIDDEN, _HIDDEN_AS_RECORDED)
        for command in (['init', '--quiet'], ['add', '--all']):
            subprocess.run(
                ['git', *command], cwd=self._checkout, check=True, capture_output=True, timeout=self.left())
        _wait_until_older_than_now(self._checkout / _HIDDEN)

    def _write(self, name: str, text: str) -> None:
        (self._checkout / name).write_text(text)

    def _record(self) -> CitedRun:
        """Observing works as far as recording goes: the unit passes and is recorded."""
        inner = self._session('record', None)
        inner.decide()
        report = inner.run()
        if len(report.recordings) != 1:
            why = ', '.join(reason.value for reason in report.not_recorded) or ', '.join(
                unit.ended.value for unit in report.units) or 'it was not entered'
            raise _Failed(f'observing does not work: its unit was not recorded: {why}')
        return CitedRun(Citation(1, 1), report.recordings[0])

    def _check_hidden(self, recorded: CitedRun) -> None:
        """Checking and classifying work: a change no observation shows is found out by a real run."""
        self._write(_HIDDEN, 'hidden, and longer than it was\n')
        inner = self._session('hidden', recorded)
        decided = inner.decide()
        if decided.decision is not TestUnitDecision.WOULD_REPLAY:
            raise _Failed(f'checking does not work: with its {_HIDDEN} input changed its recording should still hold, '
                          f'and its unit ran for {decided.reason}')
        found = [divergence.kind for divergence in inner.run().divergences]
        if found != [DivergenceKind.MISSED_INPUT]:
            came = ' and '.join(kind.value for kind in found) or 'nothing'
            raise _Failed(f'classifying does not work: the change of its {_HIDDEN} input came out as {came}, '
                          f'not as one {DivergenceKind.MISSED_INPUT.value}')

    def _check_visible(self, recorded: CitedRun) -> None:
        """Observing works: a change of what the unit read keeps its recording from holding."""
        self._write(_HIDDEN, _HIDDEN_AS_RECORDED)
        self._write(_VISIBLE, 'visible, and changed\n')
        decided = self._session('visible', recorded).decide()
        if decided.held is not None or decided.unheld is None or decided.unheld.path != _VISIBLE:
            raise _Failed(f'observing does not work: with its {_VISIBLE} input changed its recording should not hold for '
                          f'that, and its unit was decided {decided.decision.value} for {decided.reason.value}')

    def _session(self, name: str, recorded: CitedRun | None) -> _Inner:
        """A session of its own, infra in log, whose recordings hold *recorded* alone."""
        directory = self.directory / name
        directory.mkdir()
        recordings = directory / 'recordings'
        decide.write_recordings(recordings, SessionRecordings(() if recorded is None else (recorded,), ()))
        session = Session(
            role='task', retry=False, warm_base=False, classes={TestUnitClass.INFRA: ClassState.LOG},
            pinned_units=frozenset(), pinned_programs=frozenset(), flake_debt=FlakeDebt(True, frozenset()),
            spot_check=SpotCheck(0.0, name), canary=CanaryState.NOT_DUE,
            stop_at=self.seams.clock() + self.seams.session_lasts, recordings=str(recordings),
        )
        (directory / journal.SESSION_FILE).write_text(dump_session(session))
        policy = self._checkout / 'policy.toml'
        conf = client_setup.prepare(
            directory, policy, shim=self.seams.shim, probe=self.seams.probe, spawn_collector=lambda _session: None,
            host='canary', clock=self.seams.clock, top_level=client_setup.git_top_level, canary=_never_due,
        )
        return _Inner(self, directory, policy, conf.name)

    def left(self) -> float:
        """The seconds left of the canary's; _Failed once there are none."""
        left = self._started + self.seams.seconds - time.monotonic()
        if left <= 0:
            raise _Failed(f'it did not finish within {self.seams.seconds:.0f} s')
        return left

    def run_client(self, arguments: list[str], session_dir: Path) -> None:
        """Runs the client for *session_dir* in a process session of its own, and returns once every process
        of that session has ended: when the client is back, the unit's tracer may still be writing its
        trace. What still runs once the canary's time is over is killed."""
        env = {name: value for name, value in os.environ.items() if not name.startswith(SESSION_VARIABLE_PREFIX)}
        client = subprocess.Popen(
            [str(self.client), *arguments], cwd=self._checkout, start_new_session=True,
            env={**env, 'TMPDIR': str(self.directory / 'tmp'), SESSION_VARIABLE: str(session_dir),
                 STARTER_VARIABLE: str(os.getpid())},
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            client.wait(self.left())
            while collector.running_in_session(client.pid):
                self.left()
                time.sleep(_LOOK_AGAIN_SECONDS)
        except (_Failed, subprocess.TimeoutExpired) as exc:
            raise _Failed(f'it did not finish within {self.seams.seconds:.0f} s') from exc
        finally:
            _end_session(client)


@dataclass(frozen=True)
class _Inner:
    """One of the canary's sessions: its directory, and the policy its conf *key* is of."""

    canary: _Canary
    directory: Path
    policy: Path
    key: str

    def decide(self) -> decide.Decided:
        return decide.decide_at_run(
            self.directory, TestUnitClass.INFRA, _UNIT, collector.checkout_from_conf(self.directory, self.key),
            ask_in=self.canary.seams.ask_in,
        )

    def run(self) -> SessionReport:
        """The session's report once its unit ran."""
        self.canary.run_client([
            'run', '--class', TestUnitClass.INFRA.value, '--unit', _UNIT, '--attempt', '1', '--policy', str(self.policy),
            '--', 'sh', _UNIT,
        ], self.directory)
        stopped = collector.stop(self.directory, time.monotonic() + self.canary.left())
        if isinstance(stopped, collector.Late):
            raise _Failed(f'its unit was not collected: {stopped.reason}')
        return session_report.build_report(self.directory)


def _never_due(directory: Path) -> CanaryRun:
    raise _Failed(f'a session of the canary itself was due one, in {directory}')


def _end_session(leader: subprocess.Popen[bytes]) -> None:
    """Kills every process still running of the session *leader* leads."""
    deadline = time.monotonic() + _GONE_SECONDS
    while running := collector.running_in_session(leader.pid):
        for pid in running:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                continue
        leader.poll()
        if time.monotonic() > deadline:
            raise _Failed(f'the processes {sorted(running)} of its client could not be stopped')
        time.sleep(_LOOK_AGAIN_SECONDS)
    leader.poll()


def _wait_until_older_than_now(path: Path) -> None:
    """Returns once *path* last changed before now as a unit's start is taken: one that changed in the
    same tick could have changed since."""
    changed = path.stat().st_ctime_ns
    while time.clock_gettime_ns(_CLOCK_REALTIME_COARSE) <= changed:
        time.sleep(0.001)
