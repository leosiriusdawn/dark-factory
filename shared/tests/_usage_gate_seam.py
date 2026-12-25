"""Public-seam tools for the UsageGate suites that used to reach into the gate.

``test_usage_gate_exhaustive.py``, ``test_probe_loop.py`` and
``test_auth_failed.py`` drive a real :class:`shared.usage_gate.UsageGate`
through its public calls only (S20 κ1, task 9860), and these are the tools they
share for it. Consumers import this module by bare name: ``conftest.py`` puts
``shared/tests`` on ``sys.path``, and the leading underscore keeps pytest from
collecting it. Nothing here names a private attribute of the gate.

- :func:`token_for` is the OAuth token each suite's ``make_gate`` gives an
  account, and :func:`reset_ahead` a future reset a cap banner can carry.
- :func:`account` reads one account's :class:`AccountSnapshot` by name.
- :func:`failed_attempt` is a failed CLI attempt carrying banner text;
  :func:`held_lease` a lease an in-flight sibling call took before later
  edges, whose late verdict goes through the Q4 stale-lease path; and
  :func:`foreign_lease` a lease on an account a SIGHUP reload removed: its token
  resolves to no account, and it is also stale, so an observe on it takes the
  Q4 stale-lease path too.
- :class:`SleepRecorder` stands in for ``asyncio.sleep`` while the gate's
  probe loops run (they take no clock): it records each wait, returns at once
  a given number of times, then parks until ``gate.shutdown()`` cancels the
  loop or the test releases it.
- :func:`pass_a_clock_tick` makes two reads of a running pause clock differ.
- :class:`RecordingCostStore` is a cost store whose rows a test reads, and
  awaits, instead of patching the gate's event writer.
- :func:`install_probe_cli`, :func:`pin_inert_probe_cli`,
  :func:`break_probe_cli` and :func:`install_env_recording_probe_cli` pin the
  ``CLAUDE_BINARY`` override the probe spawns, so a probe the gate starts runs
  a fake CLI (or fails to spawn) and never the real one.
- ``SERVED``, ``BUDGET_ABORT``, ``NOT_SERVED``, :func:`cap_result` and
  :func:`auth_rejected` are canned probe stdouts, one per probe verdict.
- :func:`capture_sighup` captures the SIGHUP callback the gate registers with
  the running loop, so a test triggers it without sending a real signal.
- :class:`TaskWatch` awaits the tasks a gate started (its loops, its row
  writes) until they end on their own, re-raising a failure inside one.
- :func:`spawn_fault_log` reads the per-account consecutive spawn-fault
  counts the gate narrates in its ERROR lines: the one place that parses them.
- :func:`isolate_dotenv` stops a re-probe or SIGHUP from loading the
  checkout's ``.env`` into the test process.

Completion is always an event (a cost row, the recorder parking, the gate's
own ``flush_events``), never a wall-clock wait.
"""

from __future__ import annotations

import asyncio
import json
import re
import signal
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from shared import usage_gate
from shared.account_state import AccountLease, AccountSnapshot
from shared.cli_result import AgentResult
from shared.testing_fake_claude import FakeClaudeCli, install_fake_claude_cli
from shared.usage_gate import UsageGate

__all__ = [
    'BUDGET_ABORT',
    'NOT_SERVED',
    'SERVED',
    'CapturedSighup',
    'CostRow',
    'EnvRecordingProbeCli',
    'ProbeRun',
    'RecordingCostStore',
    'SleepRecorder',
    'TaskWatch',
    'account',
    'auth_rejected',
    'break_probe_cli',
    'cap_result',
    'capture_sighup',
    'failed_attempt',
    'foreign_lease',
    'held_lease',
    'install_env_recording_probe_cli',
    'install_probe_cli',
    'isolate_dotenv',
    'pass_a_clock_tick',
    'pin_inert_probe_cli',
    'reset_ahead',
    'spawn_fault_log',
    'token_for',
]

#: The real ``asyncio.sleep``, captured before any test installs a recorder.
_REAL_SLEEP = asyncio.sleep


# ── accounts and resets ──────────────────────────────────────────────────────


def token_for(name: str) -> str:
    """The OAuth token each suite's ``make_gate`` puts in the env for account *name*."""
    return f'fake-token-{name}'


def reset_ahead(delta: timedelta) -> datetime:
    """An aware, whole-minute instant at least *delta* from now: a reset a cap banner can carry."""
    return (datetime.now(UTC) + delta).replace(second=0, microsecond=0) + timedelta(minutes=1)


def account(gate: UsageGate, name: str) -> AccountSnapshot:
    """The snapshot of account *name* from ``gate.account_snapshot()``."""
    for snap in gate.account_snapshot():
        if snap.name == name:
            return snap
    raise LookupError(f'the gate has no account {name!r}; it has {list(gate.account_names)}')


# ── attempts and leases ──────────────────────────────────────────────────────


def failed_attempt(text: str) -> AgentResult:
    """A failed CLI attempt carrying *text* on stderr, at no cost.

    Zero-cost so that observing it moves neither ``cumulative_cost`` nor a
    session budget: a suite asserting on either counts only its own costs.
    """
    return AgentResult(success=False, output='', stderr=text, cost_usd=0.0)


def held_lease(gate: UsageGate, name: str) -> AccountLease:
    """Lease account *name* alone, as an in-flight sibling call holds it; return the lease.

    Take it BEFORE the edges a test then drives: a verdict observed later on
    ``InvokeSlot(gate, held)`` reaches the account through the Q4 stale-lease
    path (a ``lease_stale`` row, a WARNING, then the transition), which is
    the only public way a second verdict reaches a CAPPED or AUTH_FAILED
    account. Leasing a PROBING account claims its probe slot. Raises
    ValueError, naming *name* and the lease the gate gave instead, when the
    gate will not lease *name* alone.
    """
    others = [other for other in gate.account_names if other != name]
    lease = gate.try_lease(exclude=others)
    if lease is None or lease.name != name:
        raise ValueError(f'held_lease: account {name!r} could not be leased alone (got {lease!r})')
    return lease


def foreign_lease(token: str = 'unknown-token') -> AccountLease:
    """A lease on account ``'gone'``, as a SIGHUP reload that removed the account leaves it.

    No account of the gate holds *token*, so a cap observed on it resolves to
    no account: ``UNATTRIBUTED_CAP``, with no account state changed. The gate
    has no account ``'gone'`` either, so the lease is also stale
    (``gate.lease_is_current`` is False): every observe on it first takes the
    Q4 stale-lease path, logging a 'stale lease' WARNING and firing a
    ``lease_stale`` cost event for ``'gone'``. A test counting WARNINGs or
    cost rows sees those too.
    """
    return AccountLease(name='gone', token=token, generation=0)


# ── the probe loops' sleep ───────────────────────────────────────────────────


class SleepRecorder:
    """A stand-in for ``asyncio.sleep`` while the gate's resume and auth re-probe loops run.

    Install it with :meth:`install` before the gate starts a loop. It replaces
    ``asyncio.sleep`` process-wide for the rest of the test, not only in the
    gate's loops: any other positive sleep is recorded and parked the same way,
    ``shared.proc_group``'s poll after a probe is cancelled, timed out or
    fails to read among them. A test that cancels a gate mid-probe with a
    recorder installed sees that poll in :attr:`slept`, or hangs on it once
    the recorder parks. A non-positive delay is passed to the real sleep,
    so a test's own ``await asyncio.sleep(0)`` yields still yield. Each
    positive delay is appended to :attr:`slept`. The first *returns* of them
    call ``on_sleep(index)`` (when given; ``index`` counts from 0) and return
    after one real zero yield, as if the time had passed. The next one parks:
    :attr:`parked` is set and the caller waits until ``gate.shutdown()``
    cancels it (both gate loops return on a cancelled sleep) or the test calls
    :meth:`release`.
    """

    def __init__(
        self, returns: int = 0, on_sleep: Callable[[int], object] | None = None,
    ) -> None:
        self.returns = returns
        self.on_sleep = on_sleep
        self.slept: list[float] = []
        self.parks = 0
        self.parked = asyncio.Event()
        self._parked_more = asyncio.Condition()
        self._never = asyncio.Event()

    def install(self, monkeypatch: pytest.MonkeyPatch) -> SleepRecorder:
        """Put this recorder in place of ``asyncio.sleep`` for the test; return it."""
        monkeypatch.setattr(asyncio, 'sleep', self)
        return self

    async def __call__(self, delay: float, result: Any = None) -> Any:
        if delay <= 0:
            return await _REAL_SLEEP(delay, result)
        index = len(self.slept)
        self.slept.append(delay)
        if index < self.returns:
            if self.on_sleep is not None:
                self.on_sleep(index)
            await _REAL_SLEEP(0)
            return result
        self.parks += 1
        self.parked.set()
        async with self._parked_more:
            self._parked_more.notify_all()
        await self._never.wait()
        return result

    def release(self) -> None:
        """Let every sleep parked so far return, as if its time had passed.

        A later sleep follows the *returns* rule again (raise :attr:`returns`
        to let more of them pass).
        """
        self._never.set()
        self._never = asyncio.Event()

    async def wait_parked(self, count: int = 1) -> None:
        """Return once *count* sleeps have parked."""
        async with self._parked_more:
            await self._parked_more.wait_for(lambda: self.parks >= count)


# ── the pause clock ──────────────────────────────────────────────────────────


def pass_a_clock_tick() -> None:
    """Return once ``datetime.now(UTC)`` reads later than it did on entry.

    The gate's pause clock is ``datetime.now(UTC)`` with no injected clock, and
    two reads of it can fall in one microsecond. A test that checks the pause
    clock stopped (two equal ``total_pause_secs`` reads), or that a pause took
    some time, calls this between the two events so that a clock still running
    always reads differently. It spins for one clock tick, a microsecond: it
    waits for no event and no deadline, so its outcome does not move with host
    load.
    """
    entered = datetime.now(UTC)
    while datetime.now(UTC) <= entered:
        pass


# ── cost rows ────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class CostRow:
    """One ``account_events`` row the gate wrote, its details parsed from JSON."""

    account_name: str
    event_type: str
    details: Mapping[str, Any] | None
    project_id: str | None = None
    run_id: str | None = None


class RecordingCostStore:
    """A cost store that keeps every account event the gate writes, in order.

    The gate writes its rows from fire-and-forget tasks, so a test reads
    :attr:`rows` after ``await gate.flush_events()``, or awaits
    :meth:`wait_for` for a row a background loop writes. With *fail_with*
    every write raises it instead (the gate logs and swallows it); the
    attempt is still counted in :attr:`attempts`.
    """

    def __init__(self, fail_with: BaseException | None = None) -> None:
        self.fail_with = fail_with
        self.rows: list[CostRow] = []
        self.attempts = 0
        self._saved = asyncio.Condition()

    async def save_account_event(
        self,
        *,
        account_name: str,
        event_type: str,
        project_id: str | None,
        run_id: str | None,
        details: str | None,
        created_at: str,
    ) -> None:
        self.attempts += 1
        if self.fail_with is not None:
            raise self.fail_with
        parsed = json.loads(details) if details else None
        self.rows.append(CostRow(account_name, event_type, parsed, project_id, run_id))
        async with self._saved:
            self._saved.notify_all()

    def of_type(self, event_type: str) -> list[CostRow]:
        """The rows of *event_type* saved so far, oldest first."""
        return [row for row in self.rows if row.event_type == event_type]

    async def wait_for(self, event_type: str, count: int = 1) -> list[CostRow]:
        """Return the rows of *event_type* once at least *count* were saved."""
        async with self._saved:
            await self._saved.wait_for(lambda: len(self.of_type(event_type)) >= count)
        return self.of_type(event_type)


# ── the probe's CLI ──────────────────────────────────────────────────────────


def _result_line(**fields: object) -> str:
    return json.dumps({'type': 'result', 'num_turns': 1, 'total_cost_usd': 0.002, **fields})


#: A probe the API served: verdict SERVED.
SERVED = _result_line(subtype='success', is_error=False, result='ok')
#: The probe's local budget abort, which proves service: verdict SERVED.
BUDGET_ABORT = _result_line(subtype='error_max_budget_usd', is_error=True, result='')
#: A probe that ran and proved nothing: verdict NOT_SERVED.
NOT_SERVED = _result_line(subtype='error_during_execution', is_error=True, result='')


def cap_result(text: str) -> str:
    """A probe answered with the cap or near-cap banner *text*: verdict CAPPED."""
    return _result_line(subtype='success', is_error=True, result=text)


def auth_rejected(status: int = 401) -> str:
    """A probe the API rejected with HTTP *status* (401/403): verdict AUTH_REJECTED."""
    return _result_line(
        subtype='success', is_error=True, api_error_status=status,
        result='Invalid authentication credentials',
    )


def _probe_cli_root(tmp_path: Path) -> Path:
    """A fresh directory per fake, so a second install never reuses a first's run counter."""
    return Path(tempfile.mkdtemp(prefix='probe-cli-', dir=tmp_path))


def _pin(monkeypatch: pytest.MonkeyPatch, executable: Path | str) -> None:
    monkeypatch.setenv('CLAUDE_BINARY', str(executable))
    monkeypatch.delenv('DF_AGENT_CPU_GOVERN', raising=False)


def install_probe_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, responses: Sequence[str],
) -> FakeClaudeCli:
    """Pin ``CLAUDE_BINARY`` at a fake CLI answering *responses* in order.

    Once they are spent each run exits 3 with empty stdout: NOT_SERVED.
    """
    fake = install_fake_claude_cli(_probe_cli_root(tmp_path), responses)
    _pin(monkeypatch, fake.executable)
    return fake


def pin_inert_probe_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeClaudeCli:
    """Pin ``CLAUDE_BINARY`` at a fake with no answers: a stray probe is NOT_SERVED, never real."""
    return install_probe_cli(tmp_path, monkeypatch, [])


def break_probe_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    """Pin ``CLAUDE_BINARY`` at a path that does not exist, so a probe cannot spawn.

    Returns that path, the binary a spawn fault names.
    """
    missing = _probe_cli_root(tmp_path) / 'missing' / 'claude'
    _pin(monkeypatch, missing)
    return str(missing)


@dataclass(frozen=True)
class ProbeRun:
    """What one run of the env-recording fake saw at spawn."""

    argv: list[str]
    token: str | None
    config_dir: str | None
    config_dir_existed: bool
    credentials_file_existed: bool
    api_key_present: bool


_ENV_RECORDER_TEMPLATE = '''#!{interpreter} -I
import json
import os
import sys

config_dir = os.environ.get('CLAUDE_CONFIG_DIR')
with open({runs_log!r}, 'a') as log:
    log.write(json.dumps({{
        'argv': sys.argv[1:],
        'token': os.environ.get('CLAUDE_CODE_OAUTH_TOKEN'),
        'config_dir': config_dir,
        'config_dir_existed': bool(config_dir) and os.path.isdir(config_dir),
        'credentials_file_existed': bool(config_dir) and os.path.exists(
            os.path.join(config_dir, '.credentials.json')
        ),
        'api_key_present': 'ANTHROPIC_API_KEY' in os.environ,
    }}) + '\\n')
os.execv({answerer!r}, [{answerer!r}, *sys.argv[1:]])
'''


@dataclass(frozen=True)
class EnvRecordingProbeCli:
    """The installed env-recording fake: the executable pinned, and its runs."""

    executable: Path
    answerer: FakeClaudeCli
    runs_log: Path

    def runs(self) -> list[ProbeRun]:
        """Each run's argv and environment, oldest first."""
        if not self.runs_log.exists():
            return []
        return [
            ProbeRun(**json.loads(line))
            for line in self.runs_log.read_text().splitlines() if line
        ]


def install_env_recording_probe_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, responses: Sequence[str] = (),
) -> EnvRecordingProbeCli:
    """Pin ``CLAUDE_BINARY`` at a fake that records each run's env, then answers *responses*.

    Each run appends its argv, ``CLAUDE_CODE_OAUTH_TOKEN``,
    ``CLAUDE_CONFIG_DIR``, whether that directory and a ``.credentials.json``
    in it existed, and whether ``ANTHROPIC_API_KEY`` was set, then hands over to an
    :func:`install_fake_claude_cli` fake answering *responses* in order.
    """
    root = _probe_cli_root(tmp_path)
    answerer = install_fake_claude_cli(root / 'answerer', responses)
    runs_log = root / 'runs.jsonl'
    executable = root / 'claude'
    executable.write_text(_ENV_RECORDER_TEMPLATE.format(
        interpreter=sys.executable,
        runs_log=str(runs_log),
        answerer=str(answerer.executable),
    ))
    executable.chmod(0o755)
    _pin(monkeypatch, executable)
    return EnvRecordingProbeCli(executable=executable, answerer=answerer, runs_log=runs_log)


# ── SIGHUP ───────────────────────────────────────────────────────────────────


@dataclass
class CapturedSighup:
    """Every ``add_signal_handler`` call the running loop saw, and a way to fire SIGHUP.

    ``await sighup(gate)`` invokes the one SIGHUP callback registered, as the
    loop would on a SIGHUP, then awaits ``gate.flush_events()``, which drains
    the reset task the handler schedules.
    """

    registrations: list[tuple[int, Callable[..., object], tuple[object, ...]]] = field(
        default_factory=list,
    )

    def sighup_registrations(self) -> list[tuple[Callable[..., object], tuple[object, ...]]]:
        """The SIGHUP registrations, oldest first."""
        return [(cb, args) for sig, cb, args in self.registrations if sig == signal.SIGHUP]

    async def __call__(self, gate: UsageGate) -> None:
        registered = self.sighup_registrations()
        assert len(registered) == 1, (
            f'the loop saw {len(registered)} SIGHUP registration(s), not 1: was the gate '
            'built (or register_signal_handlers called) inside the running loop, after '
            'capture_sighup?'
        )
        (callback, args), = registered
        callback(*args)
        await gate.flush_events()


def capture_sighup(monkeypatch: pytest.MonkeyPatch) -> CapturedSighup:
    """Record the running loop's signal-handler registrations; return the SIGHUP trigger.

    Call it inside the running loop BEFORE building the gate: a gate built
    inside a running loop registers its SIGHUP handler from its constructor.
    No real signal is ever sent, and no real handler is installed.
    """
    loop = asyncio.get_running_loop()
    captured = CapturedSighup()

    def add_signal_handler(sig: int, callback: Callable[..., object], *args: object) -> None:
        captured.registrations.append((sig, callback, args))

    monkeypatch.setattr(loop, 'add_signal_handler', add_signal_handler)
    return captured


# ── the tasks a gate starts ──────────────────────────────────────────────────


class TaskWatch:
    """The tasks started on the running loop since this watch was made.

    Make it inside the running loop before building the gate: every task the
    gate then starts (its resume and auth re-probe loops, its cost-row
    writes) is one :meth:`live` reports and :meth:`settle` awaits. Use
    :meth:`settle` only where the loop ends on its own (a served probe, a
    cap that left during the wait); a loop parked on a :class:`SleepRecorder`
    ends only at ``gate.shutdown()``.
    """

    def __init__(self) -> None:
        self._before = set(asyncio.all_tasks())

    def live(self) -> set[asyncio.Task[Any]]:
        """The unfinished tasks started since the watch was made, other than the caller's."""
        return {
            task for task in asyncio.all_tasks()
            if task not in self._before and task is not asyncio.current_task()
            and not task.done()
        }

    async def settle(self) -> None:
        """Return once every task started since the watch has finished; raise the first failure.

        A task started while waiting is waited for too. A task that raised
        (an ``IllegalTransitionError`` inside a probe loop, say) re-raises
        here rather than vanishing into the loop's exception handler.
        """
        while pending := self.live():
            for outcome in await asyncio.gather(*pending, return_exceptions=True):
                if isinstance(outcome, Exception):
                    raise outcome


# ── the spawn-fault narration ────────────────────────────────────────────────


def spawn_fault_log(caplog: pytest.LogCaptureFixture, name: str) -> list[int | None]:
    """Account *name*'s spawn-fault ERROR lines, oldest first: each one's consecutive count.

    The gate keeps its per-account count of consecutive spawn faults on no
    public read, only in the ERROR line it logs for each fault: ``Account
    <name>: probe could not be spawned (<n> consecutive): ...``. A fault it
    does not count (an account with no probe loop) logs ``Account <name>:
    probe could not be spawned: ...``, and reads here as ``None``. So a
    fault that was not counted is ``[None]``, not ``[]``: a reworded line
    reads as ``[]`` and fails both checks rather than passing the negative one.
    This is the only parser of that line in the suites.
    """
    pattern = re.compile(
        rf'^Account {re.escape(name)}: probe could not be spawned(?: \((\d+) consecutive\))?:',
    )
    return [
        int(m.group(1)) if m.group(1) else None
        for r in caplog.records if (m := pattern.match(r.getMessage()))
    ]


# ── .env ─────────────────────────────────────────────────────────────────────


def isolate_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the gate's ``.env`` reload a no-op for this test.

    An auth re-probe and a SIGHUP both call ``load_dotenv(override=True)``,
    which searches upward from ``shared/src/shared`` and so finds a developer
    checkout's ``.env``, putting its real tokens into this process's
    environment. A test that drives either path sets the env it wants with
    ``monkeypatch.setenv`` instead.
    """
    monkeypatch.setattr(usage_gate, 'load_dotenv', lambda *args, **kwargs: False)
