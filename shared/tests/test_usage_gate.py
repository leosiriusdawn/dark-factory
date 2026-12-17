"""Tests for UsageGate — race condition fixes and robustness improvements."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import logging
import os
import random
import tempfile
import warnings
import weakref
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _measured_cli_results import MEASURED_ORG_DISABLED_403
from _usage_gate_seam import (
    SERVED,
    CapturedSighup,
    EnvRecordingProbeCli,
    ProbeRun,
    RecordingCostStore,
    SleepRecorder,
    cap_result,
    capture_sighup,
    install_env_recording_probe_cli,
    install_probe_cli,
    isolate_dotenv,
    pin_inert_probe_cli,
    reset_ahead,
    token_for,
)
from _usage_gate_test_helpers import SCOPE
from test_config_dir import PROBE_PREFIX, find_dead_pid, plant

from shared.account_probe import ProbeVerdict, probe_verdict, run_probe
from shared.account_state import is_legal_edge
from shared.cli_invoke import AgentResult
from shared.cli_result import parse_claude_cli_output
from shared.config_dir import CONFIG_DIR_PREFIX, reset_sweep_once_state
from shared.config_models import AccountConfig, UsageCapConfig
from shared.invocation_outcome import CapHit, NearCap, classify_invocation
from shared.testing import (
    TaskWatch,
    claim_probe,
    drive_to,
    let_tasks_run,
    observe_alone,
    pass_a_clock_tick,
    snapshot_of,
)
from shared.testing_fake_clock import FakeClock
from shared.usage_gate import (
    AccountLease,
    AccountPhase,
    AccountState,
    AccountVerdict,
    IllegalTransitionError,
    InvokeSlot,
    UsageGate,
)
from shared.wait_ledger import SpanKind, TimeLedger, bound_ledger

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _inert_probe_cli(tmp_path, monkeypatch):
    """Pin the probe's CLI at a fake with no answers, so no probe reaches the real claude."""
    pin_inert_probe_cli(tmp_path, monkeypatch)


def make_gate(
    account_names: list[str],
    *,
    cost_store=None,
    wait_for_reset: bool = False,
    session_budget_usd: float | None = None,
) -> UsageGate:
    """Create a UsageGate with the given account names and auto-generated env vars.

    Tokens are injected via patch.dict during construction so _init_accounts()
    finds them: account *name* holds ``token_for(name)``.
    """
    acct_cfgs = []
    env_vars: dict[str, str] = {}
    for name in account_names:
        env_key = f'TEST_TOKEN_{name.upper().replace("-", "_")}'
        env_vars[env_key] = token_for(name)
        acct_cfgs.append(AccountConfig(name=name, oauth_token_env=env_key))

    config = UsageCapConfig(
        accounts=acct_cfgs,
        wait_for_reset=wait_for_reset,
        session_budget_usd=session_budget_usd,
    )

    with patch.dict(os.environ, env_vars):
        gate = UsageGate(config, cost_store=cost_store)

    return gate


class HeldCostStore:
    """A cost store whose every write waits until cancelled: each row stays in flight."""

    def __init__(self) -> None:
        self.writes_started = 0

    async def save_account_event(self, **_row: object) -> None:
        self.writes_started += 1
        await asyncio.Event().wait()


@contextlib.contextmanager
def refused_task_creation(loop: asyncio.AbstractEventLoop):
    """Make the running *loop*'s ``create_task`` raise, as a closing loop does.

    Yields the coroutines it was handed, unclosed, so a test can check who
    closes them. Wrap only a synchronous call: nothing else may need a task
    meanwhile.
    """
    refused: list = []

    def refuse(coro, **_kwargs):
        refused.append(coro)
        raise RuntimeError('event loop is closed')

    with patch.object(loop, 'create_task', side_effect=refuse):
        yield refused


# ---------------------------------------------------------------------------
# The failover row: written as the lease changes account, naming the leases.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestFailoverRowOrdering:
    """The failover row a lease on a new account writes, and when it is written."""

    async def test_the_failover_row_names_the_leases_it_falls_between(self):
        """A lease on acct-A, a cap, a lease on acct-B, another on acct-B.

        One failover row, from acct-A to acct-B: the gate's record of the last
        account served moved to acct-B at the failover, so the next lease on
        acct-B writes none.
        """
        store = RecordingCostStore()
        gate = make_gate(['acct-A', 'acct-B'], cost_store=store)

        first = await gate.before_invoke()
        drive_to(gate, 'acct-A', AccountPhase.CAPPED)
        second = await gate.before_invoke()
        third = await gate.before_invoke()
        await gate.flush_events()

        assert [lease.name for lease in (first, second, third) if lease is not None] == [
            'acct-A', 'acct-B', 'acct-B',
        ]
        assert [(row.account_name, row.details) for row in store.of_type('failover')] == [
            ('acct-B', {'from': 'acct-A', 'to': 'acct-B'}),
        ]

    async def test_the_lease_does_not_wait_for_the_failover_row(self):
        """before_invoke hands back the failover lease while its row is still being written."""
        store = HeldCostStore()
        gate = make_gate(['acct-A', 'acct-B'], cost_store=store)
        await gate.before_invoke()
        drive_to(gate, 'acct-A', AccountPhase.CAPPED)
        try:
            lease = await gate.before_invoke()

            assert lease is not None
            assert lease.token == token_for('acct-B')
            await asyncio.sleep(0)  # let the row writes reach the held store
            assert store.writes_started == 2  # the cap_hit row and the failover row
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# A row an edge owes is tracked until it lands.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestCostRowWrites:
    """The row a public edge owes lands by the time flush_events returns."""

    async def test_a_row_lands_by_flush_events(self):
        """The cap_hit row is written by a task the gate keeps: flush_events awaits it."""
        store = RecordingCostStore()
        gate = make_gate(['acct-A'], cost_store=store)

        drive_to(gate, 'acct-A', AccountPhase.CAPPED)
        await gate.flush_events()

        assert [row.account_name for row in store.of_type('cap_hit')] == ['acct-A']

    async def test_a_finished_row_task_is_let_go(self):
        """Once a row's task finishes the gate keeps no reference to it.

        The gate holds each row task while it runs, or the loop could drop it
        mid-write, then lets it go. One task kept per row would grow for the
        life of an orchestrator. The loop's own task registry is a WeakSet, so
        once this test drops its reference only the gate can keep it alive.
        """
        store = RecordingCostStore()
        gate = make_gate(['acct-A'], cost_store=store)
        watch = TaskWatch()

        drive_to(gate, 'acct-A', AccountPhase.CAPPED)
        (row_task,) = watch.live()  # the cap_hit row, not yet written
        row_task_ref = weakref.ref(row_task)
        del row_task
        await gate.flush_events()
        await let_tasks_run()  # asyncio.gather's own bookkeeping lets go on the next loop pass
        gc.collect()

        assert store.of_type('cap_hit'), 'the row was not written'
        assert row_task_ref() is None, 'the gate still holds the finished row task'


# ---------------------------------------------------------------------------
# No row is attempted where no task can carry it.
# ---------------------------------------------------------------------------


class TestCostRowWithoutALoop:
    """An edge taken with no running event loop: the row is dropped, by name."""

    def test_the_dropped_row_is_named_in_a_warning(self, caplog):
        """A cap outside an event loop attempts no row and logs which one it dropped."""
        store = RecordingCostStore()
        gate = make_gate(['acct-A'], cost_store=store)

        with (
            warnings.catch_warnings(record=True) as caught,
            caplog.at_level(logging.WARNING, logger='shared.usage_gate'),
        ):
            warnings.simplefilter('always')
            drive_to(gate, 'acct-A', AccountPhase.CAPPED)

        assert snapshot_of(gate, 'acct-A').phase is AccountPhase.CAPPED
        assert store.attempts == 0
        assert any(
            'No running event loop for cost event cap_hit/acct-A' in record.message
            for record in caplog.records
        ), f'no warning named the dropped row: {[r.message for r in caplog.records]}'
        assert not [w for w in caught if 'was never awaited' in str(w.message)]


@pytest.mark.asyncio
class TestCostRowRefusedByTheLoop:
    """The running loop refuses the row's task (it is closing): telemetry, never a failure."""

    async def test_a_refused_row_task_does_not_fail_the_edge(self):
        store = RecordingCostStore()
        gate = make_gate(['acct-A'], cost_store=store)

        with refused_task_creation(asyncio.get_running_loop()) as refused:
            drive_to(gate, 'acct-A', AccountPhase.CAPPED)  # no exception raised

        assert len(refused) == 1, 'the cap should have asked for one row task'
        assert snapshot_of(gate, 'acct-A').phase is AccountPhase.CAPPED
        await gate.flush_events()
        assert store.rows == []

    async def test_a_refused_row_task_is_logged_naming_the_row(self, caplog):
        """The log names the event type, the account and the loop's error."""
        gate = make_gate(['acct-A'], cost_store=RecordingCostStore())

        with (
            refused_task_creation(asyncio.get_running_loop()),
            caplog.at_level(logging.WARNING, logger='shared.usage_gate'),
        ):
            drive_to(gate, 'acct-A', AccountPhase.CAPPED)

        assert any(
            'Failed to schedule cost event cap_hit/acct-A: event loop is closed' in record.message
            for record in caplog.records
        ), f'got: {[r.message for r in caplog.records]}'

    async def test_a_refused_row_task_leaves_no_unawaited_coroutine(self):
        """The gate closes the row coroutine the loop would not take (no coroutine leak)."""
        gate = make_gate(['acct-A'], cost_store=RecordingCostStore())

        with refused_task_creation(asyncio.get_running_loop()) as refused:
            drive_to(gate, 'acct-A', AccountPhase.CAPPED)

        (coro,) = refused
        # A coroutine's frame is None only once it was closed or ran to the end.
        assert coro.cr_frame is None, (
            'the refused row coroutine was left open: it will warn "was never awaited"'
        )


# ---------------------------------------------------------------------------
# shutdown() ends what the gate started.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestShutdownDrainsRows:
    """shutdown() cancels and awaits the gate's loops and in-flight rows."""

    async def test_shutdown_ends_a_parked_loop_and_a_held_row(self, monkeypatch):
        """A resume loop waiting toward its probe and a row write that never
        returns are both ended by shutdown(), leaving nothing pending."""
        recorder = SleepRecorder().install(monkeypatch)
        store = HeldCostStore()
        watch = TaskWatch()
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=store)

        drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
        await recorder.wait_parked()
        assert store.writes_started == 1  # the cap_hit row, held
        in_flight = watch.live()
        assert len(in_flight) == 2  # the resume loop and the row write

        await gate.shutdown()

        assert watch.live() == set()
        assert all(task.done() for task in in_flight)

    async def test_shutdown_on_a_fresh_gate_returns(self):
        """shutdown() with nothing started is a no-op that returns."""
        watch = TaskWatch()
        gate = make_gate(['acct-A'], cost_store=RecordingCostStore())

        await gate.shutdown()

        assert watch.live() == set()


# ---------------------------------------------------------------------------
# The probe: its verdict on a finished run (shared.account_probe.probe_verdict),
# its spawn (run_probe against a patched spawn), and what the gate does with it
# (the gate's own loops against a fake CLI).
# ---------------------------------------------------------------------------


def _verdict(returncode: int, stdout: str, stderr: str = '') -> ProbeVerdict:
    """The probe's verdict on a finished run, parsed as ``run_probe`` parses it."""
    result = parse_claude_cli_output(stdout=stdout, stderr=stderr, returncode=returncode)
    return probe_verdict(returncode, result)


def _fake_probe_proc(returncode: int, stdout: bytes, stderr: bytes = b'') -> MagicMock:
    proc = MagicMock()
    proc.returncode = returncode
    proc.pid = 12345
    proc.communicate = AsyncMock(return_value=(stdout, stderr))
    return proc


def _probe_dir(name: str, base: Path | None = None) -> Path:
    """Where the gate keeps account *name*'s probe config dir in this process."""
    return (base or Path(tempfile.gettempdir())) / f'{PROBE_DIR_PREFIX}{name}-{os.getpid()}'


# ---------------------------------------------------------------------------
# UsageGate probe process-group tests (step-23 / step-24)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestProbeSpawn:
    """run_probe spawns its subprocess in a fresh process group, with only its own credential."""

    async def test_the_probe_passes_start_new_session_true(self, tmp_path: Path) -> None:
        """create_subprocess_exec is called with start_new_session=True."""
        captured_kwargs: dict = {}

        async def fake_exec(*args: object, **kwargs: object) -> MagicMock:
            captured_kwargs.update(kwargs)
            return _fake_probe_proc(0, b'{"ok": true}')

        with patch('shared.account_probe.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_probe(token=token_for('probe-acct'), config_dir=tmp_path)

        assert captured_kwargs.get('start_new_session') is True, (
            'create_subprocess_exec must be called with start_new_session=True'
        )

    async def test_a_timed_out_probe_is_reaped_with_terminate_process_group(
        self, tmp_path: Path,
    ) -> None:
        """The timeout branch awaits terminate_process_group, not a bare kill."""
        proc = MagicMock()
        proc.returncode = None
        proc.communicate = AsyncMock(side_effect=TimeoutError())
        proc.kill = MagicMock()
        proc.wait = AsyncMock()

        with (
            patch('shared.account_probe.asyncio.create_subprocess_exec', return_value=proc),
            patch('shared.account_probe.terminate_process_group',
                  new_callable=AsyncMock) as mock_tpg,
        ):
            verdict = await run_probe(token=token_for('probe-acct'), config_dir=tmp_path)

        assert verdict.served is False  # timed out → not served
        mock_tpg.assert_awaited_once()

    async def test_the_probe_child_env_carries_only_the_probed_credential(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The probe child sees its own token and config dir, never the pool."""
        monkeypatch.setenv('CLAUDE_OAUTH_TOKEN_A', 'pool-a-' + 'A' * 41)
        monkeypatch.setenv('CLAUDE_OAUTH_TOKEN_B', 'pool-b-' + 'B' * 41)
        monkeypatch.setenv('OPENAI_API_KEY', 'openai-' + 'o' * 41)
        captured_envs: list[dict] = []

        async def fake_exec(*args: object, **kwargs: object) -> MagicMock:
            env = kwargs.get('env')
            assert isinstance(env, dict)
            captured_envs.append(env)
            return _fake_probe_proc(0, b'{"ok": true}')

        with patch('shared.account_probe.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_probe(token=token_for('probe-acct'), config_dir=tmp_path)

        (env,) = captured_envs
        assert [k for k in env if k.startswith('CLAUDE_OAUTH_TOKEN_')] == []
        assert 'OPENAI_API_KEY' not in env
        assert 'ANTHROPIC_API_KEY' not in env
        assert env['CLAUDE_CODE_OAUTH_TOKEN'] == token_for('probe-acct')
        assert env['CLAUDE_CONFIG_DIR'] == str(tmp_path)


# ---------------------------------------------------------------------------
# The probe's exit-code classification — distinguish local budget cap
# (API accepted the request) from real Anthropic-side failures.
# ---------------------------------------------------------------------------


class TestProbeVerdictOnExitCode:
    """The probe must NOT treat local $0.01 budget exhaustion as a cap."""

    def test_probe_local_budget_exhaustion_is_served(self) -> None:
        """Non-zero exit + subtype=error_max_budget_usd → served (API accepted)."""
        stdout = (
            '{"subtype":"error_max_budget_usd",'
            '"total_cost_usd":0.053,'
            '"errors":["Reached maximum budget ($0.01)"]}'
        )
        assert _verdict(1, stdout).served is True

    def test_probe_non_budget_error_is_not_served(self) -> None:
        """Non-zero exit + any other subtype → not served (unchanged behavior)."""
        assert _verdict(1, '{"subtype":"error_api","errors":["auth failed"]}').served is False


# ---------------------------------------------------------------------------
# The probe re-admits an account only on POSITIVE evidence the API served the
# call (task 5944) — never on the mere absence of recognised failure text.
# ---------------------------------------------------------------------------


class TestProbeVerdictRequiresAServedResult:
    """The verdict is served only when the CLI result proves it was served."""

    def test_exit_0_with_the_measured_403_result_is_not_served(self) -> None:
        assert _verdict(0, MEASURED_ORG_DISABLED_403).served is False

    def test_exit_0_with_is_error_true_and_no_status_is_not_served(self) -> None:
        stdout = json.dumps({
            'type': 'result',
            'subtype': 'success',
            'is_error': True,
            'result': 'something failed',
        })
        assert _verdict(0, stdout).served is False

    def test_exit_0_with_non_json_stdout_is_not_served(self) -> None:
        assert _verdict(0, 'ok').served is False

    @pytest.mark.parametrize(
        ('result', 'served'),
        [
            (
                {
                    'type': 'result',
                    'subtype': 'error_max_budget_usd',
                    'total_cost_usd': 0.053,
                },
                True,
            ),
            (
                {
                    'type': 'result',
                    'subtype': 'error_max_budget_usd',
                    'total_cost_usd': 0,
                    'api_error_status': 403,
                },
                False,
            ),
            (
                {
                    'type': 'result',
                    'subtype': 'success',
                    'is_error': False,
                    'api_error_status': 529,
                    'result': 'Overloaded',
                },
                False,
            ),
        ],
        ids=[
            'local-budget-cap-is-served',
            'budget-cap-with-api-error-status-is-not-served',
            'api-error-status-alone-is-not-served',
        ],
    )
    def test_exit_0_verdict_on_edge_results(self, result: dict[str, object], served: bool) -> None:
        assert _verdict(0, json.dumps(result)).served is served

    def test_exit_1_with_the_measured_403_result_is_not_served(self) -> None:
        assert _verdict(1, MEASURED_ORG_DISABLED_403).served is False

    def test_exit_0_with_a_schema_salvaged_result_is_not_served(self) -> None:
        stdout = json.dumps({
            'type': 'result',
            'subtype': 'success',
            'is_error': True,
            'structured_output': {'x': 1},
            'result': 'err',
        })
        assert _verdict(0, stdout).served is False

    @pytest.mark.parametrize('stdout', ['42', '[1]', 'null', '"ok"'])
    def test_exit_0_with_non_object_json_is_not_served(self, stdout: str) -> None:
        assert _verdict(0, stdout).served is False

    @pytest.mark.parametrize(
        'stdout', ['{"api_error_status": "403"}', '{"api_error_status": [1]}'],
    )
    def test_exit_0_with_a_non_int_api_error_status_is_not_served(self, stdout: str) -> None:
        assert _verdict(0, stdout).served is False


# ---------------------------------------------------------------------------
# What the gate does with a probe's answer: the probe runs in the gate's own
# resume loop (a capped account) or auth re-probe loop (an auth_failed one),
# against a fake CLI; a SleepRecorder lets the first wait pass and parks the next.
# ---------------------------------------------------------------------------


async def _warnings_of_one_resume_probe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    answer: str,
) -> list[str]:
    """Cap 'probe-acct', let its resume loop probe once against *answer*; the WARNINGs logged.

    The answer is not served, so the account stays CAPPED and the loop waits again.
    """
    install_probe_cli(tmp_path, monkeypatch, [answer])
    recorder = SleepRecorder(returns=1).install(monkeypatch)
    gate = make_gate(['probe-acct'], wait_for_reset=True)
    caplog.set_level(logging.WARNING, logger='shared.usage_gate')
    try:
        drive_to(gate, 'probe-acct', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
        await recorder.wait_parked()
        assert snapshot_of(gate, 'probe-acct').phase is AccountPhase.CAPPED
    finally:
        await gate.shutdown()
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


@pytest.mark.asyncio
class TestGateProbeOutcomes:
    """The gate's log and account state after a probe its loops ran."""

    async def test_not_served_warning_names_the_api_error_status(
        self, tmp_path, monkeypatch, caplog,
    ) -> None:
        warnings = await _warnings_of_one_resume_probe(
            tmp_path, monkeypatch, caplog, MEASURED_ORG_DISABLED_403,
        )

        assert any(
            'probe-acct' in msg
            and '403' in msg
            and 'disabled Claude subscription access' in msg
            for msg in warnings
        ), warnings

    async def test_not_served_warning_names_the_classified_outcome(
        self, tmp_path, monkeypatch, caplog,
    ) -> None:
        warnings = await _warnings_of_one_resume_probe(
            tmp_path, monkeypatch, caplog, MEASURED_ORG_DISABLED_403,
        )

        assert any('probe-acct' in msg and 'AuthFailed' in msg for msg in warnings), warnings

    async def test_auth_failed_account_stays_auth_failed_on_exit_0_403(
        self, tmp_path, monkeypatch,
    ) -> None:
        """The auth re-probe answered by the measured 403 (exit 0): still AUTH_FAILED."""
        fake = install_probe_cli(tmp_path, monkeypatch, [MEASURED_ORG_DISABLED_403])
        isolate_dotenv(monkeypatch)
        recorder = SleepRecorder(returns=1).install(monkeypatch)
        gate = make_gate(['probe-acct'])
        try:
            drive_to(gate, 'probe-acct', AccountPhase.AUTH_FAILED)
            await recorder.wait_parked()  # one re-probe ran; the loop waits again

            assert len(fake.recorded_argv()) == 1
            assert snapshot_of(gate, 'probe-acct').phase is AccountPhase.AUTH_FAILED
        finally:
            await gate.shutdown()

    async def test_cap_reason_is_the_decoded_result_text(self, tmp_path, monkeypatch) -> None:
        """The auth re-probe answers with a cap in the result field: the account is
        demoted to CAPPED, and the pause reason is the decoded result text."""
        cap_text = "You're out of extra usage · resets in 2h"
        install_probe_cli(tmp_path, monkeypatch, [json.dumps({
            'type': 'result',
            'subtype': 'success',
            'is_error': True,
            'api_error_status': 429,
            'result': cap_text,
        })])
        isolate_dotenv(monkeypatch)
        SleepRecorder(returns=1).install(monkeypatch)
        store = RecordingCostStore()
        gate = make_gate(['probe-acct'], cost_store=store)
        try:
            drive_to(gate, 'probe-acct', AccountPhase.AUTH_FAILED)
            await store.wait_for('cap_hit')

            assert snapshot_of(gate, 'probe-acct').phase is AccountPhase.CAPPED
            assert gate.paused_reason == cap_text
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# Probe config-dir isolation per (account, pid) — task 2139 (PRD §6 task θ,
# finding 5 cheap-now half). Concurrent probes across the ~6-process fleet,
# and the SIGHUP parallel all-account probe gather within one process, must
# not share a single .credentials.json — each (account, pid) pair gets its
# own TaskConfigDir.
# ---------------------------------------------------------------------------


async def _probe_runs_by_account(
    gate: UsageGate, store: RecordingCostStore, fake: EnvRecordingProbeCli,
) -> dict[str | None, ProbeRun]:
    """Cap each of *gate*'s accounts in turn with a reset already reached, so its
    resume loop probes at once; return each account's probe run, by token."""
    for count, name in enumerate(gate.account_names, start=1):
        lease = gate.try_lease(exclude=[other for other in gate.account_names if other != name])
        assert lease is not None and lease.name == name
        InvokeSlot(gate, lease).observe(
            AgentResult(success=False, output='', stderr="You've hit your usage limit · resets in 0m"),
        )
        await store.wait_for('resumed', count)
    return {run.token: run for run in fake.runs()}


@pytest.mark.asyncio
class TestProbeConfigDirIsolation:
    """Per-(account, pid) probe config dirs — steps 1/3/5 (task 2139)."""

    async def test_config_dir_differs_per_account(self, tmp_path, monkeypatch):
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED, SERVED])
        store = RecordingCostStore()
        gate = make_gate(['work', 'personal'], wait_for_reset=True, cost_store=store)
        try:
            runs = await _probe_runs_by_account(gate, store, fake)

            work, personal = runs[token_for('work')], runs[token_for('personal')]
            assert work.config_dir != personal.config_dir
        finally:
            await gate.shutdown()

    async def test_config_dir_name_contains_account_name_and_pid(self, tmp_path, monkeypatch):
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED, SERVED])
        store = RecordingCostStore()
        gate = make_gate(['work', 'personal'], wait_for_reset=True, cost_store=store)
        pid = os.getpid()
        try:
            runs = await _probe_runs_by_account(gate, store, fake)

            for name in gate.account_names:
                config_dir = runs[token_for(name)].config_dir
                assert config_dir is not None
                assert Path(config_dir).name == f'claude-config-usage-gate-probe-{name}-{pid}'
                # Must not collapse back onto the old shared, unqualified dir.
                assert Path(config_dir).name != 'claude-config-usage-gate-probe'
        finally:
            await gate.shutdown()

    async def test_shutdown_cleans_up_every_per_account_config_dir(self, tmp_path, monkeypatch):
        """shutdown() must clean up EVERY per-account dir."""
        fake = install_env_recording_probe_cli(tmp_path, monkeypatch, [SERVED, SERVED])
        store = RecordingCostStore()
        gate = make_gate(['work', 'personal'], wait_for_reset=True, cost_store=store)
        runs = await _probe_runs_by_account(gate, store, fake)
        config_dirs = [Path(run.config_dir) for run in runs.values() if run.config_dir]
        assert len(config_dirs) == 2
        assert all(d.is_dir() for d in config_dirs)

        await gate.shutdown()

        assert [d for d in config_dirs if d.exists()] == []


# ---------------------------------------------------------------------------
# Probe-dir leak sweep (task 3086). The per-(account, pid) naming above fixed
# the credential race but traded it for an unbounded /tmp population: nothing
# reclaimed a dir once its owner was SIGKILLed, and the evals runner and the
# recon harness never call shutdown() at all. 433,384 dirs / ~1.3M inodes were
# measured on the reify host on 2026-07-27. A dead-PID sweep at gate
# construction is the bound that survives SIGKILL.
# ---------------------------------------------------------------------------

# The prefix and the dead-PID / dir-planting helpers are defined once, in the
# suite that owns the sweep primitive itself. Two copies would let the two
# suites drift apart about what "stale" means — e.g. one picking up an aging
# tweak when min_age_secs changes and the other not. Cross-test-module imports
# are the established pattern here (shared/tests is on sys.path via conftest).
PROBE_DIR_PREFIX = PROBE_PREFIX


class TestProbeConfigDirLeakSweep:
    """Stale probe-dir reclamation wired into UsageGate (task 3086)."""

    @pytest.fixture(autouse=True)
    def _reset_sweep_guard(self):
        """Start — and END — every case as if this were a fresh process.

        The one-shot state moved into ``shared.config_dir`` with the sweep
        wrapper itself, so this clears it through the hoisted test hook. Cleared
        on the way out too, keeping the promise symmetric: the state is
        module-global, so a case that marked the prefix and did not clear it
        would leak into whichever test ran next.

        SCOPED to the gate's own prefix, never the bare
        ``reset_sweep_once_state()``. The bare form would also drop
        ``claude-config-startup-probe-``, which this class neither owns nor
        protects, and it is a widening even for THIS prefix: what it replaced
        was a monkeypatch that RESTORED the prior value on teardown rather than
        clearing unconditionally. Only ``test_config_dir.py``, which tests the
        helper itself, legitimately wants the whole state cleared.
        """
        reset_sweep_once_state(PROBE_DIR_PREFIX)
        yield
        reset_sweep_once_state(PROBE_DIR_PREFIX)

    def test_gate_construction_delegates_to_the_shared_once_helper(self):
        """The once-per-process bookkeeping lives in shared.config_dir now.

        Its twin used to live here in ~45 near-verbatim lines — same one-shot
        flag, same set-before-call ordering, same broad except, same
        silent-on-zero rule — and the two could drift apart with nothing to
        notice.
        """
        with patch('shared.usage_gate.sweep_stale_pid_dirs_once', return_value=0) as once:
            make_gate(['work'])

        once.assert_called_once()
        assert once.call_args.args[0] == PROBE_DIR_PREFIX

    def test_the_module_level_sweep_name_is_still_the_interception_point(self):
        """`shared.usage_gate.sweep_stale_pid_dirs` must stay what actually runs.

        The ANTI-REGRESSION guard for the whole hoist, written BEFORE the rewire
        so the guarantee is pinned rather than asserted after the fact. If the
        helper ever resolves the sweep out of `shared.config_dir`'s own globals
        instead — whether by a def-time default parameter, which cannot be
        intercepted at all, or by calling that module's global by name, which
        merely moves the single interception point there — then
        df_pytest_isolation.py::confine_usage_gate_sweep and the ~dozen sibling
        `patch('shared.usage_gate.sweep_stale_pid_dirs', ...)` sites in this
        class silently stop intercepting, and this suite starts scandir-ing and
        deleting the developer's real /tmp.
        """
        calls: list[str] = []

        def _recording_sweep(prefix: str, **kwargs) -> int:
            calls.append(prefix)
            return 0

        with patch('shared.usage_gate.sweep_stale_pid_dirs', _recording_sweep):
            make_gate(['work'])

        assert calls == [PROBE_DIR_PREFIX], (
            'the sweep patched onto shared.usage_gate was not what ran — every '
            'patch site in this module has stopped intercepting, and the suite '
            'is now deleting real /tmp dirs'
        )

    def test_gate_construction_sweeps_stale_probe_dirs(self):
        with patch('shared.usage_gate.sweep_stale_pid_dirs', return_value=0) as sweep:
            make_gate(['work'])

        sweep.assert_called_once()

    def test_sweep_prefix_covers_both_leaked_dir_shapes(self):
        """The prefix must be the shared stem of both naming shapes.

        Built from CONFIG_DIR_PREFIX rather than hard-coded, so it cannot
        drift from the construction template.
        """
        with patch('shared.usage_gate.sweep_stale_pid_dirs', return_value=0) as sweep:
            make_gate(['work'])

        prefix = sweep.call_args.args[0]
        assert prefix == PROBE_DIR_PREFIX
        # Both shapes a gate has created start with it: the per-account dir,
        # and the no-accounts alias dir gates built before task 9857, which a
        # SIGKILLed one may have left behind.
        pid = os.getpid()
        assert f'{CONFIG_DIR_PREFIX}usage-gate-probe-work-{pid}'.startswith(prefix)
        assert f'{CONFIG_DIR_PREFIX}usage-gate-probe-{pid}'.startswith(prefix)

    def test_sweep_runs_at_most_once_per_process(self):
        """A make_gate-heavy run or an evals loop must not re-scan /tmp.

        The pathological /tmp this bounds has a 40 MB directory inode, so a
        per-gate readdir would be a real startup cost.
        """
        with patch('shared.usage_gate.sweep_stale_pid_dirs', return_value=0) as sweep:
            make_gate(['work'])
            make_gate(['personal'])
            make_gate(['work', 'personal'])

        sweep.assert_called_once()

    def test_sweep_failure_cannot_break_gate_construction(self, caplog):
        """Tmp hygiene must never be able to fail orchestrator startup."""
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'), \
                patch('shared.usage_gate.sweep_stale_pid_dirs', side_effect=OSError('boom')):
            gate = make_gate(['work'])

        assert gate.account_names == ('work',)
        assert _probe_dir('work').is_dir()
        assert any(r.levelno >= logging.WARNING for r in caplog.records)

    def test_non_oserror_sweep_failure_cannot_break_gate_construction(self, caplog):
        """The realistic escapee is NOT an OSError.

        sweep_stale_pid_dirs already contains OSError internally, so anything
        that actually reaches UsageGate's guard is an unforeseen failure — a
        future bug, a pathological tree, a mocked side effect in a sibling
        suite. Letting one escape would fail orchestrator and recon-harness
        startup, which is strictly worse than a leaked /tmp dir.
        """
        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'), \
                patch('shared.usage_gate.sweep_stale_pid_dirs',
                      side_effect=RuntimeError('unforeseen')):
            gate = make_gate(['work'])

        assert gate.account_names == ('work',)
        assert _probe_dir('work').is_dir()
        assert any(r.levelno >= logging.WARNING for r in caplog.records)

    def test_guard_is_set_even_when_the_sweep_raises(self):
        """A raising sweep must not re-run on every subsequent gate."""
        with patch('shared.usage_gate.sweep_stale_pid_dirs',
                   side_effect=OSError('boom')) as sweep:
            make_gate(['work'])
            make_gate(['personal'])

        sweep.assert_called_once()

    # -- clean-exit half: the construction site opts into atexit teardown --

    def test_every_per_account_probe_dir_opts_into_atexit_cleanup(self):
        """The per-account dict comprehension must pass cleanup_at_exit."""
        with patch('shared.usage_gate.sweep_stale_pid_dirs', return_value=0), \
                patch('shared.usage_gate.TaskConfigDir') as ctor:
            make_gate(['work', 'personal'])

        assert ctor.call_count == 2
        for call in ctor.call_args_list:
            assert call.kwargs.get('cleanup_at_exit') is True

    def test_an_empty_pool_builds_no_probe_dir(self):
        """No account, no probe dir: nothing to leak.

        With no configured accounts and no default credential, _init_accounts
        returns [], so the per-account dict comprehension creates nothing. The
        no-accounts alias dir that used to be built here is gone (task 9857).
        """
        config = UsageCapConfig(accounts=[])

        with patch('shared.usage_gate.sweep_stale_pid_dirs', return_value=0), \
                patch('shared.usage_gate._read_oauth_token', return_value=None), \
                patch('shared.usage_gate.TaskConfigDir') as ctor:
            gate = UsageGate(config)

        assert gate.account_names == ()
        assert ctor.call_count == 0

    def test_atexit_optin_does_not_perturb_the_per_account_dir_naming(self):
        """The isolation fix (task 2139) must survive the new kwarg.

        Re-asserts the exact contract pinned by
        TestProbeConfigDirIsolation::test_config_dir_name_contains_account_name_and_pid
        against a real, unpatched gate.
        """
        with patch('shared.usage_gate.sweep_stale_pid_dirs', return_value=0):
            gate = make_gate(['work', 'personal'])

        for name in gate.account_names:
            assert _probe_dir(name).is_dir()

    # -- end to end: the plateau cannot rebuild --

    def test_gate_construction_reclaims_real_ghost_dirs(
        self, tmp_path, caplog, real_probe_dir_sweep,
    ):
        """The whole fix, exercised against a real (redirected) tmp dir.

        Requests `real_probe_dir_sweep` to opt out of the suite-wide
        confinement, df_pytest_isolation.py::arm_usage_gate_sweep_confinement.
        Patching shared.config_dir.tempfile.gettempdir then
        redirects BOTH TaskConfigDir and the sweep's default base to tmp_path,
        so this never touches the real /tmp.
        """
        dead = find_dead_pid()
        ghosts = [
            plant(tmp_path, f'{PROBE_DIR_PREFIX}ghost-{dead}'),
            plant(tmp_path, f'{PROBE_DIR_PREFIX}{dead}'),
        ]
        live_sibling = plant(tmp_path, f'{PROBE_DIR_PREFIX}alive-{os.getpid()}')
        unrelated = plant(tmp_path, f'{CONFIG_DIR_PREFIX}3086')

        with caplog.at_level(logging.INFO, logger='shared.usage_gate'), \
                patch('shared.config_dir.tempfile.gettempdir', return_value=str(tmp_path)):
            gate = make_gate(['work', 'personal'])

        # Dead-PID leftovers reclaimed.
        for ghost in ghosts:
            assert not ghost.exists(), f'{ghost.name} should have been reclaimed'
        # A live peer's dir and anything outside the probe prefix survive.
        assert live_sibling.exists()
        assert (live_sibling / '.credentials.json').exists()
        assert unrelated.exists()
        # This process's own fresh dirs are never sweep candidates.
        for name in gate.account_names:
            assert _probe_dir(name, base=tmp_path).is_dir()

        # Operator-visible: the drain must show up in fleet logs rather than
        # being silent housekeeping.
        reclaim_logs = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.INFO and 'reclaim' in r.getMessage().lower()
        ]
        assert reclaim_logs, 'reclamation must be observable at INFO'
        # Exact count, not a bare '2' substring — a loose match would pass on
        # any unrelated digit a future message happens to carry.
        assert any('reclaimed 2 stale probe config dir(s)' in msg for msg in reclaim_logs)


# ---------------------------------------------------------------------------
# wait_for_open — used by curator worker for AllAccountsCappedException defer
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestWaitForOpen:
    """Used by :meth:`fused_memory.middleware.task_interceptor.TaskInterceptor._curator_worker`
    to defer a whole batch when ``invoke_with_cap_retry`` raises
    :exc:`AllAccountsCappedException`.  Returns True when at least one
    account becomes available; False on timeout."""

    async def test_returns_true_immediately_when_open(self):
        """Fast path: not currently paused → returns True without waiting."""
        gate = make_gate(['A'])
        # Default: account is not capped → gate is open.
        assert gate.is_paused is False
        assert await gate.wait_for_open(timeout=0) is True

    async def test_returns_true_after_account_uncaps(self):
        """Every account capped: the call parks until one reopens, then returns True."""
        gate = make_gate(['A'])
        drive_to(gate, 'A', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
        assert gate.is_paused is True

        waiter = asyncio.create_task(gate.wait_for_open())
        await let_tasks_run()
        assert not waiter.done(), 'wait_for_open returned while every account was capped'

        drive_to(gate, 'A', AccountPhase.AVAILABLE)

        assert await waiter is True

    async def test_returns_false_on_timeout_when_still_capped(self):
        """All-capped with a reset still ahead → wait_for_open returns False at its timeout."""
        gate = make_gate(['A'])
        # A reset an hour out, so the call's own clock sweep does not reopen it.
        drive_to(gate, 'A', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))

        assert await gate.wait_for_open(timeout=0) is False

    async def test_returns_true_when_reset_already_passed(self):
        """If an account's reset has passed at call time, the call's own clock
        sweep reopens it (PROBING) and returns True without waiting."""
        gate = make_gate(['A'])
        observe_alone(gate, 'A', AgentResult(
            success=False, output='', stderr="You've hit your usage limit · resets in 0m",
        ))
        assert gate.is_paused is True

        assert await gate.wait_for_open(timeout=0) is True
        assert snapshot_of(gate, 'A').phase is AccountPhase.PROBING

    async def test_no_accounts_configured_is_treated_as_open(self):
        """No-account mode (e.g. tests) returns True immediately; the gate
        cannot be paused if it has no accounts."""
        gate = make_gate([])  # no accounts configured
        assert await gate.wait_for_open(timeout=0) is True


# ---------------------------------------------------------------------------
# soonest_resets_at property
# ---------------------------------------------------------------------------


class TestSoonestResetsAt:
    """UsageGate.soonest_resets_at returns the earliest resets_at across capped
    accounts, or None when that information is unavailable."""

    def test_returns_none_when_no_account_is_capped(self):
        """When no account is capped the property returns None."""
        gate = make_gate(['A', 'B'])
        # Default state: no account is capped.
        assert gate.soonest_resets_at is None

    def test_returns_earliest_resets_at_across_capped_accounts(self):
        """With two capped accounts, returns the minimum resets_at."""
        gate = make_gate(['A', 'B'])
        earlier = reset_ahead(timedelta(hours=1))
        later = earlier + timedelta(hours=2)

        drive_to(gate, 'A', AccountPhase.CAPPED, resets_at=later)
        drive_to(gate, 'B', AccountPhase.CAPPED, resets_at=earlier)

        assert gate.soonest_resets_at == earlier

    def test_ignores_non_capped_accounts_and_capped_with_none_resets_at(self):
        """Non-capped accounts and capped accounts with resets_at=None are ignored;
        only capped accounts with a known resets_at contribute."""
        gate = make_gate(['A', 'B', 'C'])
        stale = reset_ahead(timedelta(hours=1))
        known = stale + timedelta(hours=1)

        # C: capped until `stale`, then reopened by the clock: not capped
        drive_to(gate, 'C', AccountPhase.CAPPED, resets_at=stale)
        drive_to(gate, 'C', AccountPhase.AVAILABLE)
        # A: capped, resets_at known
        drive_to(gate, 'A', AccountPhase.CAPPED, resets_at=known)
        # B: capped, resets_at unknown (a banner with no reset)
        drive_to(gate, 'B', AccountPhase.CAPPED)
        assert snapshot_of(gate, 'B').resets_at is None

        assert gate.soonest_resets_at == known

    def test_returns_none_when_all_capped_accounts_have_unknown_resets_at(self):
        """If every capped account has resets_at=None the property returns None."""
        gate = make_gate(['A', 'B'])
        drive_to(gate, 'A', AccountPhase.CAPPED)
        drive_to(gate, 'B', AccountPhase.CAPPED)

        assert gate.soonest_resets_at is None


# ---------------------------------------------------------------------------
# step-01/02: AccountPhase scaffolding — explicit `phase` field on
# AccountState, read through the capped/probing/probe_in_flight/auth_failed
# views.  The views' read-only contract is pinned in
# test_usage_gate_test_seam.py (task 9857).
# ---------------------------------------------------------------------------


class TestAccountPhaseScaffolding:
    """step-01: AccountPhase(StrEnum) + IllegalTransitionError; a fresh account is AVAILABLE."""

    def test_account_phase_importable_with_exact_members(self):
        assert {m.name for m in AccountPhase} == {
            'AVAILABLE', 'PROBING', 'PROBE_IN_FLIGHT', 'CAPPED', 'AUTH_FAILED',
        }

    def test_illegal_transition_error_importable(self):
        assert issubclass(IllegalTransitionError, Exception)

    def test_fresh_account_defaults_to_available_phase(self):
        acct = AccountState(name='acct-A', token='tok')
        assert acct.phase == AccountPhase.AVAILABLE
        assert acct.capped is False
        assert acct.probing is False
        assert acct.probe_in_flight is False
        assert acct.auth_failed is False
        assert acct.near_cap is False

    @pytest.mark.asyncio
    async def test_a_fresh_gate_starts_a_resume_loop_on_a_cap(self, monkeypatch):
        """The shutdown guard is not armed on a fresh gate: a cap starts its loop."""
        recorder = SleepRecorder().install(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['acct-A'], wait_for_reset=True)
        try:
            drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
            await recorder.wait_parked()

            assert len(watch.live()) == 1
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# step-03/04: the phase edges, and the gate's open state recomputed from every
# account on each one (DD-5: the gate serves a caller <=> some account is
# AVAILABLE or PROBING). Every edge is taken through a public call and the open
# state read publicly: is_paused while no claim is held, a parked before_invoke
# while one is.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestTransitionCore:
    """step-03: each public edge writes the phase and recomputes the open state (DD-5)."""

    async def test_a_cap_closes_the_gate_and_clears_near_cap(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        observe_alone(gate, 'acct-A', AgentResult(
            success=False, output='', stderr="You're close to your usage limit. resets in 2h",
        ))
        assert snapshot_of(gate, 'acct-A').near_cap is True

        drive_to(gate, 'acct-A', AccountPhase.CAPPED)  # AVAILABLE -> CAPPED

        snap = snapshot_of(gate, 'acct-A')
        assert snap.phase == AccountPhase.CAPPED
        assert snap.near_cap is False
        assert gate.is_paused is True

    async def test_the_clock_reopening_a_cap_opens_the_gate(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        resets_at = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=resets_at)

        assert gate.reopen_expired_caps(now=resets_at) is True  # CAPPED -> PROBING

        assert snapshot_of(gate, 'acct-A').phase == AccountPhase.PROBING
        assert gate.is_paused is False

    async def test_a_probe_claim_closes_the_gate(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)

        claim_probe(gate, 'acct-A')  # PROBING -> PROBE_IN_FLIGHT

        assert snapshot_of(gate, 'acct-A').phase == AccountPhase.PROBE_IN_FLIGHT
        waiter = asyncio.create_task(gate.before_invoke())
        try:
            await let_tasks_run()
            assert not waiter.done(), 'a caller got past the held probe claim'
        finally:
            waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiter

    async def test_a_served_claim_opens_the_gate(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        claim = claim_probe(gate, 'acct-A')
        waiter = asyncio.create_task(gate.before_invoke())
        await let_tasks_run()
        assert not waiter.done()

        InvokeSlot(gate, claim).observe(AgentResult(success=True, output=''))  # -> AVAILABLE

        assert snapshot_of(gate, 'acct-A').phase == AccountPhase.AVAILABLE
        lease = await waiter
        assert lease is not None and lease.name == 'acct-A'

    async def test_multi_account_open_stays_set_when_sibling_available(self):
        """Capping account A must not close the gate while B is still
        AVAILABLE — the centralized recompute considers ALL accounts, not
        just the one just mutated (unlike the old unconditional _open.clear()
        sprinkled across ~10 call sites)."""
        gate = make_gate(['acct-A', 'acct-B'], wait_for_reset=False, cost_store=None)

        drive_to(gate, 'acct-A', AccountPhase.CAPPED)  # AVAILABLE -> CAPPED

        assert snapshot_of(gate, 'acct-A').phase == AccountPhase.CAPPED
        assert snapshot_of(gate, 'acct-B').phase == AccountPhase.AVAILABLE
        assert gate.is_paused is False
        lease = await gate.before_invoke()
        assert lease is not None and lease.name == 'acct-B'


# ---------------------------------------------------------------------------
# step-05/06: transition legality — the edge table (PRD §7.3), pinned through
# the public is_legal_edge; the gate's raise-before-mutate on an illegal edge
# (B1); and the operator-driven SIGHUP hard reset, the one bypass.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestTransitionLegality:
    """step-05: the edge table, the gate's guard on an illegal edge, and the SIGHUP bypass."""

    @pytest.mark.parametrize(
        ('old', 'new', 'legal'),
        [
            (AccountPhase.AUTH_FAILED, AccountPhase.PROBE_IN_FLIGHT, False),
            (AccountPhase.CAPPED, AccountPhase.AVAILABLE, False),
            (AccountPhase.CAPPED, AccountPhase.CAPPED, False),
            # AVAILABLE may only go to CAPPED or AUTH_FAILED — PROBING is only
            # reachable from CAPPED (post-reset) or PROBE_IN_FLIGHT (demotion).
            (AccountPhase.AVAILABLE, AccountPhase.PROBING, False),
            (AccountPhase.AVAILABLE, AccountPhase.CAPPED, True),
            (AccountPhase.CAPPED, AccountPhase.PROBING, True),
            (AccountPhase.PROBING, AccountPhase.PROBE_IN_FLIGHT, True),
            (AccountPhase.PROBE_IN_FLIGHT, AccountPhase.AVAILABLE, True),
        ],
    )
    async def test_the_edge_table(self, old, new, legal):
        assert is_legal_edge(old, new) is legal

    async def test_illegal_edge_raises_logs_and_leaves_state_unchanged(self, caplog):
        """The gate's own guard: raise before mutating, and log the edge.

        KEPT private reach (``gate._accounts``, ``gate._transition``): every
        public call takes only legal edges, so no public call reaches this
        guard. The table itself is pinned through is_legal_edge above.
        """
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
        before = snapshot_of(gate, 'acct-A')
        (acct,) = gate._accounts

        with (
            caplog.at_level(logging.ERROR, logger='shared.usage_gate'),
            pytest.raises(IllegalTransitionError),
        ):
            gate._transition(acct, AccountPhase.AVAILABLE)

        assert snapshot_of(gate, 'acct-A') == before
        assert gate.is_paused is True
        assert any(
            'capped' in record.message.lower()
            and 'available' in record.message.lower()
            and 'acct-A' in record.message
            for record in caplog.records
        ), (
            f'Expected a logger.error naming the illegal edge, '
            f'got: {[r.message for r in caplog.records]}'
        )

    async def test_sighup_hard_reset_bypasses_legality(self, monkeypatch):
        """CAPPED -> AVAILABLE is no legal edge, but the operator's SIGHUP takes it."""
        isolate_dotenv(monkeypatch)
        sighup = capture_sighup(monkeypatch)
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))

        await sighup(gate)  # must not raise

        assert snapshot_of(gate, 'acct-A').phase == AccountPhase.AVAILABLE
        assert gate.is_paused is False

    async def test_legal_edges_from_transition_core_still_do_not_raise(self):
        """Regression guard: the full legal chain from TestTransitionCore
        (AVAILABLE -> CAPPED -> PROBING -> PROBE_IN_FLIGHT -> AVAILABLE),
        walked through public calls."""
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        resets_at = reset_ahead(timedelta(hours=1))

        drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=resets_at)
        gate.reopen_expired_caps(now=resets_at)
        claim = claim_probe(gate, 'acct-A')
        InvokeSlot(gate, claim).observe(AgentResult(success=True, output=''))

        assert snapshot_of(gate, 'acct-A').phase == AccountPhase.AVAILABLE


# ---------------------------------------------------------------------------
# step-07/08: what an edge leaves behind beyond the phase — the gate's pause
# bookkeeping, the resume loop's backoff, the rows, the loops it starts and
# ends — read through public calls. A cap starting the resume loop, its
# cap_hit row and the pause it starts when every account is blocked are
# pinned in test_usage_gate_exhaustive.py::TestCapAttribution; an AUTH_FAILED
# edge starting the re-probe loop in test_auth_failed.py; no loop starting
# after shutdown() in test_usage_gate_exhaustive.py::TestShutdownExhaustive.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestCapEdgeSideEffects:
    """step-07: the pause a cap leaves (or does not), and the backoff the clock's reopen restarts."""

    async def test_a_cap_with_a_sibling_open_starts_no_pause(self):
        """Capping acct-A while acct-B serves records no pause reason and starts no pause clock."""
        gate = make_gate(['acct-A', 'acct-B'])

        drive_to(gate, 'acct-A', AccountPhase.CAPPED)
        pass_a_clock_tick()  # a running pause clock would now read more than zero

        assert snapshot_of(gate, 'acct-B').phase is AccountPhase.AVAILABLE
        assert gate.paused_reason == ''
        assert gate.total_pause_secs == 0.0

    async def test_a_reasonless_probe_claim_keeps_the_pause_reason(self):
        """Amendment (reviewer_comprehensive): an edge that closes the gate with
        no reason must not clobber the cap reason already recorded.

        The clock reopens the only account (CAPPED -> PROBING), then the probe
        claim (PROBING -> PROBE_IN_FLIGHT, the edge before_invoke takes with no
        reason) closes the gate again: the reason stays the cap's. Only SIGHUP
        clears it.
        """
        gate = make_gate(['acct-A'])
        resets_at = reset_ahead(timedelta(hours=1))
        drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=resets_at)
        cap_reason = gate.paused_reason
        assert 'usage limit' in cap_reason

        gate.reopen_expired_caps(now=resets_at)
        claim_probe(gate, 'acct-A')

        assert gate.paused_reason == cap_reason

    async def test_the_clock_reopening_a_cap_restarts_the_backoff(self, monkeypatch):
        """Leaving CAPPED on the clock resets the probe count.

        Two probes not served back the resume loop off (300 s, 600 s, then
        1200 s). The clock reopens the account while the loop waits, and the
        loop ends on waking. The next cap's loop waits the base 300 s again,
        not the 1200 s a count carried over would give. The pause consumed on
        that edge is pinned in
        test_usage_gate_exhaustive.py::TestReopenExpiredCaps::test_pause_duration_tracked.
        """
        recorder = SleepRecorder(returns=2).install(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['acct-A'], wait_for_reset=True)
        resets_at = reset_ahead(timedelta(hours=10))
        try:
            drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=resets_at)
            await recorder.wait_parked()  # two probes not served; the third wait parks
            assert recorder.slept == [300, 600, 1200]

            gate.reopen_expired_caps(now=resets_at)
            recorder.release()
            await watch.settle()  # the woken loop finds the account reopened and ends
            assert snapshot_of(gate, 'acct-A').phase is AccountPhase.PROBING

            drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=10)))
            await recorder.wait_parked(2)

            assert recorder.slept[3:] == [300]
        finally:
            await gate.shutdown()


@pytest.mark.asyncio
class TestAuthFailedEdgeSideEffects:
    """step-07: leaving AUTH_FAILED writes no cap row; a cap demotes it and ends its re-probe loop."""

    async def test_auth_recovery_writes_auth_resumed_and_no_resumed_row(
        self, tmp_path, monkeypatch,
    ):
        """The served re-probe writes one auth_resumed row. The cap's resumed
        row answers a cap_hit, and an auth failure wrote none."""
        install_probe_cli(tmp_path, monkeypatch, [SERVED])
        isolate_dotenv(monkeypatch)
        SleepRecorder(returns=1).install(monkeypatch)  # the re-probe loop's first wait passes
        store = RecordingCostStore()
        gate = make_gate(['acct-A'], cost_store=store)
        try:
            drive_to(gate, 'acct-A', AccountPhase.AUTH_FAILED)
            await store.wait_for('auth_resumed')
            await gate.flush_events()

            assert snapshot_of(gate, 'acct-A').phase is AccountPhase.AVAILABLE
            assert [row.event_type for row in store.rows] == ['auth_failed', 'auth_resumed']
        finally:
            await gate.shutdown()

    async def test_a_cap_on_a_stale_lease_demotes_auth_failed_and_ends_the_reprobe_loop(
        self, monkeypatch, caplog,
    ):
        """Two callers lease acct-A. The first sees a 401 (AUTH_FAILED, the
        re-probe loop starts and waits); the second, its lease now stale, sees a
        cap. The cap demotes the account to CAPPED through the one legal edge out
        of AUTH_FAILED, and the re-probe loop ends rather than probing on."""
        recorder = SleepRecorder().install(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['acct-A'])
        first = gate.try_lease()
        second = gate.try_lease()
        assert first is not None and second is not None
        assert first.name == second.name == 'acct-A'
        try:
            InvokeSlot(gate, first).observe(
                AgentResult(success=False, output='', api_error_status=401),
            )
            await recorder.wait_parked()  # the re-probe loop waits auth_reprobe_secs
            assert gate.auth_failed_account_names == ('acct-A',)
            assert gate.lease_is_current(second) is False

            with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
                decision = InvokeSlot(gate, second).observe(
                    AgentResult(success=False, output='', stderr="You've hit your usage limit"),
                )
            await let_tasks_run()

            assert decision.verdict is AccountVerdict.CAPPED
            assert snapshot_of(gate, 'acct-A').phase is AccountPhase.CAPPED
            assert gate.auth_failed_account_names == ()
            assert any('stale lease' in r.getMessage() for r in caplog.records)
            assert watch.live() == set()  # no store, no resume loop: only the re-probe loop ran
            assert recorder.slept == [3600]
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# step-7..14: the edges into and out of AUTH_FAILED, out of CAPPED, and around
# the probe claim. Their public twins live with the κ1 suites: the 401/403
# marking and its auth_failed row in test_auth_failed.py, the clock's and the
# resume loop's CAPPED -> PROBING in
# test_usage_gate_exhaustive.py::TestReopenExpiredCaps and test_probe_loop.py,
# the auth re-probe's recovery and demotion in test_auth_failed.py, and the
# claim's confirm and release in
# test_usage_gate_exhaustive.py::TestConfirmAccountOk / ::TestReleaseProbeSlot.
# The classes below pin what none of those does.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRepeatAuthRejection:
    """step-7: a second 401 on an account already AUTH_FAILED takes no second edge."""

    async def test_a_rejection_on_a_stale_lease_writes_no_second_auth_failed_row(self):
        """Two callers lease acct-A and both see a 401. The second, its lease
        stale by then, reads AUTH_FAILED (the caller fails over) but writes
        only its lease_stale row, and acct-B keeps the gate open."""
        store = RecordingCostStore()
        gate = make_gate(['acct-A', 'acct-B'], cost_store=store)
        first = gate.try_lease()
        second = gate.try_lease()
        assert first is not None and second is not None
        assert first.name == second.name == 'acct-A'
        rejected = AgentResult(success=False, output='', api_error_status=401)
        try:
            verdicts = [
                InvokeSlot(gate, lease).observe(rejected).verdict for lease in (first, second)
            ]
            await gate.flush_events()

            assert verdicts == [AccountVerdict.AUTH_FAILED, AccountVerdict.AUTH_FAILED]
            assert gate.auth_failed_account_names == ('acct-A',)
            assert gate.is_paused is False
            assert [row.event_type for row in store.rows] == ['auth_failed', 'lease_stale']
        finally:
            await gate.shutdown()


@pytest.mark.asyncio
class TestCapExit:
    """step-9: leaving CAPPED counts the pause once, and only the clock or a served probe leaves it."""

    async def test_a_pause_is_counted_once(self):
        """Regression (reviewer_comprehensive/correctness): the cap that pauses
        the gate starts the account's clock and the gate's at one instant, and
        the reopen used to consume both, reporting the pause twice over.

        The pause lies between the instant before the cap and the instant after
        the reopen, so a pause counted once never exceeds that span. The wait
        between the two calls is made several times longer than the cap call
        itself, so a pause counted twice does exceed it.
        """
        gate = make_gate(['acct-A'])
        resets_at = reset_ahead(timedelta(hours=1))

        before = datetime.now(UTC)
        drive_to(gate, 'acct-A', AccountPhase.CAPPED, resets_at=resets_at)
        capped = datetime.now(UTC)
        while datetime.now(UTC) - capped <= 4 * (capped - before):
            pass
        gate.reopen_expired_caps(now=resets_at)
        after = datetime.now(UTC)

        assert 0 < gate.total_pause_secs <= (after - before).total_seconds()

    async def test_a_cap_answer_to_the_resume_probe_keeps_the_account_capped(
        self, tmp_path, monkeypatch, caplog,
    ):
        """A probe's cap verdict moves only an AUTH_FAILED account (to CAPPED).
        A CAPPED account's own resume probe answered with a cap stays CAPPED,
        and its loop waits again."""
        warnings = await _warnings_of_one_resume_probe(
            tmp_path, monkeypatch, caplog, cap_result("You've hit your usage limit · resets in 2h"),
        )

        assert not [msg for msg in warnings if 'demoting' in msg]


# ---------------------------------------------------------------------------
# step-15/16: B8 — SIGHUP, the operator's hard reset: every account that is
# not AUTH_FAILED is forced to AVAILABLE (cancelling its loop), and an
# AUTH_FAILED one leaves only on a probe that ran and was served.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestSighupResetsEveryBlockedAccount:
    """step-15: SIGHUP takes every blocked or claimed account to AVAILABLE and opens the gate."""

    async def test_sighup_resets_every_account_and_ends_their_loops(self, tmp_path, monkeypatch):
        """acct-a CAPPED with its resume loop waiting, acct-b AUTH_FAILED with
        its re-probe loop waiting, acct-c holding a probe claim. SIGHUP (every
        probe served) leaves all three AVAILABLE, the cap's reset gone and the
        pause reason cleared. acct-a's loop is cancelled; acct-b's ends once
        its wait passes, its account no longer AUTH_FAILED."""
        isolate_dotenv(monkeypatch)
        install_probe_cli(tmp_path, monkeypatch, [SERVED] * 3)
        recorder = SleepRecorder().install(monkeypatch)
        sighup = capture_sighup(monkeypatch)
        watch = TaskWatch()
        gate = make_gate(['acct-a', 'acct-b', 'acct-c'], wait_for_reset=True)
        try:
            drive_to(gate, 'acct-a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=1)))
            drive_to(gate, 'acct-b', AccountPhase.AUTH_FAILED)
            claim_probe(gate, 'acct-c')
            await recorder.wait_parked(2)  # acct-a's resume loop and acct-b's re-probe loop
            assert gate.paused_reason != ''

            await sighup(gate)

            assert [snap.phase for snap in gate.account_snapshot()] == [AccountPhase.AVAILABLE] * 3
            assert snapshot_of(gate, 'acct-a').resets_at is None
            assert gate.is_paused is False
            assert gate.paused_reason == ''
            assert len(watch.live()) == 1  # acct-b's re-probe loop, still in its wait
            recorder.release()
            await watch.settle()
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# step-17/18: B2 (DD-5) — the gate serves a caller <=> some account is
# AVAILABLE or PROBING, after every edge. Read publicly: a wait_for_open()
# parked while every account was blocked has returned once one serves, and
# while every account is blocked wait_for_open(timeout=0) answers False (the
# gate is closed). Walked through public moves only (drive_to, claim_probe,
# observe or release on a held claim, a captured SIGHUP): every move from
# every phase on a fresh gate, then seeded random walks on two and three
# accounts. hypothesis is not installed, so the walks are hand-rolled.
# ---------------------------------------------------------------------------

_BLOCKED = (AccountPhase.CAPPED, AccountPhase.AUTH_FAILED)
_SERVING = (AccountPhase.AVAILABLE, AccountPhase.PROBING)
# The held claim settled by observing a result, or released (None). The keys
# are no phase's value: AccountPhase is a StrEnum, so 'capped' would equal CAPPED.
_SETTLES: dict[str, AgentResult | None] = {
    'settle-served': AgentResult(success=True, output=''),
    'settle-cap': AgentResult(success=False, output='', stderr="You've hit your usage limit"),
    'settle-401': AgentResult(success=False, output='', api_error_status=401),
    'settle-release': None,
}
_SIGHUP = 'sighup'


async def _move(
    gate: UsageGate,
    sighup: CapturedSighup,
    claims: dict[str, AccountLease],
    name: str,
    move: AccountPhase | str,
    resets_at: datetime | None = None,
) -> None:
    """Make one public move on account *name*; raises drive_to's ValueError when no route exists.

    *move* is a target phase (drive_to, or claim_probe for PROBE_IN_FLIGHT,
    whose lease *claims* keeps), a key of ``_SETTLES`` (the held claim settled
    by observing that result, or released), or ``_SIGHUP``. A claim SIGHUP
    reset is dropped from *claims*.
    """
    if move == _SIGHUP:
        await sighup(gate)
    elif move in _SETTLES:
        if name not in claims:
            raise ValueError(f'no claim held on {name!r} to settle')
        lease = claims.pop(name)
        result = _SETTLES[move]
        if result is None:
            gate.release_probe_slot(lease.token)
        else:
            InvokeSlot(gate, lease).observe(result)
    elif move is AccountPhase.PROBE_IN_FLIGHT:
        claims[name] = claim_probe(gate, name)
    else:
        drive_to(gate, name, AccountPhase(move), resets_at=resets_at)
    in_flight = set(gate.probe_in_flight_account_names)
    for held in [held for held in claims if held not in in_flight]:
        del claims[held]


async def _check_the_open_state_around(
    gate: UsageGate, move: Callable[[], Awaitable[None]],
) -> None:
    """Await ``move()``, a public move, checking DD-5 publicly around it."""
    waiter = asyncio.create_task(gate.wait_for_open()) if gate.is_paused else None
    try:
        await let_tasks_run()
        assert waiter is None or not waiter.done(), 'wait_for_open returned while every account was blocked'
        await move()
        await let_tasks_run()
        phases = [snap.phase for snap in gate.account_snapshot()]
        assert gate.is_paused == all(phase in _BLOCKED for phase in phases), phases
        if gate.is_paused:
            assert await gate.wait_for_open(timeout=0) is False, f'the gate is open at {phases}'
        if waiter is not None and any(phase in _SERVING for phase in phases):
            assert waiter.done(), f'a parked caller was not woken at {phases}'
    finally:
        if waiter is not None:
            waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiter


async def _check_a_caller_is_served_iff_an_account_serves(gate: UsageGate) -> None:
    """A before_invoke completes iff some account is AVAILABLE or PROBING; it parks otherwise."""
    phases = [snap.phase for snap in gate.account_snapshot()]
    caller = asyncio.create_task(gate.before_invoke())
    try:
        await let_tasks_run()
        assert caller.done() is any(phase in _SERVING for phase in phases), phases
    finally:
        caller.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await caller


@pytest.mark.asyncio
class TestTheGateServesIffAnAccountServes:
    """step-17: DD-5 holds after every public move, from every phase and along random walks."""

    async def test_every_move_from_every_phase(self, tmp_path, monkeypatch):
        isolate_dotenv(monkeypatch)
        install_probe_cli(tmp_path, monkeypatch, [SERVED] * len(AccountPhase))
        taken: list[tuple[AccountPhase, AccountPhase | str]] = []
        for start in AccountPhase:
            for move in [*AccountPhase, *_SETTLES, _SIGHUP]:
                if move is start:
                    continue
                sighup = capture_sighup(monkeypatch)
                gate = make_gate(['a'])
                claims: dict[str, AccountLease] = {}
                try:
                    await _move(gate, sighup, claims, 'a', start, resets_at=(
                        reset_ahead(timedelta(hours=1)) if start is AccountPhase.CAPPED else None
                    ))
                    try:
                        await _check_the_open_state_around(
                            gate, partial(_move, gate, sighup, claims, 'a', move),
                        )
                    except ValueError:
                        continue  # no public route for this move from this phase
                    taken.append((start, move))
                    await _check_a_caller_is_served_iff_an_account_serves(gate)
                finally:
                    await gate.shutdown()

        assert {start for start, _ in taken} == set(AccountPhase)
        assert len(taken) >= 20, taken

    @pytest.mark.parametrize('names', [['a', 'b'], ['a', 'b', 'c']], ids=['two', 'three'])
    async def test_seeded_random_walks(self, tmp_path, monkeypatch, names):
        isolate_dotenv(monkeypatch)
        install_probe_cli(tmp_path, monkeypatch, [SERVED] * 400)
        for seed in range(8):
            rng = random.Random(1234 + seed)
            sighup = capture_sighup(monkeypatch)
            gate = make_gate(names)
            claims: dict[str, AccountLease] = {}
            try:
                for _ in range(20):
                    await self._random_move(gate, sighup, claims, rng)
                await _check_a_caller_is_served_iff_an_account_serves(gate)
            finally:
                await gate.shutdown()

    @staticmethod
    async def _random_move(
        gate: UsageGate,
        sighup: CapturedSighup,
        claims: dict[str, AccountLease],
        rng: random.Random,
    ) -> None:
        """Take one move *rng* picks, picking again while no public route takes it.

        SIGHUP, the only way out of AUTH_FAILED and of a cap with no known
        reset, is offered while every account is blocked; an account that is
        not blocked always has a move. Each SIGHUP probes every account, which
        is what keeps it rare.
        """
        for _ in range(500):
            moves: list[tuple[str, AccountPhase | str]] = [
                (name, phase) for name in gate.account_names for phase in AccountPhase
            ]
            moves += [(name, settle) for name in claims for settle in _SETTLES]
            if gate.is_paused:
                moves.append(('', _SIGHUP))
            name, move = rng.choice(moves)
            resets_at = rng.choice([None, reset_ahead(timedelta(hours=rng.randint(1, 48)))])
            try:
                await _check_the_open_state_around(gate, partial(
                    _move, gate, sighup, claims, name, move,
                    resets_at=resets_at if move is AccountPhase.CAPPED else None,
                ))
            except ValueError:
                continue
            return
        pytest.fail(f'no public move was taken in 500 picks at {gate.account_snapshot()}')


# ---------------------------------------------------------------------------
# step-19: a 401/403 on an account another slot capped meanwhile. Before the
# fix the auth failure took CAPPED -> AUTH_FAILED, which is no legal edge, and
# raised IllegalTransitionError; the cap now takes precedence.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestAuthRejectionOnACappedAccount:
    """step-19: a rejection seen on a lease taken before the cap leaves the cap in place."""

    async def test_a_stale_rejection_leaves_the_cap_in_place(self):
        """Two callers lease acct-A; the first sees a cap, the second a 403.
        The second reads AUTH_FAILED (its caller fails over) and raises
        nothing; acct-A stays CAPPED with its reset, and the only rows are the
        cap's and the stale lease's."""
        store = RecordingCostStore()
        gate = make_gate(['acct-A'], cost_store=store)
        capping = gate.try_lease()
        rejecting = gate.try_lease()
        assert capping is not None and rejecting is not None
        assert capping.name == rejecting.name == 'acct-A'
        try:
            InvokeSlot(gate, capping).observe(
                AgentResult(success=False, output='', stderr="You've hit your usage limit · resets in 1h"),
            )
            capped = snapshot_of(gate, 'acct-A')
            assert capped.phase is AccountPhase.CAPPED and capped.resets_at is not None

            decision = InvokeSlot(gate, rejecting).observe(
                AgentResult(success=False, output='', api_error_status=403),
            )
            await gate.flush_events()

            assert decision.verdict is AccountVerdict.AUTH_FAILED
            assert snapshot_of(gate, 'acct-A') == capped
            assert [row.event_type for row in store.rows] == ['cap_hit', 'lease_stale']
        finally:
            await gate.shutdown()


# ---------------------------------------------------------------------------
# task 2129 (W4-beta) step-1: the slot's account verdict comes from the single
# classify_invocation seam (strict_confirm=True regime), so CliLocalError
# precedence (reify-3604) applies on the account path too, not just at the
# cli_invoke layer.
# ---------------------------------------------------------------------------


class TestObserveAgreesWithTheClassifier:
    """observe's outcome is classify_invocation(strict_confirm=True)'s, and its effect follows it."""

    @pytest.mark.parametrize(
        ('text', 'backend', 'verdict', 'phase', 'near_cap'),
        [
            pytest.param(
                "You've hit your usage limit. Your plan resets in 3h. permission denied: /tmp/x",
                'claude', AccountVerdict.NOT_ACCOUNT, AccountPhase.AVAILABLE, False,
                id='cap-text-with-a-non-cap-marker-is-no-cap',
            ),
            pytest.param(
                "You've hit your usage limit for Claude Pro. Your plan resets in 3 hours.",
                'claude', AccountVerdict.CAPPED, AccountPhase.CAPPED, False,
                id='cap-prefix-with-a-confirm-keyword',
            ),
            pytest.param(
                'Error: usage limit reached',
                'codex', AccountVerdict.CAPPED, AccountPhase.CAPPED, False,
                id='codex-usage-limit-reached',
            ),
            pytest.param(
                "You're close to reaching your usage limit. Your plan resets in 1h.",
                'claude', AccountVerdict.NOT_ACCOUNT, AccountPhase.AVAILABLE, True,
                id='near-cap-resets-phrase',
            ),
        ],
    )
    def test_the_verdict_follows_the_classifier(self, text, backend, verdict, phase, near_cap):
        gate = make_gate(['a'])
        result = AgentResult(success=False, output=text)
        lease = gate.try_lease()
        assert lease is not None

        decision = InvokeSlot(gate, lease, backend=backend).observe(result)

        expected = classify_invocation(result, strict_confirm=True, backend=backend)
        assert type(decision.outcome) is type(expected)
        assert isinstance(expected, CapHit) is (verdict is AccountVerdict.CAPPED)
        assert isinstance(expected, NearCap) is near_cap
        assert decision.verdict is verdict
        snap = snapshot_of(gate, 'a')
        assert (snap.phase, snap.near_cap) == (phase, near_cap)


# ---------------------------------------------------------------------------
# A park is a limit wait on the bound time ledger (shared.wait_ledger)
# ---------------------------------------------------------------------------


class _SpanWatchingLedger(TimeLedger):
    """A TimeLedger that lists every span opened on it and signals the first."""

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        self.kinds: list[SpanKind] = []
        self.opened = asyncio.Event()

    def span(self, kind: SpanKind):
        self.kinds.append(kind)
        self.opened.set()
        return super().span(kind)


_PARK_DEADLINE_SECS = 5.0


async def _park_then(ledger: _SpanWatchingLedger, clock: FakeClock, gate: UsageGate, **kwargs):
    """Start before_invoke under *ledger*, and advance *clock* 30 s once its wait span opens."""
    with bound_ledger(ledger):
        parked = asyncio.create_task(gate.before_invoke(**kwargs))
    # noqa: wall-clock-deadline — shared/tests cannot import wait_responsive; a hang guard on the span the gate opens as it parks  # debt: ticket tkt_0RVCE77JGW0CZGWPSFFZ00REB5
    await asyncio.wait_for(ledger.opened.wait(), timeout=_PARK_DEADLINE_SECS)
    clock.advance(30)
    return parked


class TestParksAreLimitWaits:
    async def test_the_all_capped_park_is_a_limit_wait(self):
        clock = FakeClock()
        ledger = _SpanWatchingLedger(clock)
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))

        parked = await _park_then(ledger, clock, gate)
        drive_to(gate, 'a', AccountPhase.AVAILABLE)
        lease = await asyncio.wait_for(parked, timeout=_PARK_DEADLINE_SECS)
        clock.advance(4)

        assert lease is not None and lease.token == 'fake-token-a'
        assert (ledger.waited(), ledger.active()) == (30, 4)
        assert set(ledger.kinds) == {SpanKind.LIMIT_WAIT}

    async def test_the_scoped_park_is_a_limit_wait(self):
        clock = FakeClock()
        ledger = _SpanWatchingLedger(clock)
        gate = make_gate(['a'])
        async with gate.invoke_slot(model=SCOPE) as slot:
            slot.observe(AgentResult(
                success=False, output='', stderr="You've hit your usage limit · resets in 5h",
            ))
        assert not gate.is_paused, 'a scope cap must leave the fleet open, or this is the all-capped park'

        parked = await _park_then(ledger, clock, gate, scope=SCOPE)
        # KEPT private reach (gate._accounts, gate._scope_waiter): a scope cap
        # ends only when its deadline passes on the wall clock, and only that
        # sweep wakes the scoped park, so no public call releases it now.
        gate._accounts[0].scope_caps[SCOPE].capped = False
        gate._scope_waiter(SCOPE).set()
        lease = await asyncio.wait_for(parked, timeout=_PARK_DEADLINE_SECS)
        clock.advance(4)

        assert lease is not None and lease.token == 'fake-token-a'
        assert (ledger.waited(), ledger.active()) == (30, 4)
        assert set(ledger.kinds) == {SpanKind.LIMIT_WAIT}

    async def test_a_call_that_does_not_park_records_nothing(self):
        clock = FakeClock()
        ledger = _SpanWatchingLedger(clock)
        gate = make_gate(['a'])

        with bound_ledger(ledger):
            lease = await gate.before_invoke()

        assert lease is not None
        assert ledger.kinds == []

    async def test_a_park_started_outside_a_binding_ends_as_before_and_reaches_no_ledger(self):
        clock = FakeClock()
        elsewhere = _SpanWatchingLedger(clock)
        gate = make_gate(['a'])
        drive_to(gate, 'a', AccountPhase.CAPPED, resets_at=reset_ahead(timedelta(hours=5)))

        parked = asyncio.create_task(gate.before_invoke())
        for _ in range(5):
            await asyncio.sleep(0)
        assert not parked.done(), 'with every account capped, before_invoke must park'
        with bound_ledger(elsewhere):
            clock.advance(30)
            drive_to(gate, 'a', AccountPhase.AVAILABLE)
            lease = await asyncio.wait_for(parked, timeout=_PARK_DEADLINE_SECS)

        assert lease is not None and lease.token == 'fake-token-a'
        assert (elsewhere.kinds, elsewhere.waited()) == ([], 0)
