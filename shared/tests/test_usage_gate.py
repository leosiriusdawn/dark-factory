"""Tests for UsageGate — race condition fixes and robustness improvements."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import random
import tempfile
import warnings
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _measured_cli_results import MEASURED_ORG_DISABLED_403
from _usage_gate_seam import (
    SERVED,
    EnvRecordingProbeCli,
    ProbeRun,
    RecordingCostStore,
    SleepRecorder,
    TaskWatch,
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
from shared.testing import claim_probe, drive_to, snapshot_of
from shared.testing_fake_clock import FakeClock
from shared.usage_gate import (
    _LEGAL_TRANSITIONS,
    AccountPhase,
    AccountState,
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


def make_mock_cost_store() -> AsyncMock:
    """Return an AsyncMock that satisfies the CostStore interface."""
    store = AsyncMock()
    store.save_account_event = AsyncMock(return_value=None)
    return store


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


async def _let_tasks_run() -> None:
    """Yield to the event loop until every runnable task has reached its next wait."""
    for _ in range(5):
        await asyncio.sleep(0)


def _observe(gate: UsageGate, name: str, stderr: str) -> None:
    """Lease account *name* alone and observe a failed turn whose stderr is *stderr*."""
    lease = gate.try_lease(exclude=[other for other in gate.account_names if other != name])
    assert lease is not None and lease.name == name
    InvokeSlot(gate, lease).observe(AgentResult(success=False, output='', stderr=stderr))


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
        await _let_tasks_run()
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
        _observe(gate, 'A', "You've hit your usage limit · resets in 0m")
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
        _observe(gate, 'acct-A', "You're close to your usage limit. resets in 2h")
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
            await _let_tasks_run()
            assert not waiter.done(), 'a caller got past the held probe claim'
        finally:
            waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiter

    async def test_a_served_claim_opens_the_gate(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        claim = claim_probe(gate, 'acct-A')
        waiter = asyncio.create_task(gate.before_invoke())
        await _let_tasks_run()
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
# step-07/08: _transition owns per-phase side effects — background-task
# lifecycle (start resume/reprobe task on entering CAPPED/AUTH_FAILED, stamp
# pause_started_at/auth_failed_at) and the B10 shutdown guard (no new
# probe/reprobe task starts while gate._shutting_down is True).
# ---------------------------------------------------------------------------


async def _drain_task(task: asyncio.Task | None) -> None:
    """Cancel *task* and await its settling, so a background task started by
    _transition doesn't leak past the end of the current test."""
    if task is None:
        return
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
class TestTransitionSideEffectsLifecycle:
    """step-07: _transition starts the per-phase background task and stamps
    the matching timestamp; _shutting_down suppresses both starts (B10)."""

    async def test_transition_to_capped_starts_resume_task_and_stamps_pause(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]
        assert acct.resume_task is None
        assert acct.pause_started_at is None

        gate._transition(acct, AccountPhase.CAPPED)

        assert acct.resume_task is not None
        assert acct.pause_started_at is not None
        await _drain_task(acct.resume_task)

    async def test_transition_to_auth_failed_starts_reprobe_task_and_stamps_auth_failed_at(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]
        assert acct.auth_reprobe_task is None
        assert acct.auth_failed_at is None

        gate._transition(acct, AccountPhase.AUTH_FAILED)

        assert acct.auth_reprobe_task is not None
        assert acct.auth_failed_at is not None
        await _drain_task(acct.auth_reprobe_task)

    async def test_transition_to_capped_cancels_pending_auth_reprobe_task(self):
        """AUTH_FAILED -> CAPPED (the sole demotion edge) must cancel the
        now-stale auth_reprobe_task rather than leave it running."""
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]
        gate._transition(acct, AccountPhase.AUTH_FAILED)
        stale_reprobe_task = acct.auth_reprobe_task
        assert stale_reprobe_task is not None

        gate._transition(acct, AccountPhase.CAPPED)

        await asyncio.sleep(0)
        assert stale_reprobe_task.cancelled() or stale_reprobe_task.done()
        await _drain_task(acct.resume_task)

    async def test_shutting_down_blocks_new_resume_task_on_capped(self):
        """B10: _shutting_down=True => a CapHit transition spawns no probe task."""
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]
        gate._shutting_down = True

        gate._transition(acct, AccountPhase.CAPPED)

        assert acct.phase == AccountPhase.CAPPED
        assert acct.resume_task is None

    async def test_shutting_down_blocks_new_reprobe_task_on_auth_failed(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]
        gate._shutting_down = True

        gate._transition(acct, AccountPhase.AUTH_FAILED)

        assert acct.phase == AccountPhase.AUTH_FAILED
        assert acct.auth_reprobe_task is None

    # -----------------------------------------------------------------
    # step-3: cost-event emission, gate-level pause bookkeeping, and
    # recovery bookkeeping (probe_count reset / pause-time consumption /
    # auth_failed_at clearing) owned by _transition itself.
    # -----------------------------------------------------------------

    async def test_transition_to_capped_fires_cap_hit_event_with_reason_and_resets_at(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=make_mock_cost_store())
        acct = gate._accounts[0]
        resets_at = datetime.now(UTC) + timedelta(hours=1)

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._transition(acct, AccountPhase.CAPPED, resets_at=resets_at, reason='hit')

        mock_fire.assert_called_once()
        account_name, event_type, details = mock_fire.call_args[0]
        assert account_name == acct.name
        assert event_type == 'cap_hit'
        parsed = json.loads(details)
        assert parsed['reason'] == 'hit'
        assert parsed['resets_at'] == resets_at.isoformat()
        await _drain_task(acct.resume_task)

    async def test_transition_to_auth_failed_fires_auth_failed_event_with_reason_and_resets_at(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=make_mock_cost_store())
        acct = gate._accounts[0]
        resets_at = datetime.now(UTC) + timedelta(hours=2)

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._transition(acct, AccountPhase.AUTH_FAILED, resets_at=resets_at, reason='403')

        mock_fire.assert_called_once()
        account_name, event_type, details = mock_fire.call_args[0]
        assert account_name == acct.name
        assert event_type == 'auth_failed'
        parsed = json.loads(details)
        assert parsed['reason'] == '403'
        assert parsed['resets_at'] == resets_at.isoformat()
        await _drain_task(acct.auth_reprobe_task)

    async def test_transition_to_capped_without_cost_store_no_json_dumps_or_fire(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]

        with (
            patch('shared.usage_gate.json.dumps') as mock_dumps,
            patch.object(gate, '_fire_cost_event') as mock_fire,
        ):
            gate._transition(acct, AccountPhase.CAPPED, reason='hit')

        mock_dumps.assert_not_called()
        mock_fire.assert_not_called()
        await _drain_task(acct.resume_task)

    async def test_transition_to_auth_failed_without_cost_store_no_json_dumps_or_fire(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]

        with (
            patch('shared.usage_gate.json.dumps') as mock_dumps,
            patch.object(gate, '_fire_cost_event') as mock_fire,
        ):
            gate._transition(acct, AccountPhase.AUTH_FAILED, reason='403')

        mock_dumps.assert_not_called()
        mock_fire.assert_not_called()
        await _drain_task(acct.auth_reprobe_task)

    async def test_transition_to_capped_stamps_gate_pause_when_all_blocked(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        assert gate._paused_reason == ''
        assert gate._pause_started_at is None

        gate._transition(acct, AccountPhase.CAPPED, reason='cap reason xyz')

        assert gate._paused_reason != ''
        assert 'cap reason xyz' in gate._paused_reason
        assert gate._pause_started_at is not None

    async def test_transition_to_capped_leaves_paused_reason_untouched_when_sibling_available(self):
        gate = make_gate(['acct-A', 'acct-B'], wait_for_reset=False, cost_store=None)
        a, b = gate._accounts
        assert gate._paused_reason == ''

        gate._transition(a, AccountPhase.CAPPED, reason='a capped')

        assert b.phase == AccountPhase.AVAILABLE
        assert gate._paused_reason == ''
        assert gate._pause_started_at is None

    async def test_transition_reasonless_closing_edge_preserves_prior_paused_reason(self):
        """Amendment (reviewer_comprehensive): a reason-less closing edge —
        e.g. before_invoke's PROBING -> PROBE_IN_FLIGHT probe-slot claim,
        which calls _transition with no `reason` kwarg — must not clobber a
        real cap/auth reason already recorded in _paused_reason. Only SIGHUP
        clears it (see _on_sighup_async)."""
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        gate._transition(acct, AccountPhase.CAPPED, reason='cap reason xyz')
        assert gate._paused_reason == 'cap reason xyz'

        # Cap resets and the resume-probe confirms → PROBING, then
        # before_invoke claims the sole probing account with the default
        # reason='' — this re-closes the gate (single account) but must not
        # overwrite the previously recorded reason with an empty string.
        gate._transition(acct, AccountPhase.PROBING)
        gate._transition(acct, AccountPhase.PROBE_IN_FLIGHT)

        assert gate._paused_reason == 'cap reason xyz'

    async def test_transition_from_capped_to_probing_resets_probe_count_and_consumes_pause(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.probe_count = 3
        # Backdate BOTH clocks — faithful to what the real cap-entry path
        # stamps for a sole/last account (step-29/30: _total_pause_secs is
        # gate-level-only, so the gate clock is what feeds the assertion
        # below; the per-account clock is still expected to be cleared).
        acct.pause_started_at = datetime.now(UTC) - timedelta(seconds=120)
        gate._pause_started_at = datetime.now(UTC) - timedelta(seconds=120)

        gate._transition(acct, AccountPhase.PROBING)

        assert acct.probe_count == 0
        assert acct.pause_started_at is None
        assert 119 <= gate._total_pause_secs <= 121

    async def test_gate_pause_stops_advancing_once_every_account_reopens(self):
        """Amendment (reviewer_comprehensive): total_pause_secs must stop
        growing once an edge reopens the gate. _pause_started_at (the
        gate-level pause clock, distinct from the per-account
        pause_started_at covered above) must be consumed into
        _total_pause_secs and cleared symmetrically to the closing branch —
        otherwise total_pause_secs keeps growing forever after the very
        first full-gate pause, even while the gate sits open and accounts
        serve traffic."""
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        # Set phase directly (bypassing _transition) and backdate ONLY the
        # gate-level pause clock, so the per-account pause_started_at block
        # (acct.pause_started_at stays None) contributes nothing — isolating
        # the gate-level consumption this amendment adds.
        acct.phase = AccountPhase.CAPPED
        gate._pause_started_at = datetime.now(UTC) - timedelta(seconds=120)

        gate._transition(acct, AccountPhase.PROBING)

        assert gate._pause_started_at is None
        assert 119 <= gate._total_pause_secs <= 121

        # total_pause_secs must not keep advancing now that the gate is open.
        frozen = gate.total_pause_secs
        assert gate.total_pause_secs == frozen == gate._total_pause_secs

    async def test_transition_from_auth_failed_to_available_clears_auth_failed_at(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.AUTH_FAILED
        acct.auth_failed_at = datetime.now(UTC)

        gate._transition(acct, AccountPhase.AVAILABLE)

        assert acct.auth_failed_at is None

    async def test_recovery_from_capped_fires_one_labelled_resumed_event(self):
        # D11 (task 9804): every edge out of CAPPED writes the resumed dual of
        # its cap_hit, labelled with the edge's reason or a fallback.
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=make_mock_cost_store())
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.pause_started_at = datetime.now(UTC)

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._transition(acct, AccountPhase.PROBING)

        mock_fire.assert_called_once_with(
            'acct-A', 'resumed', json.dumps({'label': 'left capped for probing'}),
        )

    async def test_recovery_from_auth_failed_does_not_fire_auth_resumed_event(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=make_mock_cost_store())
        acct = gate._accounts[0]
        acct.phase = AccountPhase.AUTH_FAILED
        acct.auth_failed_at = datetime.now(UTC)

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._transition(acct, AccountPhase.AVAILABLE)

        mock_fire.assert_not_called()


# ---------------------------------------------------------------------------
# step-27/28 (reviewer_comprehensive/robustness_dead_safeguard): the B10
# _shutting_down guard is inert unless production shutdown() arms the flag
# itself — until now _shutting_down was only ever set True by hand in the
# TestTransitionSideEffectsLifecycle tests above. A probe/cost-event task
# completing concurrently with a real shutdown() could still drive a
# CAPPED/AUTH_FAILED _transition that spawns a new background task past
# teardown, leaking it past shutdown.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestShutdownArmsB10Guard:
    """step-27: a real await gate.shutdown() must set _shutting_down=True
    itself, so a _transition racing teardown cannot start a new resume or
    reprobe task."""

    async def test_shutdown_arms_guard_and_blocks_new_resume_task_on_capped(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]

        await gate.shutdown()

        assert gate._shutting_down is True
        gate._transition(acct, AccountPhase.CAPPED)
        assert acct.resume_task is None

    async def test_shutdown_arms_guard_and_blocks_new_reprobe_task_on_auth_failed(self):
        # Separate fresh gate+account from the CAPPED case above: CAPPED ->
        # AUTH_FAILED is not a legal edge and would raise
        # IllegalTransitionError instead of exercising the guard.
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]

        await gate.shutdown()

        assert gate._shutting_down is True
        gate._transition(acct, AccountPhase.AUTH_FAILED)
        assert acct.auth_reprobe_task is None


# ---------------------------------------------------------------------------
# step-5/6: _handle_cap_detected migrated onto _transition (sole writer) —
# the ~10 inline flag writes + open-recompute + cost-event firing this
# handler used to own directly are retired in favor of one _transition call.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestHandleCapDetectedViaTransition:
    """step-5: _handle_cap_detected routes through _transition."""

    async def test_marks_phase_capped_and_starts_resume_task(self):
        gate = make_gate(['acct-A'], wait_for_reset=True, cost_store=None)
        acct = gate._accounts[0]
        resets_at = datetime.now(UTC) + timedelta(hours=1)

        result = gate._handle_cap_detected('usage limit', resets_at, acct.token)

        assert result is True
        assert acct.phase == AccountPhase.CAPPED
        assert acct.resume_task is not None
        await _drain_task(acct.resume_task)

    async def test_fires_exactly_one_cap_hit_event(self):
        cost_store = make_mock_cost_store()
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]
        resets_at = datetime.now(UTC) + timedelta(hours=1)

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._handle_cap_detected('usage limit', resets_at, acct.token)

        mock_fire.assert_called_once()
        _, event_type, _ = mock_fire.call_args[0]
        assert event_type == 'cap_hit'

    async def test_open_recomputed_centrally_single_account_clears(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        gate._handle_cap_detected('usage limit', None, acct.token)

        assert gate._open.is_set() is False

    async def test_open_recomputed_centrally_sibling_available_stays_set(self):
        gate = make_gate(['acct-A', 'acct-B'], wait_for_reset=False, cost_store=None)
        a, b = gate._accounts

        gate._handle_cap_detected('usage limit', None, a.token)

        assert b.phase == AccountPhase.AVAILABLE
        assert gate._open.is_set() is True

    async def test_repeat_call_on_same_account_does_not_raise(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        gate._handle_cap_detected('first', None, acct.token)
        result = gate._handle_cap_detected('second', None, acct.token)  # must not raise

        assert result is True
        assert acct.phase == AccountPhase.CAPPED

    async def test_repeat_call_on_capped_account_fires_cap_hit_only_once(self):
        """The old hand-rolled handler re-fired cap_hit on every repeat
        detection (no idempotency check). Routing through _transition's
        legality guard makes a same-phase repeat call a pure no-op."""
        cost_store = make_mock_cost_store()
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._handle_cap_detected('first', None, acct.token)
            gate._handle_cap_detected('second', None, acct.token)

        assert mock_fire.call_count == 1

    async def test_demotes_auth_failed_account_to_capped_with_auth_cleared(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.AUTH_FAILED)
        assert acct.phase == AccountPhase.AUTH_FAILED

        result = gate._handle_cap_detected('usage limit', None, acct.token)

        assert result is True
        assert acct.phase == AccountPhase.CAPPED
        assert acct.auth_failed is False

    async def test_demotes_auth_failed_account_cancels_stale_auth_reprobe_task(self):
        """The old handler never cancelled a running auth_reprobe_task on
        demotion. Routing through _transition's entering-CAPPED effects must
        cancel it — mirrors test_transition_to_capped_cancels_pending_auth_reprobe_task."""
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        gate._transition(acct, AccountPhase.AUTH_FAILED)
        stale_task = acct.auth_reprobe_task
        assert stale_task is not None
        # Let the reprobe task actually start running and suspend inside its
        # `await asyncio.sleep(interval)` (interval defaults to 3600s) —
        # otherwise it never gets a chance to run before the phase flips and
        # its own `while acct.auth_failed` guard would trivially end it,
        # masking whether _transition's entering-CAPPED effects truly cancel it.
        await asyncio.sleep(0)
        assert stale_task.done() is False

        gate._handle_cap_detected('usage limit', None, acct.token)

        await asyncio.sleep(0)
        assert stale_task.cancelled() or stale_task.done()
        assert acct.phase == AccountPhase.CAPPED


# ---------------------------------------------------------------------------
# step-7/8: _handle_auth_failure migrated onto _transition (sole writer).
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestHandleAuthFailureViaTransition:
    """step-7: _handle_auth_failure routes through _transition."""

    async def test_marks_phase_auth_failed_and_stamps_auth_failed_at(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        result = gate._handle_auth_failure('403 forbidden', acct.token)

        assert result is True
        assert acct.phase == AccountPhase.AUTH_FAILED
        assert acct.auth_failed_at is not None

    async def test_starts_auth_reprobe_task(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        gate._handle_auth_failure('403 forbidden', acct.token)

        assert acct.auth_reprobe_task is not None
        await _drain_task(acct.auth_reprobe_task)

    async def test_fires_exactly_one_auth_failed_event(self):
        cost_store = make_mock_cost_store()
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._handle_auth_failure('403 forbidden', acct.token)

        mock_fire.assert_called_once()
        _, event_type, _ = mock_fire.call_args[0]
        assert event_type == 'auth_failed'

    async def test_event_details_include_resets_at_only_when_reason_mentions_resets(self):
        cost_store = make_mock_cost_store()
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._handle_auth_failure(
                "HTTP 429: You're out of extra usage · resets in 3h", acct.token,
            )

        _, _, details_json = mock_fire.call_args[0]
        details = json.loads(details_json)
        assert 'resets_at' in details

    async def test_event_details_omit_resets_at_for_pure_auth_error(self):
        cost_store = make_mock_cost_store()
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._handle_auth_failure('HTTP 403: token has been revoked', acct.token)

        _, _, details_json = mock_fire.call_args[0]
        details = json.loads(details_json)
        assert 'resets_at' not in details

    async def test_open_recomputed_centrally_single_account_clears(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        gate._handle_auth_failure('403 forbidden', acct.token)

        assert gate._open.is_set() is False

    async def test_open_recomputed_centrally_sibling_available_stays_set(self):
        gate = make_gate(['acct-A', 'acct-B'], wait_for_reset=False, cost_store=None)
        a, b = gate._accounts

        gate._handle_auth_failure('403 forbidden', a.token)

        assert b.phase == AccountPhase.AVAILABLE
        assert gate._open.is_set() is True

    async def test_repeat_call_on_same_account_does_not_raise(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        gate._handle_auth_failure('first', acct.token)
        result = gate._handle_auth_failure('second', acct.token)  # must not raise

        assert result is True
        assert acct.phase == AccountPhase.AUTH_FAILED

    async def test_repeat_call_on_auth_failed_account_fires_event_only_once(self):
        """Mirrors the cap_hit idempotency fix: the old handler re-fired
        auth_failed on every repeat detection with no guard at all."""
        cost_store = make_mock_cost_store()
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            gate._handle_auth_failure('first', acct.token)
            gate._handle_auth_failure('second', acct.token)

        assert mock_fire.call_count == 1


# ---------------------------------------------------------------------------
# step-9/10: the CAPPED->PROBING uncap paths (_refresh_capped_accounts and
# _account_resume_probe_loop success) migrated onto _transition.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestUncapViaTransition:
    """step-9: _refresh_capped_accounts and _account_resume_probe_loop route
    the CAPPED->PROBING uncap edge through _transition (probe_count reset +
    pause-time consumption + centralized _open recompute owned by _transition,
    replacing the two sites' own inline field writes)."""

    async def test_refresh_capped_accounts_past_reset_transitions_to_probing(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.probe_count = 3
        acct.resets_at = datetime.now(UTC) - timedelta(minutes=1)
        # Backdate BOTH clocks (step-29/30: _total_pause_secs is
        # gate-level-only, so the gate clock is what feeds it).
        acct.pause_started_at = datetime.now(UTC) - timedelta(seconds=120)
        gate._pause_started_at = datetime.now(UTC) - timedelta(seconds=120)
        gate._total_pause_secs = 0.0

        result = await gate._refresh_capped_accounts()

        assert result is True
        assert acct.phase == AccountPhase.PROBING
        assert acct.probe_count == 0
        assert acct.pause_started_at is None
        assert 119 <= gate._total_pause_secs <= 121
        assert gate._open.is_set() is True

    async def test_refresh_capped_accounts_future_reset_stays_capped(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.resets_at = datetime.now(UTC) + timedelta(hours=1)

        result = await gate._refresh_capped_accounts()

        assert result is False
        assert acct.phase == AccountPhase.CAPPED

    async def test_probe_loop_success_transitions_to_probing_via_transition(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.probe_count = 0
        acct.resets_at = datetime.now(UTC) - timedelta(minutes=1)
        # Backdate BOTH clocks (step-29/30: _total_pause_secs is
        # gate-level-only, so the gate clock is what feeds it).
        acct.pause_started_at = datetime.now(UTC) - timedelta(seconds=60)
        gate._pause_started_at = datetime.now(UTC) - timedelta(seconds=60)
        gate._total_pause_secs = 0.0
        gate._run_probe = AsyncMock(return_value=True)

        await asyncio.wait_for(gate._account_resume_probe_loop(acct), timeout=5)

        assert acct.phase == AccountPhase.PROBING
        assert acct.probe_count == 0
        assert acct.pause_started_at is None
        assert gate._total_pause_secs >= 59
        assert gate._open.is_set() is True

    async def test_probe_loop_success_still_fires_labeled_resumed_event(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=make_mock_cost_store())
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.probe_count = 0
        acct.resets_at = datetime.now(UTC) - timedelta(minutes=1)
        gate._run_probe = AsyncMock(return_value=True)

        with patch.object(gate, '_write_cost_event', new_callable=AsyncMock) as mock_write:
            await asyncio.wait_for(gate._account_resume_probe_loop(acct), timeout=5)
            # _transition writes 'resumed' fire-and-forget (D11): let it land.
            await asyncio.sleep(0)

        mock_write.assert_awaited_once()
        account_name, event_type, details_json = mock_write.call_args[0]
        assert account_name == acct.name
        assert event_type == 'resumed'
        details = json.loads(details_json)
        assert details['label'] == 'probe #1 confirmed'

    async def test_probe_loop_success_no_ops_when_phase_raced_away(self):
        """Regression (esc-2128-2): _refresh_capped_accounts runs outside
        self._lock and targets the same resets_at event, so it can win the
        CAPPED->PROBING race while _account_resume_probe_loop awaits _run_probe.
        When the probe then returns ok=True from a non-CAPPED phase, the success
        block must be a pure no-op — NOT call _transition(acct, PROBING), which
        would raise IllegalTransitionError inside the fire-and-forget task
        (PROBING/AVAILABLE/PROBE_IN_FLIGHT all lack PROBING as a legal
        successor). Mirrors the auth-reprobe guard in _reprobe_account."""
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.probe_count = 0
        acct.resets_at = datetime.now(UTC) - timedelta(minutes=1)

        async def racing_probe(acct):
            # Simulate _refresh_capped_accounts uncapping this account mid-await.
            acct.phase = AccountPhase.PROBING
            return True

        gate._run_probe = racing_probe

        # Must not raise IllegalTransitionError (PROBING->PROBING is illegal).
        await asyncio.wait_for(gate._account_resume_probe_loop(acct), timeout=5)

        assert acct.phase == AccountPhase.PROBING

    async def test_total_pause_secs_not_double_counted_via_real_cap_path(self):
        """Regression (reviewer_comprehensive/correctness): the REAL production
        path (_handle_cap_detected -> _transition) stamps BOTH the per-account
        pause_started_at AND the gate-level _pause_started_at at the same
        instant, because this is the sole account and its cap closes the gate.
        The two isolated tests above (test_transition_from_capped_to_probing_
        resets_probe_count_and_consumes_pause and test_refresh_capped_accounts_
        past_reset_transitions_to_probing) each backdate only ONE of the two
        clocks, so they never exercise this production state and miss that the
        CAPPED->PROBING uncap used to consume the same elapsed interval TWICE
        — once via the per-account recovery block and once via the gate-reopen
        branch — reporting a 120s pause as ~240s."""
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        # wait_for_reset=False already makes _start_account_resume_probe a
        # no-op, but neutralize it explicitly so this test's intent (isolating
        # the pause-accounting bug) doesn't depend on that unrelated guard.
        gate._start_account_resume_probe = lambda acct: None

        gate._handle_cap_detected('cap', datetime.now(UTC), acct.token)

        # The real path must stamp BOTH clocks together — the state the two
        # isolated tests above never build.
        assert acct.pause_started_at is not None
        assert gate._pause_started_at is not None

        backdated = datetime.now(UTC) - timedelta(seconds=120)
        acct.pause_started_at = backdated
        gate._pause_started_at = backdated
        acct.resets_at = datetime.now(UTC) - timedelta(minutes=1)

        await gate._refresh_capped_accounts()

        assert 119 <= gate._total_pause_secs <= 121, (
            f'expected a single ~120s count, got {gate._total_pause_secs} — '
            'looks double-counted across the per-account and gate-level clocks'
        )
        assert 119 <= gate.total_pause_secs <= 121


# ---------------------------------------------------------------------------
# step-11/12: the auth-recovery (_reprobe_account) and demotion (_run_probe)
# paths migrated onto _transition.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestAuthRecoveryViaTransition:
    """step-11: _reprobe_account and _run_probe's demotion branch route the
    AUTH_FAILED->AVAILABLE and AUTH_FAILED->CAPPED edges through _transition."""

    async def test_reprobe_account_success_transitions_auth_failed_to_available(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.AUTH_FAILED
        acct.auth_failed_at = datetime.now(UTC)
        gate._run_probe = AsyncMock(return_value=True)

        await gate._reprobe_account(acct)

        assert acct.phase == AccountPhase.AVAILABLE
        assert acct.auth_failed_at is None
        assert gate._open.is_set() is True

    async def test_reprobe_account_success_still_fires_auth_resumed_event(self):
        cost_store = make_mock_cost_store()
        gate = make_gate(['a'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.AUTH_FAILED
        gate._run_probe = AsyncMock(return_value=True)

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            await gate._reprobe_account(acct)

        mock_fire.assert_called_once()
        account_name, event_type, _ = mock_fire.call_args[0]
        assert account_name == acct.name
        assert event_type == 'auth_resumed'

    async def test_reprobe_account_repeat_call_fires_auth_resumed_only_once(self):
        """The old handler unconditionally rewrote auth_failed/auth_failed_at
        and re-fired 'auth_resumed' on every successful reprobe call, even
        once the account was already AVAILABLE from a prior success — the
        same class of repeat-call bug fixed for _handle_cap_detected (step-6)
        and _handle_auth_failure (step-8)."""
        cost_store = make_mock_cost_store()
        gate = make_gate(['a'], wait_for_reset=False, cost_store=cost_store)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.AUTH_FAILED
        gate._run_probe = AsyncMock(return_value=True)

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            await gate._reprobe_account(acct)
            await gate._reprobe_account(acct)

        assert mock_fire.call_count == 1

    async def test_reprobe_account_on_already_available_account_is_noop(self):
        """SIGHUP's fan-out calls _reprobe_account on EVERY account after
        force-resetting them all to AVAILABLE — including ones that were
        never auth_failed. Must not raise IllegalTransitionError."""
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        assert acct.phase == AccountPhase.AVAILABLE
        gate._run_probe = AsyncMock(return_value=True)

        await gate._reprobe_account(acct)  # must not raise

        assert acct.phase == AccountPhase.AVAILABLE

    async def test_run_probe_demotion_transitions_auth_failed_to_capped(self):
        """Mirrors the out-of-scope
        test_usage_gate_exhaustive.TestAuthReprobeDemoteOnCapMessage contract:
        an AUTH_FAILED account whose reprobe output contains a cap prefix is
        demoted to CAPPED (the single legal AUTH_FAILED->CAPPED edge)."""
        gate = make_gate(['a'], wait_for_reset=True, cost_store=make_mock_cost_store())
        gate._probe_config_dirs['a'] = MagicMock(path=Path('/tmp/probe-test'))

        acct = gate._accounts[0]
        acct.phase = AccountPhase.AUTH_FAILED
        acct.auth_failed_at = datetime.now(UTC)

        async def _idle_loop() -> None:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(60)
        stale_reprobe_task = asyncio.get_event_loop().create_task(_idle_loop())
        acct.auth_reprobe_task = stale_reprobe_task

        cap_stderr = b"You're out of extra usage \xc2\xb7 resets in 2h"
        proc = MagicMock()
        proc.returncode = 1
        proc.pid = 12345
        proc.communicate = AsyncMock(return_value=(b'', cap_stderr))

        with patch('shared.usage_gate.asyncio.create_subprocess_exec', return_value=proc):
            ok = await gate._run_probe(acct)

        assert ok is False
        assert acct.phase == AccountPhase.CAPPED
        assert acct.auth_failed_at is None
        assert acct.resets_at is not None
        delta = acct.resets_at - datetime.now(UTC)
        assert timedelta(minutes=90) < delta < timedelta(hours=3)
        # Re-read acct.auth_reprobe_task (not the captured stale_reprobe_task
        # local) — this mirrors exactly what the sibling test asserts: the
        # *field* must end up None or settled, not merely that the original
        # task object was asked to cancel (cancellation only takes effect at
        # the task's next suspension point, which may not have happened yet).
        assert (
            acct.auth_reprobe_task is None
            or acct.auth_reprobe_task.cancelled()
            or acct.auth_reprobe_task.done()
        )
        assert stale_reprobe_task is not None  # sanity: it really was set
        assert acct.resume_task is not None
        await _drain_task(acct.resume_task)

    async def test_run_probe_demotion_fires_cap_hit_event(self):
        gate = make_gate(['a'], wait_for_reset=True, cost_store=make_mock_cost_store())
        gate._probe_config_dirs['a'] = MagicMock(path=Path('/tmp/probe-test'))

        acct = gate._accounts[0]
        acct.phase = AccountPhase.AUTH_FAILED

        cap_stderr = b"You're out of extra usage \xc2\xb7 resets in 2h"
        proc = MagicMock()
        proc.returncode = 1
        proc.pid = 12345
        proc.communicate = AsyncMock(return_value=(b'', cap_stderr))

        with (
            patch('shared.usage_gate.asyncio.create_subprocess_exec', return_value=proc),
            patch.object(gate, '_fire_cost_event') as mock_fire,
        ):
            await gate._run_probe(acct)

        mock_fire.assert_called_once()
        _, event_type, _ = mock_fire.call_args[0]
        assert event_type == 'cap_hit'
        await _drain_task(acct.resume_task)

    async def test_run_probe_still_returns_false_on_cap_when_not_auth_failed(self):
        """Preserve the existing _run_probe return-False-on-cap contract for
        a plain (non-auth_failed) account — TestUsageGateProbeExitCodeClassification
        coverage, pinned here too since it shares this method."""
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        gate._probe_config_dirs['a'] = MagicMock(path=Path('/tmp/probe-test'))

        acct = gate._accounts[0]
        assert acct.phase == AccountPhase.AVAILABLE

        cap_stderr = b"You're out of extra usage \xc2\xb7 resets in 2h"
        proc = MagicMock()
        proc.returncode = 1
        proc.pid = 12345
        proc.communicate = AsyncMock(return_value=(b'{"subtype":"error_max_budget_usd"}', cap_stderr))

        with patch('shared.usage_gate.asyncio.create_subprocess_exec', return_value=proc):
            ok = await gate._run_probe(acct)

        assert ok is False
        assert acct.phase == AccountPhase.AVAILABLE


# ---------------------------------------------------------------------------
# step-13/14: the PROBE_IN_FLIGHT edges (confirm_account_ok, release_probe_slot,
# and before_invoke's probe-claim) migrated onto _transition.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestProbeSlotViaTransition:
    """step-13: confirm_account_ok / release_probe_slot / before_invoke's
    probe-claim route the PROBE_IN_FLIGHT<->AVAILABLE/PROBING edges through
    _transition (probe_count reset + centralized _open recompute owned by
    _transition, replacing each site's own inline field writes and
    _open.set()/clear())."""

    async def test_confirm_account_ok_on_probe_in_flight_transitions_via_transition(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.PROBE_IN_FLIGHT
        acct.probe_count = 2
        acct.near_cap = True
        gate._open.clear()

        with patch.object(gate, '_transition', wraps=gate._transition) as mock_transition:
            gate.confirm_account_ok(acct.token)

        mock_transition.assert_called_once_with(acct, AccountPhase.AVAILABLE)
        assert acct.phase == AccountPhase.AVAILABLE
        assert acct.probe_count == 0
        assert acct.near_cap is False
        assert gate._open.is_set() is True

    async def test_confirm_account_ok_on_non_probe_in_flight_does_not_transition(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.near_cap = True
        assert acct.phase == AccountPhase.AVAILABLE

        with patch.object(gate, '_transition', wraps=gate._transition) as mock_transition:
            gate.confirm_account_ok(acct.token)  # must not raise

        mock_transition.assert_not_called()
        assert acct.near_cap is False
        assert acct.phase == AccountPhase.AVAILABLE

    async def test_release_probe_slot_on_probe_in_flight_transitions_via_transition(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.PROBE_IN_FLIGHT
        acct.probe_count = 4
        gate._open.clear()

        with patch.object(gate, '_transition', wraps=gate._transition) as mock_transition:
            gate.release_probe_slot(acct.token)

        mock_transition.assert_called_once_with(
            acct, AccountPhase.AVAILABLE, clear_near_cap=False,
        )
        assert acct.phase == AccountPhase.AVAILABLE
        assert acct.probe_count == 0
        assert gate._open.is_set() is True

    async def test_release_probe_slot_does_not_clear_near_cap(self):
        """release_probe_slot fires on an exception path unrelated to cap
        status — unlike confirm_account_ok, it must leave a stale near_cap
        warning untouched (mirrors the out-of-scope
        test_usage_gate_exhaustive.TestReleaseProbeSlot.
        test_does_not_touch_near_cap_flag contract, which _transition's
        default blanket near_cap clear would otherwise break)."""
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.PROBE_IN_FLIGHT
        acct.near_cap = True

        gate.release_probe_slot(acct.token)

        assert acct.phase == AccountPhase.AVAILABLE
        assert acct.near_cap is True

    async def test_release_probe_slot_noop_when_token_none(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.PROBE_IN_FLIGHT

        gate.release_probe_slot(None)  # must not raise

        assert acct.phase == AccountPhase.PROBE_IN_FLIGHT

    async def test_release_probe_slot_noop_when_token_unknown(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.PROBE_IN_FLIGHT

        gate.release_probe_slot('unknown-token')  # must not raise

        assert acct.phase == AccountPhase.PROBE_IN_FLIGHT

    async def test_release_probe_slot_noop_when_not_probe_in_flight(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        assert acct.phase == AccountPhase.AVAILABLE

        with patch.object(gate, '_transition', wraps=gate._transition) as mock_transition:
            gate.release_probe_slot(acct.token)  # must not raise

        mock_transition.assert_not_called()
        assert acct.phase == AccountPhase.AVAILABLE

    async def test_before_invoke_claims_probing_account_via_transition(self):
        gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]
        acct.phase = AccountPhase.PROBING

        with patch.object(gate, '_transition', wraps=gate._transition) as mock_transition:
            token = await gate.before_invoke()

        mock_transition.assert_called_once_with(acct, AccountPhase.PROBE_IN_FLIGHT)
        assert token is not None
        assert token.token == acct.token
        assert acct.phase == AccountPhase.PROBE_IN_FLIGHT
        assert gate._open.is_set() is False


# ---------------------------------------------------------------------------
# step-15/16: B8 — _on_sighup_async's per-account hard reset migrated onto a
# single forced _transition(acct, AVAILABLE, force=True) call, replacing the
# old 9-field inline reset + standalone self._open.set().
# ---------------------------------------------------------------------------


async def _idle_task() -> asyncio.Task:
    async def _hang() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.sleep(60)
    return asyncio.get_event_loop().create_task(_hang())


@pytest.mark.asyncio
class TestSighupUncapsViaTransition:
    """step-15: _on_sighup_async drives every account that is not
    AUTH_FAILED to AVAILABLE through one forced _transition call each (DD-4)."""

    async def test_sighup_forces_every_account_to_available_via_transition(self):
        gate = make_gate(['a', 'b'], wait_for_reset=False, cost_store=None)
        a, b = gate._accounts
        a.phase = AccountPhase.CAPPED
        a.resets_at = datetime.now(UTC) + timedelta(hours=1)
        a.pause_started_at = datetime.now(UTC) - timedelta(seconds=30)
        a.probe_count = 2
        a.resume_task = await _idle_task()

        b.phase = AccountPhase.PROBE_IN_FLIGHT
        b.auth_reprobe_task = await _idle_task()

        gate._open.clear()
        gate._paused_reason = 'some prior reason'
        gate._reprobe_account = AsyncMock(return_value=None)

        with (
            patch.object(gate, '_transition', wraps=gate._transition) as mock_transition,
            patch('shared.usage_gate.load_dotenv'),
        ):
            await gate._on_sighup_async()

        assert mock_transition.call_count == 2
        for call in mock_transition.call_args_list:
            args, kwargs = call
            assert args[1] == AccountPhase.AVAILABLE
            assert kwargs.get('force') is True

        assert a.phase == AccountPhase.AVAILABLE
        assert b.phase == AccountPhase.AVAILABLE
        await asyncio.sleep(0)
        assert a.resume_task.cancelled() or a.resume_task.done()
        assert b.auth_reprobe_task.cancelled() or b.auth_reprobe_task.done()
        assert a.resets_at is None
        assert a.pause_started_at is None
        assert a.probe_count == 0
        assert gate._open.is_set() is True
        assert gate._paused_reason == ''


# ---------------------------------------------------------------------------
# step-17/18: B2 (DD-5) — the centralized _open recompute invariant
# (gate._open.is_set() <=> any(acct.phase in {AVAILABLE, PROBING})) must hold
# after EVERY _transition call. hypothesis is NOT installed (import fails),
# so this is hand-rolled: an exhaustive walk of every _LEGAL_TRANSITIONS edge
# plus a seeded random.Random multi-account walk, mirroring what a
# hypothesis @given(...) strategy would otherwise generate.
# ---------------------------------------------------------------------------


def _open_invariant_holds(gate: UsageGate) -> bool:
    expected_open = any(
        a.phase in (AccountPhase.AVAILABLE, AccountPhase.PROBING)
        for a in gate._accounts
    )
    return gate._open.is_set() == expected_open


@pytest.mark.asyncio
class TestOpenInvariantProperty:
    """step-17: DD-5 property — _open.is_set() <=> any account in
    {AVAILABLE, PROBING} — holds after every legal _transition edge, both
    exhaustively and over long seeded random walks."""

    async def test_exhaustive_every_legal_edge_preserves_invariant(self):
        for from_phase, targets in _LEGAL_TRANSITIONS.items():
            for to_phase in targets:
                gate = make_gate(['a'], wait_for_reset=False, cost_store=None)
                acct = gate._accounts[0]
                acct.phase = from_phase

                gate._transition(acct, to_phase)

                assert _open_invariant_holds(gate), (
                    f'{from_phase} -> {to_phase} broke the DD-5 _open invariant'
                )
                await _drain_task(acct.resume_task)
                await _drain_task(acct.auth_reprobe_task)

    async def test_random_walk_two_accounts_preserves_invariant(self):
        rng = random.Random(1234)
        gate = make_gate(['a', 'b'], wait_for_reset=False, cost_store=None)
        assert _open_invariant_holds(gate)

        for _ in range(300):
            acct = rng.choice(gate._accounts)
            legal = sorted(_LEGAL_TRANSITIONS.get(acct.phase, frozenset()))
            if not legal:
                continue
            gate._transition(acct, rng.choice(legal))
            assert _open_invariant_holds(gate)

        for acct in gate._accounts:
            await _drain_task(acct.resume_task)
            await _drain_task(acct.auth_reprobe_task)

    async def test_random_walk_three_accounts_preserves_invariant(self):
        rng = random.Random(5678)
        gate = make_gate(['a', 'b', 'c'], wait_for_reset=False, cost_store=None)
        assert _open_invariant_holds(gate)

        for _ in range(300):
            acct = rng.choice(gate._accounts)
            legal = sorted(_LEGAL_TRANSITIONS.get(acct.phase, frozenset()))
            if not legal:
                continue
            gate._transition(acct, rng.choice(legal))
            assert _open_invariant_holds(gate)

        for acct in gate._accounts:
            await _drain_task(acct.resume_task)
            await _drain_task(acct.auth_reprobe_task)

    async def test_force_reset_preserves_invariant(self):
        gate = make_gate(['a', 'b'], wait_for_reset=False, cost_store=None)
        a, b = gate._accounts
        a.phase = AccountPhase.CAPPED
        b.phase = AccountPhase.AUTH_FAILED

        gate._transition(a, AccountPhase.AVAILABLE, force=True)
        assert _open_invariant_holds(gate)

        gate._transition(b, AccountPhase.AVAILABLE, force=True)
        assert _open_invariant_holds(gate)


# ---------------------------------------------------------------------------
# step-19: regression for the review-flagged CAPPED->AUTH_FAILED illegal-edge
# crash (usage_gate.py:744). A concurrent sibling task can cap an account
# (via _handle_cap_detected) after before_invoke already handed it out
# AVAILABLE; when the in-flight caller's request then fails with a 403, the
# unconditional _transition(acct, AUTH_FAILED) call raised
# IllegalTransitionError because CAPPED->AUTH_FAILED is not a legal edge
# (_LEGAL_TRANSITIONS[CAPPED] == {PROBING}). _handle_auth_failure must
# short-circuit to a no-op for an already-CAPPED account instead of crashing.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestHandleAuthFailureOnCappedAccountIsNoop:
    """step-19: _handle_auth_failure on an already-CAPPED account is a no-op
    that does not raise, does not demote the cap, and still returns True."""

    async def test_capped_account_auth_failure_does_not_raise_and_stays_capped(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=make_mock_cost_store())
        acct = gate._accounts[0]
        acct.phase = AccountPhase.CAPPED
        acct.resets_at = datetime.now(UTC) + timedelta(hours=1)
        stashed_resets_at = acct.resets_at

        with patch.object(gate, '_fire_cost_event') as mock_fire:
            result = gate._handle_auth_failure('HTTP 403: forbidden', acct.token)

        assert result is True
        assert acct.phase == AccountPhase.CAPPED
        assert acct.resets_at == stashed_resets_at
        mock_fire.assert_not_called()

    async def test_available_account_still_transitions_to_auth_failed(self):
        gate = make_gate(['acct-A'], wait_for_reset=False, cost_store=None)
        acct = gate._accounts[0]

        result = gate._handle_auth_failure('HTTP 403: forbidden', acct.token)

        assert result is True
        assert acct.phase == AccountPhase.AUTH_FAILED


# ---------------------------------------------------------------------------
# task 2129 (W4-beta) step-1: rewired detect_cap_hit must route through the
# single classify_invocation seam (strict_confirm=True regime) so CliLocalError
# precedence (reify-3604) applies uniformly, not just at the cli_invoke layer.
# ---------------------------------------------------------------------------


class TestDetectCapHitClassifyInvocationConsistency:
    """detect_cap_hit's verdicts must agree with classify_invocation(strict_confirm=True).

    The first test below is RED against today's detect_cap_hit: it scans
    CAP_HIT_PREFIXES/CAP_CONFIRM_KEYWORDS directly and has no notion of
    NON_CAP_CLI_ERROR_MARKERS, so a message that satisfies the cap regime but
    also contains a local-CLI-error marker is (incorrectly) detected as a cap
    hit today. Once detect_cap_hit is rewired onto classify_invocation
    (step-2), CliLocalError precedence applies uniformly and this goes green.
    The remaining tests pin the already-correct claude/codex/near-cap verdicts
    against the classifier so the rewire is verified not to regress them.
    """

    def test_cap_message_with_non_cap_marker_is_not_a_cap_hit(self):
        """reify-3604 structural fix applied to detect_cap_hit, not just cli_invoke.

        The text below satisfies the strict-confirm cap regime (CAP_HIT_PREFIX
        "You've hit your" + CAP_CONFIRM_KEYWORD "usage limit"/"resets") but ALSO
        contains the NON_CAP_CLI_ERROR_MARKER "permission denied". CliLocalError
        must outrank CapHit, so detect_cap_hit must return False and mark no
        account as capped or near-cap.
        """
        gate = make_gate(['a'])
        text = (
            "You've hit your usage limit. Your plan resets in 3h. "
            'permission denied: /tmp/x'
        )
        outcome = classify_invocation(
            AgentResult(success=False, output=text), strict_confirm=True,
        )
        assert not isinstance(outcome, CapHit)

        result = gate.detect_cap_hit('', text)
        assert result is False
        assert gate._accounts[0].capped is False
        assert gate._accounts[0].near_cap is False

    def test_cap_hit_prefix_with_confirm_keyword_agrees_with_classifier(self):
        gate = make_gate(['a'])
        text = "You've hit your usage limit for Claude Pro. Your plan resets in 3 hours."
        outcome = classify_invocation(
            AgentResult(success=False, output=text), strict_confirm=True,
        )
        assert isinstance(outcome, CapHit)

        result = gate.detect_cap_hit('', text)
        assert result is True
        assert gate._accounts[0].capped is True

    def test_codex_usage_limit_reached_agrees_with_classifier(self):
        gate = make_gate(['a'])
        text = 'Error: usage limit reached'
        outcome = classify_invocation(
            AgentResult(success=False, output=text), strict_confirm=True, backend='codex',
        )
        assert isinstance(outcome, CapHit)

        result = gate.detect_cap_hit('', text, backend='codex')
        assert result is True
        assert gate._accounts[0].capped is True

    def test_near_cap_resets_phrase_agrees_with_classifier_and_sets_near_cap(self):
        gate = make_gate(['a'])
        text = "You're close to reaching your usage limit. Your plan resets in 1h."
        outcome = classify_invocation(
            AgentResult(success=False, output=text), strict_confirm=True,
        )
        assert isinstance(outcome, NearCap)

        result = gate.detect_cap_hit('', text)
        assert result is True
        assert gate._accounts[0].near_cap is True
        assert gate._accounts[0].capped is False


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
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.resets_at = datetime.now(UTC) + timedelta(hours=5)

        parked = await _park_then(ledger, clock, gate)
        drive_to(gate, 'a', AccountPhase.AVAILABLE)
        gate._open.set()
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
            slot.report(CapHit(
                resets_at=datetime.now(UTC) + timedelta(hours=5), reason='test cap',
            ))
        assert not gate.is_paused, 'a scope cap must leave the fleet open, or this is the all-capped park'

        parked = await _park_then(ledger, clock, gate, scope=SCOPE)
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
        acct = gate._accounts[0]
        drive_to(gate, acct.name, AccountPhase.CAPPED)
        acct.resets_at = datetime.now(UTC) + timedelta(hours=5)

        parked = asyncio.create_task(gate.before_invoke())
        for _ in range(5):
            await asyncio.sleep(0)
        assert not parked.done(), 'with every account capped, before_invoke must park'
        with bound_ledger(elsewhere):
            clock.advance(30)
            drive_to(gate, 'a', AccountPhase.AVAILABLE)
            gate._open.set()
            lease = await asyncio.wait_for(parked, timeout=_PARK_DEADLINE_SECS)

        assert lease is not None and lease.token == 'fake-token-a'
        assert (elsewhere.kinds, elsewhere.waited()) == ([], 0)
