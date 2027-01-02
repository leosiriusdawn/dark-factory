"""Whoever owns the project carries out an operator's request (orchestrator/agent_recovery_control.py)."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from _agent_attempt_fakes import (
    EFFECT,
    LOST,
    PROJECT,
    UNREACHABLE,
    attempt_spec,
    binding,
    workspace_ready,
)
from _agent_transport_rig import review_left_stored
from _agent_worker_peer import review_spec
from _escalation_server_factory import StubHarnessOps, dark_factory_server
from _fake_ssh import install_fake_ssh
from escalation.queue import EscalationQueue
from shared.cost_store import CostStore
from shared.project_layout import (
    agent_attempts_db,
    agent_results_dir,
    escalation_queue_dir,
    runs_db,
)
from shared.transcript_archive import durable_archive_path, resolve_archive_root

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    EffectOutcome,
    EffectReported,
    HandedToOperator,
    Owner,
    StartIntended,
    Termination,
    TerminationKind,
)
from orchestrator.agent_host_cli import run_review_trial
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_recovery import AbandonOrder, AgentRecovery, RecoveryReport
from orchestrator.agent_recovery_control import (
    AbandonRequest,
    RecoverRequest,
    RequestRefused,
    carry_out,
)
from orchestrator.agent_recovery_escalations import AttemptEscalations
from orchestrator.agent_review_trial import ReviewTrial, TrialReport
from orchestrator.config import EscalationConfig, OrchestratorConfig
from orchestrator.project_lock import ProjectLocked, acquire_project_lock, hold_project_lock

pytestmark = pytest.mark.medium

_ORDER = AbandonOrder(
    operator='leo', reason='the disk died', loss='one review',
    termination=Termination(kind=TerminationKind.HOST_ISOLATED, evidence='powered off'))


@pytest.fixture
def listener() -> Iterator[socket.socket]:
    """The port of the project's MCP server, which refuses every connection until a server listens on it."""
    with socket.socket() as bound:
        bound.bind(('127.0.0.1', 0))
        yield bound


@pytest.fixture
def config(tmp_path: Path, listener: socket.socket) -> OrchestratorConfig:
    host, port = listener.getsockname()
    return OrchestratorConfig(project_root=tmp_path, escalation=EscalationConfig(host=host, port=port))


async def _held(config: OrchestratorConfig) -> AttemptRecord:
    """An attempt that was handed to an operator, with its escalation open on disk."""
    async def status(task_id: str) -> str:
        return 'blocked'

    async def block(task_id: str) -> None:
        raise AssertionError('it is blocked already')

    ledger = AgentLedger(agent_attempts_db(config.project_root))
    record = await ledger.acquire(attempt_spec(project=PROJECT), binding(), slots=1)
    for event, by in (
        (workspace_ready(record), Owner.WORKFLOW), (StartIntended(), Owner.WORKFLOW), (LOST, Owner.WORKFLOW),
        (UNREACHABLE, Owner.RECOVERY),
    ):
        record = (await ledger.apply(record.ref, event, by=by)).record
    escalation_id = await AttemptEscalations(
        queue=lambda: EscalationQueue(escalation_queue_dir(config.project_root)), task_status=status,
        block_task=block, filing_claimant=lambda: None).hand_over(record, 'too long')
    assert escalation_id is not None
    handed = HandedToOperator(escalation_id=escalation_id)
    return (await ledger.apply(record.ref, handed, by=Owner.RECOVERY)).record


class TestWhileTheServiceIsStopped:
    @pytest.mark.parametrize('archives', [
        True, pytest.param(False, marks=pytest.mark.defect('review:15642:a85d541aabc5'))])
    def test_a_stored_result_is_published_charged_and_settled(
        self, config: OrchestratorConfig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, archives: bool,
    ) -> None:
        config.transcript_archive.enabled = archives
        install_fake_ssh(tmp_path / 'ssh', monkeypatch)
        record = asyncio.run(review_left_stored(
            AgentLedger(agent_attempts_db(config.project_root)), agent_results_dir(config.project_root),
            review_spec(), binding()))

        report = carry_out(RecoverRequest(record.ref, operator='leo', reason='try it'), config)

        assert (report.resolved, report.state) == (True, AttemptState.SETTLED.value)
        archive = resolve_archive_root(config.project_root, config.transcript_archive.root)
        assert (durable_archive_path(archive, '42', str(record.session_id)) is not None) is archives

        async def charged() -> bool:
            async with CostStore(runs_db(config.project_root)) as store:
                return await store.attempt_is_charged(str(record.ref.request_id))
        assert asyncio.run(charged())

    def test_what_the_operator_found_out_settles_an_unknown_call(
        self, config: OrchestratorConfig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        install_fake_ssh(tmp_path / 'ssh', monkeypatch)
        unknown = EffectReported(call_id=EFFECT.call_id, outcome=EffectOutcome.UNKNOWN)
        record = asyncio.run(review_left_stored(
            AgentLedger(agent_attempts_db(config.project_root)), agent_results_dir(config.project_root),
            review_spec(), binding(), EFFECT, unknown))

        unresolved = carry_out(RecoverRequest(record.ref, operator='leo', reason='try it'), config)
        report = carry_out(RecoverRequest(
            record.ref, operator='leo', reason='it is there', effects={EFFECT.call_id: EffectOutcome.APPLIED}), config)

        assert (unresolved.resolved, unresolved.state) == (False, AttemptState.HELD.value)
        assert EFFECT.call_id in unresolved.detail
        assert (report.resolved, report.state) == (True, AttemptState.SETTLED.value)

    def test_the_command_acts_itself_and_closes_the_escalation_on_disk(self, config: OrchestratorConfig) -> None:
        record = asyncio.run(_held(config))

        report = carry_out(AbandonRequest(record.ref, _ORDER), config)

        assert (report.resolved, report.state) == (True, AttemptState.ABANDONED.value)
        queue = EscalationQueue(escalation_queue_dir(config.project_root))
        assert queue.get_pending() == []
        escalation_id = record.require_hold().escalation_id
        assert escalation_id is not None
        closed = queue.get(escalation_id)
        assert closed is not None
        assert closed.status == 'resolved'

    def test_nobody_else_can_start_until_it_is_done(
        self, config: OrchestratorConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        record = asyncio.run(_held(config))
        tried: list[str] = []
        abandon = AgentRecovery.abandon

        async def watched(recovery: AgentRecovery, ref: RequestRef, order: AbandonOrder) -> RecoveryReport:
            with pytest.raises(ProjectLocked) as locked:
                acquire_project_lock(config.project_root)
            tried.append(locked.value.holder)
            return await abandon(recovery, ref, order)

        monkeypatch.setattr(AgentRecovery, 'abandon', watched)
        carry_out(AbandonRequest(record.ref, _ORDER), config)
        assert len(tried) == 1
        with hold_project_lock(config.project_root):
            pass


class _Server(uvicorn.Server):
    """A server that says when it accepts connections, or that it never will."""

    def __init__(self, config: uvicorn.Config) -> None:
        super().__init__(config)
        self.settled = threading.Event()

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        await super().startup(sockets=sockets)
        self.settled.set()

    def run(self, sockets: list[socket.socket] | None = None) -> None:
        try:
            super().run(sockets=sockets)
        finally:
            self.settled.set()


@contextlib.contextmanager
def _serving(config: OrchestratorConfig, listener: socket.socket, **ops: Callable[..., Any]) -> Iterator[None]:
    """The running orchestrator of this project: it holds the lock, and its MCP server answers on *listener*."""
    queue = EscalationQueue(escalation_queue_dir(config.project_root))
    app = dark_factory_server(queue, ops=StubHarnessOps(**ops)).http_app()
    server = _Server(uvicorn.Config(app, log_level='error'))
    thread = threading.Thread(target=server.run, args=([listener],), daemon=True)
    with hold_project_lock(config.project_root):
        thread.start()
        try:
            server.settled.wait()
            assert server.started
            yield
        finally:
            server.should_exit = True
            thread.join()


class TestWhileTheServiceRuns:
    _REF = RequestRef(request_id=attempt_spec().identity.request_id, generation=3)

    def _report(self) -> RecoveryReport:
        return RecoveryReport(
            request_id=str(self._REF.request_id), generation=3, project_id=PROJECT, task_id='42', host='box',
            state='held', resolved=False, detail='the worker is gone')

    def test_it_is_asked_and_the_journal_is_left_to_it(
        self, config: OrchestratorConfig, listener: socket.socket,
    ) -> None:
        asked: list[tuple[Any, ...]] = []

        async def recover(
            ref: RequestRef, *, operator: str, reason: str, effects: dict[str, EffectOutcome],
        ) -> dict[str, Any]:
            asked.append((ref, operator, reason, effects))
            return self._report().to_dict()

        async def abandon(ref: RequestRef, order: AbandonOrder) -> dict[str, Any]:
            asked.append((ref, order))
            return {'error': 'nothing shows it', 'code': 'unproven'}

        with _serving(config, listener, recover_agent_attempt=recover, abandon_agent_attempt=abandon):
            assert carry_out(RecoverRequest(self._REF, operator='leo', reason='try it'), config) == self._report()
            outcomes = {'call-1': EffectOutcome.APPLIED, 'call-2': EffectOutcome.NOT_APPLIED}
            carry_out(RecoverRequest(self._REF, operator='leo', reason='seen', effects=outcomes), config)
            with pytest.raises(RequestRefused, match='unproven: nothing shows it'):
                carry_out(AbandonRequest(self._REF, _ORDER), config)

        assert asked == [
            (self._REF, 'leo', 'try it', {}), (self._REF, 'leo', 'seen', outcomes), (self._REF, _ORDER)]
        assert not agent_attempts_db(config.project_root).exists()

    def test_a_trial_is_asked_for_and_not_started_here(
        self, config: OrchestratorConfig, listener: socket.socket, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        shown = TrialReport(
            host='box', machine_id='m-1', role='reviewer_comprehensive', profile='reviewer', qualified=True,
            detail='it holds', request_id='r-1', cost_usd=0.25)
        monkeypatch.setattr(ReviewTrial, 'run', None)
        answers = [shown.to_dict(), {'error': 'box is benched', 'code': 'refused'}]

        async def trial(host: str, role: str) -> dict[str, Any]:
            assert (host, role) == ('box', 'reviewer_comprehensive')
            return answers.pop(0)

        with _serving(config, listener, run_agent_trial=trial):
            assert run_review_trial('box', 'reviewer_comprehensive', config) == shown
            with pytest.raises(RequestRefused, match='refused: box is benched'):
                run_review_trial('box', 'reviewer_comprehensive', config)
        assert not runs_db(config.project_root).exists()

    def test_a_trial_is_refused_when_nobody_answers(self, config: OrchestratorConfig) -> None:
        with hold_project_lock(config.project_root), pytest.raises(RequestRefused, match='PID'):
            run_review_trial('box', 'reviewer_comprehensive', config)

    def test_but_does_not_answer(self, config: OrchestratorConfig) -> None:
        with hold_project_lock(config.project_root), pytest.raises(RequestRefused) as refused:
            carry_out(RecoverRequest(self._REF, operator='leo', reason='try it'), config)
        for fact in ('PID', f':{config.escalation.port}/mcp'):
            assert fact in str(refused.value)
        assert not agent_attempts_db(config.project_root).exists()
