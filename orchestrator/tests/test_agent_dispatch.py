"""One attempt of a session, on a granted host or here (plans/remote-agent-workers-prd.md §3-§5, task 15642)."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from _agent_attempt_fakes import attempt_spec
from _agent_dispatch_scene import CentralTools, DispatchScene, central_tools, dispatching
from _agent_frame_relay import Fate, FrameFault
from _agent_recovery_rig import LOST_SEAL, scene
from _agent_review_scene import reviews
from _agent_roster_fakes import FULL_TRUST
from _agent_transport_rig import CREDENTIAL, VERDICT, WORKER_IDENTITY, rig, worker_host
from _central_server_fake import tool_result
from shared.cli_result import AgentResult, RemoteAttempt
from shared.run_events import EventType

from orchestrator.agent_attempt_state import (
    AttemptState,
    EffectOutcome,
    FenceReason,
    Owner,
)
from orchestrator.agent_execution import AttemptInterrupted, AttemptUnresolved
from orchestrator.agent_host_health import HostFailed
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_hosts import AgentHosts
from orchestrator.agent_pool import NotPlaced, NotPlacedReason
from orchestrator.agent_protocol import Interrupted, Side, ToolReply, protocol_identity

__all__ = ['central_tools', 'dispatching', 'reviews', 'rig', 'scene', 'worker_host']

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

S, R = AttemptState, NotPlacedReason
ROLE = 'reviewer_comprehensive'


class TestWithoutAnythingToAsk:
    @pytest.mark.parametrize('why', ['no host', 'no such role'])
    async def test_the_attempt_runs_here_untouched(self, dispatching: DispatchScene, why: str) -> None:
        nobody = AgentHosts(source=dispatching.roster().source, hosts={})
        hosts = dispatching.pool(nobody if why == 'no host' else None)
        seen: list[Any] = []

        class Here:
            async def execute(self, spec: Any, context: Any) -> AgentResult:
                seen.append((spec, context))
                return await session.execute(spec, context)

        session = dispatching.session(hosts=hosts)
        result = await dispatching.reviews.launch(Here(), role='judge' if why == 'no such role' else ROLE)

        assert result is dispatching.here.result
        [(spec, context)], [(ran, where)] = seen, dispatching.here.runs
        assert ran is spec
        assert where is context
        assert not dispatching.rig.ledger.db_path.exists()
        assert (dispatching.events, dispatching.rig.ssh.calls()) == ([], [])


class TestAPlacedReview:
    async def test_returns_the_workers_result_as_this_attempts(self, dispatching: DispatchScene) -> None:
        result = await dispatching.reviews.launch(dispatching.session())

        record = await dispatching.record()
        assert result.success
        assert result.remote_attempt == RemoteAttempt(str(record.ref.request_id), 'box')
        assert dispatching.here.runs == []
        assert dispatching.reviews.artifacts.read_verdict(ROLE) == json.loads(VERDICT)
        assert (record.state, record.owner) == (S.PUBLISHING, Owner.WORKFLOW)
        assert dispatching.reviews.rows() == []

    async def test_pins_and_journals_what_it_is_about(self, dispatching: DispatchScene) -> None:
        await dispatching.reviews.launch(dispatching.session(), env={'MCP_TIMEOUT': '90000'})

        record = await dispatching.record()
        assert dispatching.rig.worker.attempt is not None
        sent = dispatching.rig.worker.attempt.spec()
        checkouts = dispatching.rig.host.checkouts
        assert sent.pins == record.pins
        assert (record.pins.base_sha, record.pins.tip_sha) == (checkouts.base, checkouts.tip)
        assert (record.pins.generation, record.pins.profile) == (1, 'reviewer')
        assert (record.pins.factory_sha, record.pins.protocol) == (WORKER_IDENTITY.factory_sha, protocol_identity())
        assert sent.launch.spawn_env['MCP_TIMEOUT'] == '90000'
        assert dispatching.rig.worker.credential == CREDENTIAL
        charge = record.charge
        assert charge is not None
        assert (charge.run_id, charge.account_name, charge.model, charge.role, charge.billing) == (
            'run-1', 'max-d', sent.launch.model, ROLE, sent.billing)

    async def test_tells_where_it_ran_and_what_came_back(self, dispatching: DispatchScene) -> None:
        await dispatching.reviews.launch(dispatching.session())

        ref = (await dispatching.record()).ref
        named = {'request_id': str(ref.request_id), 'generation': 1, 'host': 'box'}
        assert dispatching.told(EventType.agent_attempt_placed) == [{**named, 'reason': None, 'detail': None}]
        assert dispatching.told(EventType.agent_attempt_delivered) == [
            {**named, 'outcome': 'completed', 'withheld': None, 'transcript_missing': None}]
        assert {(task, role) for _, task, role, _ in dispatching.events} == {('42', ROLE)}


async def _bench(scene: DispatchScene) -> None:
    for _ in range(3):
        await scene.rig.ledger.record_host('box', HostFailed(reason='no route'))


async def _occupy(scene: DispatchScene) -> None:
    """Another task takes the host's only slot."""
    await scene.rig.ledger.acquire(attempt_spec(task='77'), host_binding(scene.rig.target), slots=99)


async def _soil(scene: DispatchScene) -> None:
    (scene.reviews.checkout / 'lib.py').write_text('x = 3\n')


async def _nothing(scene: DispatchScene) -> None:
    pass


class TestAnUnplacedReview:
    @pytest.mark.parametrize(('reason', 'prepare', 'pool', 'launch'), [
        (R.DISABLED, _nothing, {'hosts': {'enabled': False}}, {}),
        (R.UNSUPPORTED, _nothing, {}, {'env': {'CARGO_HOME': '/home/me/.cargo'}}),
        (R.DIRTY, _soil, {}, {}),
        (R.UNQUALIFIED, _nothing, {'qualified': False}, {}),
        (R.UNHEALTHY, _bench, {}, {}),
        (R.BUSY, _occupy, {}, {}),
    ], ids=lambda value: value.value if isinstance(value, NotPlacedReason) else '')
    async def test_runs_here_and_says_why(
        self, dispatching: DispatchScene, reason: NotPlacedReason,
        prepare: Callable[[DispatchScene], Awaitable[None]], pool: dict[str, Any], launch: dict[str, Any],
    ) -> None:
        await prepare(dispatching)
        hosts = dispatching.pool(
            dispatching.roster(**pool.get('hosts', {})), qualified=pool.get('qualified', True))

        result = await dispatching.reviews.launch(dispatching.session(hosts=hosts), **launch)

        assert result is dispatching.here.result
        [(ran, _)] = dispatching.here.runs
        [told] = dispatching.told(EventType.agent_attempt_placed)
        assert (told['host'], told['reason'], told['request_id']) == (
            None, reason.value, str(ran.identity.request_id))
        assert told['detail']
        assert dispatching.rig.ssh.calls() == []

    async def test_runs_here_while_this_process_does_not_know_its_commit(self, dispatching: DispatchScene) -> None:
        await dispatching.reviews.launch(dispatching.session(factory_sha=None))
        [told] = dispatching.told(EventType.agent_attempt_placed)
        assert told['reason'] == R.UNSUPPORTED.value
        assert len(dispatching.here.runs) == 1

    @pytest.mark.parametrize('held_by', ['an attempt', 'a damaged journal'])
    async def test_runs_nowhere_while_an_earlier_attempt_may_act(
        self, dispatching: DispatchScene, held_by: str,
    ) -> None:
        if held_by == 'an attempt':
            await dispatching.rig.ledger.acquire(
                attempt_spec(task='42'), host_binding(dispatching.rig.target), slots=1)
        else:
            dispatching.reviews.scene.corrupt_the_journal()
        with pytest.raises(AttemptUnresolved):
            await dispatching.reviews.launch(dispatching.session())
        assert dispatching.here.runs == []
        assert dispatching.rig.ssh.calls() == []


class _Contested:
    """The real pool, whose first leases somebody faster gets and lets go again."""

    has_hosts = True

    def __init__(self, scene: DispatchScene, *, lost: int) -> None:
        self._pool, self._lost = scene.pool(), lost
        self.looks = self.leases = 0

    async def place(self, **asked: Any) -> Any:
        self.looks += 1
        return await self._pool.place(**asked)

    async def lease(self, *asked: Any, **charge: Any) -> Any:
        self.leases += 1
        if self.leases <= self._lost:
            return NotPlaced(R.BUSY, 'somebody was faster')
        return await self._pool.lease(*asked, **charge)


class TestALeaseThatIsLost:
    async def test_to_another_task_gets_one_fresh_look(self, dispatching: DispatchScene) -> None:
        contested = _Contested(dispatching, lost=1)
        result = await dispatching.reviews.launch(dispatching.session(hosts=contested))
        assert result.remote_attempt is not None
        assert (contested.looks, contested.leases) == (2, 2)
        assert dispatching.here.runs == []

    async def test_twice_runs_here_without_a_third_look(self, dispatching: DispatchScene) -> None:
        contested = _Contested(dispatching, lost=9)
        await dispatching.reviews.launch(dispatching.session(hosts=contested))
        assert (contested.looks, contested.leases) == (2, 2)
        [told] = dispatching.told(EventType.agent_attempt_placed)
        assert (told['host'], told['reason']) == (None, R.BUSY.value)
        assert len(dispatching.here.runs) == 1

    async def test_to_an_attempt_of_the_same_task_runs_nowhere(self, dispatching: DispatchScene) -> None:
        async def overtaken() -> None:
            await dispatching.rig.ledger.acquire(
                attempt_spec(task='42'), host_binding(dispatching.rig.target), slots=99)
        dispatching.before_leasing += [overtaken]
        with pytest.raises(AttemptUnresolved):
            await dispatching.reviews.launch(dispatching.session())
        assert dispatching.here.runs == []


class TestAHostThatLaunchesNothing:
    @pytest.mark.parametrize('refusal', ['preflight', 'not launched'])
    async def test_has_the_attempt_run_here_once_as_another(self, dispatching: DispatchScene, refusal: str) -> None:
        if refusal == 'preflight':
            dispatching.rig.refuses_preflight = True
        else:
            dispatching.rig.worker.refuses = 'no sandbox'

        result = await dispatching.reviews.launch(dispatching.session())

        assert result is dispatching.here.result
        [(ran, _)] = dispatching.here.runs
        record = await dispatching.record()
        assert record.state is S.RELEASED
        assert ran.identity.request_id != record.ref.request_id
        assert ran.pins is None
        sent, here = dispatching.told(EventType.agent_attempt_placed)
        assert (sent['host'], here['host']) == ('box', None)
        assert here['request_id'] == str(ran.identity.request_id)


class TestAnAttemptThatIsNotResolved:
    async def test_because_its_connection_was_lost(self, dispatching: DispatchScene) -> None:
        dispatching.rig.faults = {0: LOST_SEAL}
        with pytest.raises(AttemptUnresolved):
            await dispatching.reviews.launch(dispatching.session())
        assert (await dispatching.record()).owner is Owner.RECOVERY
        assert dispatching.here.runs == []

    async def test_because_its_result_cannot_be_put_in_place(self, dispatching: DispatchScene) -> None:
        verdicts = dispatching.reviews.artifacts.artifact_path('verdicts')
        verdicts.chmod(0o500)
        try:
            with pytest.raises(AttemptUnresolved, match='verdicts'):
                await dispatching.reviews.launch(dispatching.session())
        finally:
            verdicts.chmod(0o755)
        record = await dispatching.record()
        assert record.owner is Owner.RECOVERY
        assert record.fence is not None
        assert record.fence.event.reason is FenceReason.DELIVERY_FAILED
        assert dispatching.here.runs == []

    async def test_because_its_worker_asked_for_a_service_of_this_workstation(
        self, dispatching: DispatchScene, central_tools: CentralTools,
    ) -> None:
        dispatching.rig.worker.tool_calls = [('fused-memory', 'add_memory', {})]
        with pytest.raises(AttemptUnresolved):
            await central_tools.scene.reviews.launch(dispatching.session(), mcp_config={'mcpServers': {
                'fused-memory': central_tools.memory.entry()}})
        fence = (await dispatching.record()).fence
        assert fence is not None
        assert fence.event.reason is FenceReason.PROTOCOL_VIOLATION
        assert central_tools.memory.requests == []


def _said(reply: ToolReply) -> str:
    assert reply.is_error
    return str(reply.result)


@pytest.mark.real_mcp_session
class TestAnAgentWithCentralTools:
    async def test_reaches_them_as_this_workstations_task(
        self, dispatching: DispatchScene, central_tools: CentralTools,
    ) -> None:
        worker, root = dispatching.rig.worker, str(dispatching.reviews.project)
        worker.tool_calls = [
            ('fused-memory', 'search', {'query': 'q'}),
            ('escalation', 'escalate_info', {'summary': 's', 'category': 'risk_identified'})]
        session = central_tools.session()

        result = await central_tools.launch(session)
        delivered = await dispatching.record()
        await session.charged(result)
        ended = await dispatching.record()

        agent = f'claude-task-42-{ROLE}'
        assert result.remote_attempt is not None
        assert dispatching.reviews.artifacts.read_verdict(ROLE) == json.loads(VERDICT)
        assert central_tools.memory.calls('search') == [
            {'query': 'q', 'project_id': 'dark_factory', 'caller_agent_id': agent, 'caller_task_id': '42'}]
        assert central_tools.escalation.applied == [('escalate_info', {
            'summary': 's', 'category': 'risk_identified', 'task_id': '42', 'agent_role': ROLE, 'project_root': root})]
        assert {request.headers['x-escalation-identity'] for request in central_tools.escalation.requests} == {
            central_tools.IDENTITY}
        assert [reply.is_error for reply in worker.replies.values()] == [False, False]
        [effect] = delivered.effects
        assert (effect.call.tool, effect.outcome) == ('escalate_info', EffectOutcome.APPLIED)
        assert effect.response is not None
        assert ended.state is S.SETTLED
        assert [effect.response for effect in ended.effects] == [None]

    async def test_is_delivered_only_once_its_last_change_has_its_outcome(
        self, dispatching: DispatchScene, central_tools: CentralTools,
    ) -> None:
        release = central_tools.memory.tool('submit_task').hold()
        dispatching.rig.worker.tool_calls = [('fused-memory', 'submit_task', {'title': 't'})]
        dispatching.rig.worker.calls_at_once = True
        dispatching.rig.worker.finishes.clear()

        launching = asyncio.create_task(central_tools.launch())
        await central_tools.memory.has_applied('submit_task')
        dispatching.rig.worker.finishes.set()
        waiting = await dispatching.rig.journaled(lambda record: record.state is S.STAGED)
        undelivered = dispatching.reviews.artifacts.read_verdict(ROLE)
        release.set()
        result = await launching

        assert [effect.outcome for effect in waiting.effects] == [None]
        assert undelivered is None
        assert result.remote_attempt is not None
        assert [effect.outcome for effect in (await dispatching.record()).effects] == [EffectOutcome.APPLIED]
        assert dispatching.reviews.artifacts.read_verdict(ROLE) is not None

    async def test_is_left_to_recovery_when_nobody_knows_what_it_changed(
        self, dispatching: DispatchScene, central_tools: CentralTools,
    ) -> None:
        central_tools.memory.tool('submit_task').cuts = 1
        dispatching.rig.worker.tool_calls = [('fused-memory', 'submit_task', {'title': 't'})]

        with pytest.raises(AttemptUnresolved):
            await central_tools.launch()
        record = await dispatching.record()
        with pytest.raises(AttemptUnresolved):
            await central_tools.launch()

        assert (record.state, record.owner) == (S.STAGED, Owner.RECOVERY)
        assert record.publication is None
        assert [effect.outcome for effect in record.effects] == [EffectOutcome.UNKNOWN]
        assert dispatching.reviews.artifacts.read_verdict(ROLE) is None
        assert dispatching.here.runs == []
        assert len(central_tools.memory.calls('submit_task')) == 1

    async def test_loses_them_when_its_host_is_revoked(
        self, dispatching: DispatchScene, central_tools: CentralTools,
    ) -> None:
        pool = dispatching.pool()

        revoked = dispatching.roster(enabled=False, trust={**FULL_TRUST, 'prompts': False})

        def revoke(arguments: Any) -> dict[str, Any]:
            pool.hosts = revoked
            return tool_result({'results': []})

        central_tools.memory.tool('search').answer = revoke
        dispatching.rig.worker.tool_calls = [
            ('fused-memory', 'search', {'query': 'first'}), ('fused-memory', 'search', {'query': 'second'}),
            ('escalation', 'escalate_info', {'summary': 's'})]

        await central_tools.launch(central_tools.session(hosts=pool))

        first, second, third = dispatching.rig.worker.replies.values()
        assert not first.is_error
        assert 'no longer trusted' in _said(second)
        assert 'no longer trusted' in _said(third)
        assert [call['query'] for call in central_tools.memory.calls('search')] == ['first']
        assert central_tools.escalation.requests == []


async def test_an_interrupted_reviewer_leaves_an_unknown_cost_and_no_verdict(dispatching: DispatchScene) -> None:
    dispatching.rig.worker.sealed_as = {'outcome': Interrupted(reason='the watchdog stopped it')}

    with pytest.raises(AttemptInterrupted, match='the watchdog stopped it'):
        await dispatching.reviews.launch(dispatching.session())

    record = await dispatching.record()
    assert record.state is S.SETTLED
    assert dispatching.reviews.artifacts.read_verdict(ROLE) is None
    [row] = dispatching.reviews.rows()
    assert (row['attempt_request_id'], row['cost_known'], row['cost_usd']) == (str(record.ref.request_id), 0, 0.0)
    [told] = dispatching.told(EventType.agent_attempt_delivered)
    assert told['outcome'] == 'interrupted'
    assert 'the watchdog stopped it' in told['withheld']


class TestWhatTheLoopDecides:
    async def test_a_discarded_attempt_is_settled_so_the_next_can_be_placed(self, dispatching: DispatchScene) -> None:
        session = dispatching.session()
        first = await dispatching.reviews.launch(session)
        ref = (await dispatching.record()).ref

        await session.decided(first, False)

        assert (await dispatching.rig.ledger.attempt(ref)).state is S.SETTLED
        assert dispatching.reviews.rows() == []
        dispatching.reviews.artifacts.clear_verdict(ROLE)
        second = await dispatching.reviews.launch(session)
        assert second.remote_attempt is not None
        assert (await dispatching.record()).ref.generation == 2

    async def test_a_returned_attempt_is_settled_once_its_caller_charged_it(self, dispatching: DispatchScene) -> None:
        session = dispatching.session()
        result = await dispatching.reviews.launch(session)
        await session.decided(result, True)
        assert (await dispatching.record()).state is S.PUBLISHING
        for _ in range(2):
            await session.charged(result)
            assert (await dispatching.record()).state is S.SETTLED

    async def test_a_run_here_needs_no_settling(self, dispatching: DispatchScene) -> None:
        session = dispatching.session()
        await session.decided(dispatching.here.result, False)
        await session.charged(dispatching.here.result)
        assert not dispatching.rig.ledger.db_path.exists()

    async def test_what_cannot_be_settled_is_left_to_recovery(
        self, dispatching: DispatchScene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        session = dispatching.session()
        result = await dispatching.reviews.launch(session)
        dispatching.reviews.scene.corrupt_the_journal()
        assert result.remote_attempt is not None
        with caplog.at_level(logging.WARNING):
            await session.charged(result)
        assert result.remote_attempt.request_id in caplog.text


@pytest.mark.parametrize('ends', ['well', 'lost', 'refused'])
async def test_the_credential_is_told_to_nobody(
    dispatching: DispatchScene, caplog: pytest.LogCaptureFixture, ends: str,
) -> None:
    dispatching.rig.last_words = f'the agent had {CREDENTIAL}'
    if ends == 'lost':
        dispatching.rig.faults = {0: (FrameFault(Side.CONTROLLER, 'start', Fate.CUT_AFTER),)}
        dispatching.rig.worker.finishes.clear()
    dispatching.rig.refuses_preflight = ends == 'refused'
    said = ''
    with caplog.at_level(logging.DEBUG):
        try:
            await dispatching.reviews.launch(dispatching.session())
        except AttemptUnresolved as unresolved:
            said = f'{unresolved}{unresolved.__cause__}'
    for text in (said, caplog.text, repr(dispatching.events), (await dispatching.record()).model_dump_json()):
        assert CREDENTIAL not in text
