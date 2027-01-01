"""What an operator sees of the agent hosts and the attempts on them (remote-agent-workers-prd.md §7, task 15641)."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import pytest
from _agent_attempt_fakes import (
    APPLIED,
    EFFECT,
    ESCALATED,
    NOW,
    POLICY,
    PROJECT,
    TASK,
    attempt_spec,
    record_in,
    trial_receipt,
)
from _agent_roster_fakes import ROLE, host_entry, roster

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    FenceReason,
    HoldReason,
    Owner,
)
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_host_status import (
    AgentHostStatus,
    AttemptStatus,
    HostStatus,
    agent_host_status,
)
from orchestrator.agent_hosts import AgentHosts
from orchestrator.agent_ledger import LedgerSnapshot, UnreadableAttempt
from orchestrator.agent_pool import NotPlacedReason
from orchestrator.agent_trial_receipt import TrialReceipt

pytestmark = pytest.mark.medium

S = AttemptState


def _status(
    hosts: AgentHosts, *attempts: AttemptRecord, health: tuple[HostHealth, ...] = (),
    unreadable: tuple[UnreadableAttempt, ...] = (), qualified: bool = True, refusal: str | None = None,
    secs: float = 1.0, trials: tuple[TrialReceipt, ...] = (),
) -> AgentHostStatus:
    latest = max((record.updated_at for record in attempts), default=NOW)
    return agent_host_status(
        hosts, LedgerSnapshot(
            taken_at=latest + timedelta(seconds=secs), attempts=attempts, unreadable=unreadable, hosts=health,
            trials=trials),
        project_id=PROJECT, is_qualified=lambda target, role: qualified, roster_refusal=refusal)


def _host(status: AgentHostStatus, name: str = 'laptop') -> HostStatus:
    return next(host for host in status.hosts if host.name == name)


def _attempt(status: AgentHostStatus) -> AttemptStatus:
    [attempt] = status.attempts
    return attempt


class TestAHost:
    def test_that_may_take_a_review(self) -> None:
        host = _host(_status(roster(laptop=host_entry('laptop', slots=2))))
        assert (host.enabled, host.draining, host.revoked) == (True, False, False)
        assert (host.slots_held, host.slots) == (0, 2)
        assert host.refusals == {ROLE: None}

    @pytest.mark.parametrize(('grant', 'qualified', 'reason'), [
        ({'enabled': False}, True, NotPlacedReason.DISABLED),
        ({}, False, NotPlacedReason.UNQUALIFIED),
    ])
    def test_that_may_not_says_why(self, grant: dict[str, Any], qualified: bool, reason: NotPlacedReason) -> None:
        status = _status(roster(laptop=host_entry('laptop', **grant)), qualified=qualified)
        refusal = _host(status).refusals[ROLE]
        assert refusal is not None
        assert refusal.reason is reason
        assert refusal.detail in status.render()

    @pytest.mark.parametrize('qualified', [True, False])
    def test_that_had_a_trial_shows_what_it_proved_and_whether_it_still_does(self, qualified: bool) -> None:
        machine = {'machine_id': f'{1:032x}', 'principal': 'df-agent'}
        receipt = trial_receipt(**machine)
        elsewhere = (trial_receipt(**{**machine, 'project_id': 'reify'}), trial_receipt(machine_id='f' * 32))
        status = _status(
            roster(laptop=host_entry('laptop')), qualified=qualified, trials=(receipt, *elsewhere))

        [trial] = _host(status).trials
        assert (trial.profile, trial.qualified_at, trial.request_id, trial.cost_usd, trial.holds) == (
            'reviewer', NOW, str(receipt.request_id), 0.31, qualified)
        [document] = json.loads(json.dumps(status.to_dict()))['hosts'][0]['trials']
        assert document == {
            'profile': 'reviewer', 'qualified_at': NOW.isoformat(), 'request_id': str(receipt.request_id),
            'cost_usd': 0.31, 'holds': qualified}
        [line] = [line for line in status.render().splitlines() if str(receipt.request_id) in line]
        for fact in ('reviewer', NOW.isoformat(), '0.31'):
            assert fact in line
        assert ('no longer holds' in line) is not qualified

    def test_that_drains_or_is_revoked(self) -> None:
        running = record_in(S.RUNNING)
        draining = _host(_status(roster(laptop=host_entry('laptop', enabled=False)), running))
        assert (draining.draining, draining.revoked, draining.slots_held) == (True, False, 1)
        revoked = _host(_status(roster(laptop=host_entry('laptop', enabled=False, trust={})), running))
        assert revoked.revoked

    def test_that_is_benched(self) -> None:
        health = HostHealth(host='laptop', failures=3, last_failure='no route', observed_at=NOW, benched_at=NOW)
        status = _status(roster(laptop=host_entry('laptop')), health=(health,))
        host = _host(status)
        assert (host.benched_at, host.last_failure, host.observed_at) == (NOW, 'no route', NOW)
        refusal = host.refusals[ROLE]
        assert refusal is not None
        assert refusal.reason is NotPlacedReason.UNHEALTHY
        assert 'no route' in status.render()

    def test_that_the_roster_no_longer_names_is_listed_while_it_has_an_attempt(self) -> None:
        host = _host(_status(roster(), record_in(S.RUNNING)))
        assert (host.enabled, host.draining, host.slots, host.slots_held) == (False, True, None, 1)
        assert _status(roster()).hosts == ()


class TestAnAttempt:
    def test_that_its_workflow_has(self) -> None:
        record = record_in(S.RUNNING)
        attempt = _attempt(_status(roster(), record))
        assert (attempt.task_id, attempt.role, attempt.host, attempt.session_id) == (
            TASK, 'implementer', 'laptop', 'the-session')
        assert (attempt.request_id, attempt.generation) == (str(record.ref.request_id), 1)
        assert (attempt.state, attempt.owner, attempt.fenced) == (S.RUNNING, Owner.WORKFLOW, True)
        assert (attempt.deadline, attempt.overdue) == (record.deadline, False)
        assert attempt.may_hold_only_copy
        assert _attempt(_status(roster(), record, secs=1e5)).overdue
        assert 'owned by its workflow' in _status(roster(), record).render()

    def test_that_an_operator_has(self) -> None:
        record = record_in(S.HELD, journey='held, escalated, then abandoned')
        record = record.after(
            ESCALATED, by=Owner.RECOVERY, at=record.updated_at, policy=POLICY)
        status = _status(roster(), record)
        attempt = _attempt(status)
        assert (attempt.owner, attempt.fence_reason, attempt.hold_reason) == (
            Owner.OPERATOR, FenceReason.CHANNEL_LOST, HoldReason.WORKER_UNREACHABLE)
        assert (attempt.escalation_id, attempt.next_action) == (
            'esc-15638-1', 'probe again when the host is up')
        for fact in ('esc-15638-1', 'worker_unreachable', 'probe again when the host is up', str(record.ref.request_id)):
            assert fact in status.render()

    def test_that_has_ended_holds_nothing(self) -> None:
        attempt = _attempt(_status(roster(), record_in(S.SETTLED)))
        assert (attempt.fenced, attempt.overdue, attempt.may_hold_only_copy) == (False, False, False)

    def test_that_has_an_open_call_and_an_answer(self) -> None:
        journey = 'lost with an effect in flight, then recovered'
        attempt = _attempt(_status(roster(), record_in(S.SEALED, journey=journey)))
        assert attempt.open_calls == ('call-1 (fused-memory add_memory)',)
        assert attempt.last_answer is not None
        assert 'running' in attempt.last_answer

    def test_that_nobody_can_read_is_fenced(self) -> None:
        lost = UnreadableAttempt(
            request_id='r-1', generation=3, project_id=PROJECT, task_id='9', detail='worker: field required')
        status = _status(roster(), unreadable=(lost,))
        attempt = _attempt(status)
        assert (attempt.task_id, attempt.request_id, attempt.fenced, attempt.state) == ('9', 'r-1', True, None)
        assert attempt.error == 'worker: field required'
        assert 'worker: field required' in status.render()


def test_the_document_says_the_same_and_no_secret_or_path_is_in_either() -> None:
    record = record_in(S.RUNNING).after(EFFECT, by=Owner.WORKFLOW, at=NOW, policy=POLICY)
    record = record.after(
        APPLIED.model_copy(update={'response': {'id': 'the-response'}}), by=Owner.WORKFLOW, at=NOW, policy=POLICY)
    status = _status(roster(laptop=host_entry('laptop')), record, refusal='/etc/agent-hosts.yaml: duplicate key')

    document = json.loads(json.dumps(status.to_dict()))

    assert document['roster_refusal'] == '/etc/agent-hosts.yaml: duplicate key'
    assert document['hosts'][0]['roles'] == {ROLE: {'reason': 'busy', 'detail': 'laptop: 1 of 1 slots are taken'}}
    assert document['attempts'][0]['state'] == 'running'
    for text in (json.dumps(document), status.render()):
        for hidden in ('/srv/', 'ssh-ed25519', 'host-key', 'the-response'):
            assert hidden not in text


def test_nothing_at_all_says_so() -> None:
    assert 'no agent hosts' in _status(roster()).render()


def test_another_projects_attempt_is_not_shown() -> None:
    other = AttemptRecord.reserved(
        attempt_spec(project='reify'), record_in(S.RESERVED).host, at=NOW, policy=POLICY)
    assert _status(roster(), other).attempts == ()
