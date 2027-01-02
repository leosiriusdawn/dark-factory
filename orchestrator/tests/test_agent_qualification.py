"""Whether what a trial proved about a host still holds (plans/remote-agent-workers-prd.md §2, task 15642)."""

from __future__ import annotations

import logging
import shutil
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any, NoReturn

import pytest
from _agent_attempt_fakes import PROJECT
from _agent_roster_fakes import ROLE, roster
from _agent_worker_peer import RELAYING_REVIEWER
from _agent_workstation_fake import FakeWorkstation
from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.agent_protocol import InputKind, OutputKind
from orchestrator.agent_qualification import (
    RuntimeUnreadable,
    policy_of,
    qualified_by,
    workstation_runtime,
)
from orchestrator.agent_tool_policies import ArgumentRule, Consequence, ToolsNotRelayed
from orchestrator.agent_trial_receipt import TrialReceipt
from orchestrator.agent_worker_profiles import WorkerProfile, profile_named
from orchestrator.agents.roles import AgentRole

pytestmark = pytest.mark.medium


@pytest.fixture
def workstation(tmp_path: Path) -> FakeWorkstation:
    return FakeWorkstation(tmp_path)


def _target(workstation: FakeWorkstation, name: str = 'box', **fields: Any) -> AgentHostTarget:
    return roster(**{name: workstation.host(name, **fields)}).target(name, PROJECT)


def _holds(workstation: FakeWorkstation, receipt: TrialReceipt, target: AgentHostTarget) -> bool:
    return qualified_by([receipt], environ=workstation.environ)(target, ROLE)


class TestAReceipt:
    def test_qualifies_the_host_it_was_made_on(self, workstation: FakeWorkstation) -> None:
        target = _target(workstation)
        assert _holds(workstation, workstation.receipt(target), target)

    def test_follows_the_machine_through_a_renaming(self, workstation: FakeWorkstation) -> None:
        receipt = workstation.receipt(_target(workstation))
        assert _holds(workstation, receipt, _target(workstation, 'laptop'))

    @pytest.mark.parametrize('another', [
        {'project_id': 'reify'}, {'machine_id': 'f' * 32}, {'principal': 'someone'}, {'profile': 'implementer'},
    ], ids=lambda another: next(iter(another)))
    def test_of_something_else_proves_nothing(self, workstation: FakeWorkstation, another: dict[str, str]) -> None:
        target = _target(workstation)
        assert not _holds(workstation, workstation.receipt(target, **another), target)

    def test_ends_with_the_protocol_it_was_made_under(self, workstation: FakeWorkstation) -> None:
        target = _target(workstation)
        receipt = workstation.receipt(target)
        protocol = receipt.runtime.protocol.model_copy(update={'fingerprint': '0' * 64})
        other = receipt.model_copy(update={'runtime': receipt.runtime.model_copy(update={'protocol': protocol})})
        assert not _holds(workstation, other, target)

    def test_ends_with_the_policy_of_its_profile(self, workstation: FakeWorkstation) -> None:
        target = _target(workstation)
        assert not _holds(workstation, workstation.receipt(target, profile_policy='0' * 64), target)

    @pytest.mark.parametrize('change', [
        lambda w: w.install_cli('2.1.301'),
        lambda w: w.install_cli(''),
        lambda w: (w.approved_files / 'CLAUDE.md').write_text('Be quick.\n'),
        lambda w: (w.approved_files / 'settings.json').write_text('{}'),
        lambda w: shutil.rmtree(w.approved_files),
    ], ids=['another CLI', 'a CLI without a version', 'a changed file', 'a new file', 'no approved files'])
    def test_ends_when_this_workstation_changes(
        self, workstation: FakeWorkstation, change: Callable[[FakeWorkstation], object],
    ) -> None:
        target = _target(workstation)
        receipt = workstation.receipt(target)
        change(workstation)
        assert not _holds(workstation, receipt, target)


class TestThePolicyOfAProfile:
    _PROFILE = profile_named('reviewer')

    @pytest.mark.parametrize('changed', [
        lambda p: replace(p, role=replace(p.role, allowed_tools=[*p.role.allowed_tools, 'WebFetch'])),
        lambda p: replace(p, role=replace(p.role, disallowed_tools=[*p.role.disallowed_tools, 'Bash(ssh:*)'])),
        lambda p: replace(p, role=replace(p.role, mcp_families=p.role.mcp_families | {'plan_tools'},
                                          allowed_tools=[*p.role.allowed_tools, 'mcp__plan-tools__create_plan'])),
        lambda p: replace(p, inputs=p.inputs - {InputKind.ITERATIONS}),
        lambda p: replace(p, outputs=p.outputs - {OutputKind.PYTEST_RECORD}),
    ], ids=['granted tools', 'denied tools', 'servers', 'inputs', 'outputs'])
    def test_is_another_one_when_it_may_do_something_else(
        self, changed: Callable[[WorkerProfile], WorkerProfile],
    ) -> None:
        assert policy_of(changed(self._PROFILE)) != policy_of(self._PROFILE)

    def test_is_another_one_when_its_central_tools_take_something_else(self, monkeypatch: pytest.MonkeyPatch) -> None:
        before = policy_of(RELAYING_REVIEWER)
        relayed = {server: dict(policies) for server, policies in RELAYING_REVIEWER.relayed.items()}
        search = relayed[McpServer.FUSED_MEMORY]['search']
        digests = set()
        for changed in (
            replace(search, arguments={**search.arguments, 'limit': ArgumentRule.NEVER}),
            replace(search, consequence=Consequence.ONCE),
            replace(search, metadata={'spawned_from': ArgumentRule.OWN_TASK}),
        ):
            relayed[McpServer.FUSED_MEMORY]['search'] = changed
            monkeypatch.setattr('orchestrator.agent_worker_profiles.relayed_tools', lambda role: relayed)
            digests.add(policy_of(RELAYING_REVIEWER))
        assert len({before, *digests}) == 4

    def test_outlives_another_prompt_and_another_order(self) -> None:
        role = self._PROFILE.role
        reworded = replace(role, system_prompt='Look closely.', allowed_tools=role.allowed_tools[::-1])
        assert policy_of(replace(self._PROFILE, role=reworded)) == policy_of(self._PROFILE)


def test_no_role_that_no_worker_runs_is_qualified(workstation: FakeWorkstation) -> None:
    target = _target(workstation)
    assert not qualified_by([workstation.receipt(target)], environ=workstation.environ)(target, 'implementer')


def test_a_role_with_a_tool_that_has_no_policy_is_not_qualified(
    workstation: FakeWorkstation, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    target = _target(workstation)
    receipt = workstation.receipt(target)

    def not_relayed(role: AgentRole) -> NoReturn:
        raise ToolsNotRelayed(f'role {role.name} sees a-new-tool')

    monkeypatch.setattr('orchestrator.agent_worker_profiles.relayed_tools', not_relayed)
    assert not _holds(workstation, receipt, target)
    assert 'a-new-tool' in caplog.text


@pytest.mark.parametrize('version', ['2.1.300', ''])
def test_the_cli_is_asked_once_however_many_hosts_are_judged(workstation: FakeWorkstation, version: str) -> None:
    targets = [_target(workstation, name, number=number) for number, name in enumerate('abc', start=1)]
    receipts = [workstation.receipt(target) for target in targets]
    workstation.install_cli(version)
    asked = workstation.version_reads
    is_qualified = qualified_by(receipts, environ=workstation.environ)
    assert [is_qualified(target, ROLE) for target in targets] == [bool(version)] * 3
    assert workstation.version_reads == asked + 1


class TestAnUnreadableRuntime:
    def test_names_the_cli_that_printed_nothing(self, workstation: FakeWorkstation) -> None:
        workstation.install_cli('')
        with pytest.raises(RuntimeUnreadable, match='no version'):
            workstation_runtime(workstation.approved_files, workstation.environ)

    def test_names_the_directory_and_is_told_when_it_ends_a_qualification(
        self, workstation: FakeWorkstation, caplog: pytest.LogCaptureFixture,
    ) -> None:
        target = _target(workstation)
        receipt = workstation.receipt(target)
        shutil.rmtree(workstation.approved_files)
        with pytest.raises(RuntimeUnreadable, match=str(workstation.approved_files)):
            workstation_runtime(workstation.approved_files, workstation.environ)
        with caplog.at_level(logging.WARNING):
            assert not _holds(workstation, receipt, target)
        assert str(workstation.approved_files) in caplog.text
