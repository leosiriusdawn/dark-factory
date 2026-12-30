"""Preparing an agent host and proving it ready before any secret exists (orchestrator/agent_bootstrap.py)."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
from collections.abc import Callable
from pathlib import Path

import pytest
from _agent_host_scene import (
    OTHER_HOST_KEY,
    AgentHostScene,
    build_agent_host_scene,
    executable,
    git,
)

from orchestrator.agent_bootstrap import AgentHostRefused
from orchestrator.agent_host_readiness import (
    MAX_OBSERVED_CHARS,
    AgentHostReport,
    Finding,
    Requirement,
)
from orchestrator.agent_protocol import protocol_identity

pytestmark = pytest.mark.medium


@pytest.fixture
def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AgentHostScene:
    return build_agent_host_scene(tmp_path, monkeypatch)


def _finding(report: AgentHostReport, requirement: Requirement) -> Finding:
    [finding] = [finding for finding in report.findings if finding.requirement == requirement]
    return finding


def _unmet(report: AgentHostReport) -> list[Requirement]:
    return [finding.requirement for finding in report.findings if not finding.met]


async def _refused(scene: AgentHostScene) -> AgentHostReport:
    with pytest.raises(AgentHostRefused) as excinfo:
        await scene.ensure()
    return excinfo.value.report


def _same_verdict(one: AgentHostReport, other: AgentHostReport) -> bool:
    return [(f.requirement, f.met) for f in one.findings] == [(f.requirement, f.met) for f in other.findings]


# ---------------------------------------------------------------------------
# a ready host
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_prepared_host_is_proven_on_the_deployed_commit(scene: AgentHostScene):
    proof = await scene.ensure()

    assert proof.report.ready, proof.report.render()
    assert proof.report.gate_built is True
    assert git(scene.gate_checkout, 'rev-parse', 'HEAD') == scene.deployed.sha
    assert git(scene.factory, 'rev-parse', 'HEAD') != scene.deployed.sha
    assert proof.worker.factory_sha == scene.deployed.sha
    assert proof.worker.machine_id == Path('/etc/machine-id').read_text().strip()
    assert proof.protocol == protocol_identity() == proof.report.host_protocol
    assert proof.gate_python == f'{scene.gate_checkout}/.venv/bin/python'

    again = await scene.check()
    assert again.ready
    assert again.gate_built is False


@pytest.mark.asyncio
async def test_a_disabled_grant_is_checked_like_any_other(scene: AgentHostScene):
    scene.grant_fields['enabled'] = False
    assert (await scene.check()).ready


# ---------------------------------------------------------------------------
# refused before any code is sent
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.security_invariant
@pytest.mark.parametrize(('fields', 'requirement'), [
    ({'host_key': OTHER_HOST_KEY}, Requirement.HOST_KEY),
    ({'machine_id': 'f' * 32}, Requirement.MACHINE),
    ({'principal': 'somebody-else'}, Requirement.PRINCIPAL),
])
async def test_an_untrusted_machine_or_login_receives_neither_code_nor_question(
    scene: AgentHostScene, fields: dict[str, str], requirement: Requirement,
):
    scene.host_fields.update(fields)

    report = await _refused(scene)

    assert not _finding(report, requirement).met
    assert 'not observed' not in _finding(report, requirement).observed
    assert _finding(report, Requirement.SANDBOX).observed.startswith('not observed')
    assert report.gate_built is None
    assert not scene.received_code()
    assert len(scene.ssh_calls()) == 1
    assert _same_verdict(await scene.check(), report)


@pytest.mark.asyncio
@pytest.mark.security_invariant
async def test_a_host_the_operator_does_not_trust_is_never_contacted(scene: AgentHostScene):
    scene.grant_fields.update(enabled=False, trust={'source': True})

    report = await _refused(scene)

    assert 'prompts' in _finding(report, Requirement.TRUST).observed
    assert _unmet(report) == list(Requirement)
    assert scene.ssh_calls() == []


@pytest.mark.asyncio
async def test_an_unreachable_host_is_refused_in_sshs_own_words(scene: AgentHostScene):
    (scene.root / 'unreachable').touch()

    report = await scene.check()

    assert 'No route to host' in _finding(report, Requirement.HOST_KEY).observed
    assert _unmet(report) == [requirement for requirement in Requirement if requirement != Requirement.TRUST]


# ---------------------------------------------------------------------------
# refused once the gate is there
# ---------------------------------------------------------------------------


def _other_commit(scene: AgentHostScene) -> None:
    (scene.host / 'gate-answers').write_text('0' * 40)


def _failing_build(scene: AgentHostScene) -> None:
    executable(scene.sysbin / 'uv', 'seq 1 20000 >&2; echo "the actual cause" >&2; exit 1')


def _other_cli(scene: AgentHostScene) -> None:
    executable(scene.sysbin / 'claude', 'echo "9.9.9 (Claude Code)"')


def _changed_hook(scene: AgentHostScene) -> None:
    (scene.home / '.claude/hooks/guard.sh').write_text('#!/bin/sh\nexit 1\n')


def _stored_login(scene: AgentHostScene) -> None:
    (scene.home / '.claude/.credentials.json').write_text('{}')


@pytest.mark.asyncio
@pytest.mark.parametrize(('fault', 'requirement', 'said'), [
    (_other_commit, Requirement.DEPLOYMENT, '0' * 40),
    (_failing_build, Requirement.DEPLOYMENT, 'the actual cause'),
    (lambda scene: scene.drift(protocol={'fingerprint': '0' * 64}), Requirement.PROTOCOL, '0' * 64),
    (lambda scene: scene.drift(facts={'surprise': 1}), Requirement.SANDBOX, 'surprise'),
    (_other_cli, Requirement.PROVIDER_CLI, '9.9.9'),
    (_changed_hook, Requirement.APPROVED_FILES, 'changed hooks/guard.sh'),
    (lambda scene: scene.drift(confines=False), Requirement.SANDBOX, 'escaped'),
    (lambda scene: scene.host_fields.update(min_free_disk_gib=10**9), Requirement.DISK, 'GiB free'),
    (lambda scene: (scene.sysbin / 'sometool').unlink(), Requirement.TOOLCHAIN, 'missing sometool'),
    (_stored_login, Requirement.STORED_LOGIN, '.credentials.json'),
    (lambda scene: shutil.rmtree(scene.host / 'project.git'), Requirement.PROJECT_REPOSITORY, 'git exited'),
], ids=lambda value: str(value) if isinstance(value, Requirement) else None)
async def test_a_mismatch_is_refused_by_name(
    scene: AgentHostScene, fault: Callable[[AgentHostScene], object], requirement: Requirement, said: str,
):
    fault(scene)

    report = await _refused(scene)

    finding = _finding(report, requirement)
    assert not finding.met
    assert said in finding.observed
    assert len(finding.observed) <= MAX_OBSERVED_CHARS
    assert _finding(report, Requirement.HOST_KEY).met
    assert _same_verdict(await scene.check(), report)


@pytest.mark.asyncio
async def test_a_gate_checkout_edited_since_it_was_built_is_refused(scene: AgentHostScene):
    assert (await scene.check()).ready
    (scene.gate_checkout / 'orchestrator/src/module.py').write_text('edited\n')

    report = await _refused(scene)

    assert _unmet(report) == [Requirement.DEPLOYMENT]
    assert 'modified' in _finding(report, Requirement.DEPLOYMENT).observed


@pytest.mark.asyncio
async def test_a_host_with_no_gate_source_is_refused_at_the_deployment(scene: AgentHostScene):
    shutil.rmtree(scene.gate_root)

    report = await _refused(scene)

    assert 'git push' in _finding(report, Requirement.DEPLOYMENT).observed
    assert _finding(report, Requirement.PROTOCOL).observed.startswith('not observed')


@pytest.mark.asyncio
@pytest.mark.parametrize(('fault', 'repair'), [
    (_other_commit, lambda scene: (scene.host / 'gate-answers').unlink()),
    (lambda scene: scene.drift(protocol={'fingerprint': '0' * 64}), lambda scene: scene.drift()),
    (_stored_login, lambda scene: (scene.home / '.claude/.credentials.json').unlink()),
    (lambda scene: scene.host_fields.update(host_key=OTHER_HOST_KEY), lambda scene: scene.host_fields.clear()),
], ids=['gate', 'protocol', 'login', 'host-key'])
async def test_a_repaired_host_qualifies_at_the_next_check(scene: AgentHostScene, fault, repair):
    fault(scene)
    await _refused(scene)

    repair(scene)

    assert (await scene.ensure()).report.ready


# ---------------------------------------------------------------------------
# what never leaves the workstation, and what never blocks it
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.security_invariant
async def test_no_credential_of_the_workstation_reaches_the_host(
    scene: AgentHostScene, monkeypatch: pytest.MonkeyPatch,
):
    secrets = {'CLAUDE_CODE_OAUTH_TOKEN': 'sentinel-oauth', 'ANTHROPIC_API_KEY': 'sentinel-key'}
    for name, value in secrets.items():
        monkeypatch.setenv(name, value)
        scene.environ[name] = value

    proof = await scene.ensure()

    seen = [
        (scene.root / 'ssh.log').read_bytes(), json.dumps(proof.report.to_dict()).encode(),
        repr(proof).encode(), proof.report.render().encode(),
        *(path.read_bytes() for path in scene.host.rglob('*') if path.is_file()),
    ]
    assert (scene.host / 'environment.log').exists()
    for value in secrets.values():
        assert not any(value.encode() in text for text in seen)


@pytest.mark.asyncio
async def test_the_event_loop_runs_on_while_the_workstations_cli_is_slow(scene: AgentHostScene):
    fifo, asked = scene.root / 'release', scene.root / 'asked'
    os.mkfifo(fifo)
    executable(Path(scene.environ['CLAUDE_BINARY']), f'touch "{asked}"; read -r version < "{fifo}"; echo "$version"')
    checking = asyncio.create_task(scene.check())
    while not asked.exists():
        assert not checking.done(), 'the check never asked the CLI'
        await asyncio.sleep(0.01)

    for _ in range(20):
        await asyncio.sleep(0)
    assert not checking.done()
    await asyncio.to_thread(fifo.write_text, '2.1.302\n')

    assert (await checking).ready
