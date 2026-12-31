"""What a supervisor may say of one attempt, whatever it finds when its turn comes (plans/remote-agent-workers-prd.md §4).

No CLI runs here: each attempt ends before one would be spawned, so the host's
processes are a stand-in and this process adopts nothing. Real processes are
``test_agent_worker_process.py``'s.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from _agent_worker_peer import WorkerHost, worker_host

from orchestrator.agent_cgroups import worker_placement
from orchestrator.agent_protocol import Interrupted, Phase, TransportPolicy
from orchestrator.agent_supervision import AttemptSupervisor, HostProcesses
from orchestrator.agent_worker_profiles import profile_for
from orchestrator.agent_worker_store import StoredAttempt, WorkerStore, WrongPhase
from orchestrator.agent_workspace import AgentWorkspace

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

host = worker_host

_CREDENTIAL = 'sk-ant-oat01-the-selected-credential'


async def _ready(host: WorkerHost) -> tuple[StoredAttempt, AgentWorkspace]:
    """An attempt that waits for its start, and its checkout."""
    spec = host.checkouts.spec()
    attempt = WorkerStore(host.root / 'spool').admit(spec)
    workspace = AgentWorkspace(attempt.workspace_dir, host.checkouts.worker, spec, profile_for(spec))
    await workspace.create({})
    attempt.advance(Phase.READY)
    return attempt, workspace


def _supervisor(attempt: StoredAttempt, workspace: AgentWorkspace) -> AttemptSupervisor:
    return AttemptSupervisor(
        attempt, workspace, policy=TransportPolicy(), boot_id='boot-1',
        placement=worker_placement('', task_id=workspace.spec.identity.task_id, role=workspace.profile.role.name),
        processes=HostProcesses(adopt=lambda: None, end_adopted=lambda: ()),
    )


async def _nothing_starts() -> None:
    raise AssertionError('the attempt was started again')


def _cancelled(attempt: StoredAttempt, workspace: AgentWorkspace) -> None:
    attempt.request_cancel('the operator revoked the grant')


def _edited(attempt: StoredAttempt, workspace: AgentWorkspace) -> None:
    (workspace.worktree / 'lib.py').write_text('changed by the agent\n')


@pytest.mark.parametrize('since', [_cancelled, _edited])
async def test_an_attempt_whose_supervisor_died_is_not_called_never_launched(
    host: WorkerHost, since: Callable[[StoredAttempt, AgentWorkspace], None],
) -> None:
    """Its turn came after another worker had started it: each reason not to launch is too late to say so."""
    attempt, workspace = await _ready(host)
    attempt.advance(Phase.STARTING)
    attempt.advance(Phase.RUNNING)
    since(attempt, workspace)

    with pytest.raises(WrongPhase):
        await _supervisor(attempt, workspace).run(_CREDENTIAL, on_started=_nothing_starts)

    assert attempt.record().phase is Phase.RUNNING


async def test_what_it_logs_of_a_failed_launch_holds_no_credential(
    host: WorkerHost, caplog: pytest.LogCaptureFixture,
) -> None:
    """Over ssh, a worker's log is read by its controller."""
    async def fails() -> None:
        raise RuntimeError(f'no launch with {_CREDENTIAL}')

    attempt, workspace = await _ready(host)
    await _supervisor(attempt, workspace).run(_CREDENTIAL, on_started=fails)

    outcome = attempt.manifest().outcome
    assert isinstance(outcome, Interrupted)
    assert 'redacted:CLAUDE_CODE_OAUTH_TOKEN' in outcome.reason
    assert outcome.reason in caplog.text
    assert _CREDENTIAL not in caplog.text
