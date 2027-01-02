"""How a docs-lane request lands: down the code pipeline when it is busy (task 14035), else inline (task 10996).

``docs_landing.docs_route`` is the busy/idle rule. The inline landing,
``docs_landing.land_docs_request``, verified alone on the main tip and landed
through its own CAS, is driven through a recording ``DocsLandingPorts``
whose merge is a real merge worktree on a seeded repo, so the gate decision reads
real git. The last classes drive the same landing through a real running lane with
two verify hosts, submitting through the intake chokepoint.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import (
    FakeRemoteRunner,
    FakeVerifier,
    VerifyScript,
    delegates_to,
    healthy_verify_clock,
    passes,
)
from _merge_worker_drive import HEAVY_BARRIER_TEST_TIMEOUT
from _narrow_gate_fixtures import (
    REGISTERED_MODULE,
    SOURCE,
    NarrowGateRecorder,
    scene_config_with_registry,
)
from _narrow_remote_host import RUNNABLE_MODULE, NarrowRemoteHost
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from _recording_event_store import _RecordingEventStore
from _reverify_gate_fixtures import GIT_CONFIG, git, merge_request
from _verify_cache_fixtures import put_pytest_on_path

from orchestrator.config import GitConfig, MergeDeepConfig, OrchestratorConfig, VerifyHostPolicy
from orchestrator.event_store import EventType
from orchestrator.git_ops import AdvanceOutcome, GitOps
from orchestrator.merge_lane import MergeLane, MergeOutcome, intake
from orchestrator.merge_lane.docs_landing import (
    DocsAbandoned,
    DocsHeld,
    DocsMerge,
    DocsReturned,
    DocsRoute,
    DocsSettled,
    docs_route,
    land_docs_request,
)
from orchestrator.merge_lane.inline_host import INLINE_HOST_POLL_SECS
from orchestrator.merge_lane.pipeline_items import Decided
from orchestrator.merge_lane.reverify_gate_decision import DecidedGate
from orchestrator.merge_lane.types import MergeLaneName, MergeRequest
from orchestrator.narrow_gate_class import MergeGateResolution, MissReason
from orchestrator.narrow_gate_config import NarrowMergeGateConfig
from orchestrator.verify_runner import HostLease, RunnerUnavailable, VerifyRunner

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

TASK_ID = 'docs-10996'
_SEED = RepoSeed(
    files=(('README.md', '# Test\n'), ('docs/a.md', 'a\n'), *REGISTERED_MODULE.items()),
    message='Initial commit',
)
_DOCS_PATHS = ['docs/**', '*.md']
_DOCS_CHANGE = {'docs/a.md': 'reworded\n'}
_LEASE = HostLease(name='local', runner=object(), is_local=True)
_REMOTE_LEASE = HostLease(name='remote-docs', runner=object(), is_local=False)

Advance = Callable[[DocsMerge, str], Awaitable[AdvanceOutcome]]


def _commit(root: Path, files: dict[str, str], message: str) -> str:
    for rel, text in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    git(root, 'add', '--', *files)
    git(root, 'commit', '-m', message)
    return git(root, 'rev-parse', 'HEAD')


def _advanced(merge: DocsMerge, _expected_main: str) -> Awaitable[AdvanceOutcome]:
    async def answer() -> AdvanceOutcome:
        return AdvanceOutcome('advanced', advanced_sha=merge.merge_sha)
    return answer()


@dataclasses.dataclass
class _Ports:
    """A recording ``DocsLandingPorts``: a real merge on *repo*, every other port scripted."""

    repo: Path
    git_ops: GitOps
    branch_change: dict[str, str] = dataclasses.field(default_factory=lambda: dict(_DOCS_CHANGE))
    verdicts: list[MergeOutcome | BaseException | None] = dataclasses.field(default_factory=list)
    leased: HostLease = _LEASE
    advances: list[Advance] = dataclasses.field(default_factory=list)
    decided: Decided | None = None
    abandon: bool = False
    stall_verify: bool = False
    stall_fall_back: bool = False
    halt_after: str | None = None
    halt_after_nth: int = 1
    calls: list[tuple[Any, ...]] = dataclasses.field(default_factory=list)
    merges: list[DocsMerge] = dataclasses.field(default_factory=list)
    spent: list[int] = dataclasses.field(default_factory=list)

    def names(self) -> list[str]:
        return [call[0] for call in self.calls]

    async def lease_host(self) -> HostLease:
        self.calls.append(('lease_host',))
        return self.leased

    async def fall_back_to_local(self, lease: HostLease, exc: RunnerUnavailable) -> HostLease:
        self.calls.append(('fall_back_to_local', lease, exc))
        if self.stall_fall_back:
            await asyncio.Event().wait()
        return _LEASE

    async def release_host(self, lease: HostLease) -> None:
        self.calls.append(('release_host', lease))

    async def main_sha(self) -> str:
        sha = git(self.repo, 'rev-parse', 'main')
        self.calls.append(('main_sha', sha))
        return sha

    async def merge_onto(self, req: MergeRequest, main_sha: str) -> DocsMerge | Decided:
        self.calls.append(('merge_onto', main_sha))
        if self.decided is not None:
            return self.decided
        branch_wt = (await self.git_ops.create_worktree(req.task_id)).path
        _commit(branch_wt, self.branch_change, 'branch change')
        merged = await self.git_ops.merge_to_main(branch_wt, req.task_id)
        assert merged.success and merged.merge_worktree is not None, merged
        merge = DocsMerge(
            merge_wt=merged.merge_worktree, merge_sha=git(merged.merge_worktree, 'rev-parse', 'HEAD'),
            base_sha=main_sha,
        )
        self.merges.append(merge)
        return merge

    async def verify(
        self, req: MergeRequest, merge: DocsMerge, lease: HostLease, gate: DecidedGate,
    ) -> MergeOutcome | None:
        self.calls.append(('verify', merge.merge_sha, gate, lease))
        if self.stall_verify:
            await asyncio.Event().wait()
        verdict = self.verdicts.pop(0) if self.verdicts else None
        if isinstance(verdict, BaseException):
            raise verdict
        return verdict

    async def advance(self, req: MergeRequest, merge: DocsMerge, expected_main: str) -> AdvanceOutcome:
        self.calls.append(('advance', merge.merge_sha, expected_main))
        step = self.advances.pop(0) if self.advances else _advanced
        return await step(merge, expected_main)

    async def settle(self, req: MergeRequest, merge: DocsMerge, advance: AdvanceOutcome) -> MergeOutcome:
        self.calls.append(('settle', merge.merge_sha, advance.result))
        return MergeOutcome('done', merge_sha=advance.advanced_sha)

    async def discard(self, merge: DocsMerge) -> None:
        self.calls.append(('discard', merge.merge_sha))
        if merge.merge_wt.exists():
            await self.git_ops.cleanup_merge_worktree(merge.merge_wt)

    def abandoned(self, req: MergeRequest) -> bool:
        return self.abandon

    def retry_spent(self, req: MergeRequest, total: int) -> None:
        self.spent.append(total)

    def halted(self) -> bool:
        return self.halt_after is not None and self.names().count(self.halt_after) >= self.halt_after_nth

    def rebase_after_main_moves(self, drift: dict[str, str]) -> Advance:
        """An advance that finds main moved by *drift* and parks the merge rebased onto it."""
        async def rebased(merge: DocsMerge, expected_main: str) -> AdvanceOutcome:
            moved = _commit(self.repo, drift, 'main moves')
            git(merge.merge_wt, 'rebase', moved)
            return AdvanceOutcome(
                'rebased_pending_reverify', advanced_sha=git(merge.merge_wt, 'rev-parse', 'HEAD'),
                rebased_from=expected_main, rebased_onto=moved,
            )
        return rebased

    def rebase_gaining(self, drift: dict[str, str], extra: dict[str, str]) -> Advance:
        """An advance that rebases the merge onto main moved by *drift*, whose rebased tree also gains *extra*."""
        async def rebased(merge: DocsMerge, expected_main: str) -> AdvanceOutcome:
            moved = _commit(self.repo, drift, 'main moves')
            git(merge.merge_wt, 'rebase', moved)
            return AdvanceOutcome(
                'rebased_pending_reverify', advanced_sha=_commit(merge.merge_wt, extra, 'rebase gains'),
                rebased_from=expected_main, rebased_onto=moved,
            )
        return rebased

    def lost_cas(self) -> Advance:
        async def lost(_merge: DocsMerge, _expected_main: str) -> AdvanceOutcome:
            return AdvanceOutcome('cas_failed')
        return lost


@dataclasses.dataclass
class _Scene:
    tmp_path: Path
    repo: Path
    git_ops: GitOps

    def config(self, *, enabled: bool = True, **fields: Any) -> OrchestratorConfig:
        gate = NarrowMergeGateConfig(enabled=enabled, reverify_docs_delta=True, docs_paths=_DOCS_PATHS)
        config = scene_config_with_registry(
            self.tmp_path / 'dark-factory-orchestrator.yaml', self.repo, GIT_CONFIG, narrow_merge_gate=gate,
            **fields,
        )
        assert config.narrow_merge_gate == gate
        assert all(getattr(config, key) == value for key, value in fields.items())
        return config

    def request(self, *, enabled: bool = True) -> MergeRequest:
        return merge_request(self.config(enabled=enabled), TASK_ID, self.repo)

    def ports(self, **fields: Any) -> _Ports:
        return _Ports(repo=self.repo, git_ops=self.git_ops, **fields)


@pytest.fixture
def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    repo = seed_repo(tmp_path / 'repo', _SEED)
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
    return _Scene(tmp_path=tmp_path, repo=repo, git_ops=GitOps(GIT_CONFIG, repo))


def _verified_gates(ports: _Ports) -> list[DecidedGate]:
    return [call[2] for call in ports.calls if call[0] == 'verify']


class TestADocsOnlyRequestLandsOnTheMainTip:

    async def test_it_is_verified_with_the_docs_gate_and_advanced_once(self, scene: _Scene) -> None:
        ports = scene.ports()
        main = git(scene.repo, 'rev-parse', 'main')

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        [merge] = ports.merges
        assert result == DocsSettled(MergeOutcome('done', merge_sha=merge.merge_sha))
        assert ports.names() == [
            'lease_host', 'main_sha', 'merge_onto', 'verify', 'advance', 'settle', 'release_host',
        ]
        assert ports.calls[2] == ('merge_onto', main)
        [gate] = _verified_gates(ports)
        assert gate.decision.resolution is MergeGateResolution.DOCS
        assert (gate.base_sha, gate.decided_by) == (main, 'docs_lane')
        assert ports.calls[4] == ('advance', merge.merge_sha, main)
        assert ports.calls[-1] == ('release_host', _LEASE)

    async def test_a_merge_the_queue_decides_settles_as_decided_with_no_verify(self, scene: _Scene) -> None:
        ports = scene.ports(decided=Decided(MergeOutcome('already_merged')))

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert result == DocsSettled(MergeOutcome('already_merged'))
        assert ports.names() == ['lease_host', 'main_sha', 'merge_onto', 'release_host']

    async def test_a_red_docs_verify_settles_red_with_no_advance(self, scene: _Scene) -> None:
        red = MergeOutcome('blocked', reason='docs checks failed')
        ports = scene.ports(verdicts=[red])

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert result == DocsSettled(red)
        assert 'advance' not in ports.names()
        assert ports.names()[-1] == 'release_host'


class TestItFailsClosedToTheNormalLane:

    async def test_a_merge_whose_real_delta_carries_code_is_returned(self, scene: _Scene) -> None:
        ports = scene.ports(branch_change={**_DOCS_CHANGE, SOURCE: '"""Module."""\nx = 2\n'})

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert isinstance(result, DocsReturned)
        assert result.miss.reason in {MissReason.NOT_ALLOWLISTED, MissReason.CODE_CHANGED}
        assert {'verify', 'advance'}.isdisjoint(ports.names())
        assert 'discard' in ports.names() and ports.names()[-1] == 'release_host'
        assert not ports.merges[0].merge_wt.exists()

    async def test_a_comments_only_merge_is_returned(self, scene: _Scene) -> None:
        ports = scene.ports(branch_change={SOURCE: '"""Module."""\nx = 1  # why\n'})

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert isinstance(result, DocsReturned)
        assert (result.miss.reason, result.miss.path) == (MissReason.NOT_ALLOWLISTED, SOURCE)
        assert 'verify' not in ports.names()

    async def test_a_gate_switched_off_since_intake_returns_it_as_disabled(self, scene: _Scene) -> None:
        ports = scene.ports()

        result = await land_docs_request(ports, scene.request(enabled=False), max_cas_retries=3)

        assert isinstance(result, DocsReturned) and result.miss.reason is MissReason.DISABLED
        assert {'verify', 'advance'}.isdisjoint(ports.names())


class TestItsOwnCasLoop:

    async def test_a_main_moved_by_docs_re_decides_and_re_verifies_the_rebased_tree(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.rebase_after_main_moves({'docs/n.md': 'n\n'})]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        [merge] = ports.merges
        first, second = [call for call in ports.calls if call[0] == 'advance']
        rebased_sha, rebased_onto = second[1], second[2]
        assert rebased_sha != merge.merge_sha and rebased_onto == git(scene.repo, 'rev-parse', 'main')
        verified = [call[1] for call in ports.calls if call[0] == 'verify']
        assert verified == [merge.merge_sha, rebased_sha]
        assert all(gate.decision.resolution is MergeGateResolution.DOCS for gate in _verified_gates(ports))
        assert result == DocsSettled(MergeOutcome('done', merge_sha=rebased_sha))
        assert first == ('advance', merge.merge_sha, merge.base_sha)
        assert _verified_gates(ports)[1].base_sha == rebased_onto

    async def test_a_main_moved_by_code_re_decides_against_the_new_tip_and_lands(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.rebase_after_main_moves({'pkg/src/pkg/other.py': 'y = 1\n'})]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        [merge] = ports.merges
        rebased_onto = git(scene.repo, 'rev-parse', 'main')
        first, second = [call for call in ports.calls if call[0] == 'advance']
        rebased_sha = second[1]
        assert result == DocsSettled(MergeOutcome('done', merge_sha=rebased_sha))
        assert [call[1] for call in ports.calls if call[0] == 'verify'] == [merge.merge_sha, rebased_sha]
        gates = _verified_gates(ports)
        assert [(gate.decision.resolution, gate.decided_by) for gate in gates] == [
            (MergeGateResolution.DOCS, 'docs_lane'), (MergeGateResolution.DOCS, 'docs_lane'),
        ]
        assert gates[1].base_sha == rebased_onto
        assert (first[2], second[2]) == (merge.base_sha, rebased_onto)

    async def test_a_rebased_tree_whose_own_change_is_not_docs_only_is_returned(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.rebase_gaining({'docs/n.md': 'n\n'}, {'pkg/src/pkg/extra.py': 'z = 1\n'})]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert isinstance(result, DocsReturned)
        assert result.miss.reason in {MissReason.NOT_ALLOWLISTED, MissReason.CODE_CHANGED}
        assert ports.names().count('verify') == 1
        assert 'settle' not in ports.names()
        assert 'discard' in ports.names() and ports.names()[-1] == 'release_host'

    async def test_a_lost_cas_retries_the_same_candidate_then_blocks(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.lost_cas() for _ in range(3)]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=2)

        [merge] = ports.merges
        advances = [call for call in ports.calls if call[0] == 'advance']
        assert [call[1] for call in advances] == [merge.merge_sha] * 3
        assert ports.names().count('main_sha') == 3
        assert isinstance(result, DocsSettled) and result.outcome.status == 'blocked'
        assert 'cas_failed' in (result.outcome.reason or '')
        assert 'settle' not in ports.names()

    async def test_a_lost_cas_then_a_won_one_lands(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.lost_cas()]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=2)

        assert isinstance(result, DocsSettled) and result.outcome.status == 'done'
        assert ports.names().count('advance') == 2

    async def test_an_abandoned_request_is_discarded_before_the_advance(self, scene: _Scene) -> None:
        ports = scene.ports(abandon=True)

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert result == DocsAbandoned()
        assert 'advance' not in ports.names()
        assert 'discard' in ports.names() and ports.names()[-1] == 'release_host'


class TestItsRetriesResumeFromWhatWasSpent:

    async def test_each_lost_cas_reports_the_new_total(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.lost_cas(), ports.lost_cas()]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert isinstance(result, DocsSettled) and result.outcome.status == 'done'
        assert ports.spent == [1, 2]

    async def test_a_landing_started_part_spent_gets_only_the_rest(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.lost_cas() for _ in range(3)]

        result = await land_docs_request(
            ports, scene.request(), max_cas_retries=2, retries_already_spent=1,
        )

        assert ports.names().count('advance') == 2
        assert ports.spent == [2]
        assert isinstance(result, DocsSettled) and result.outcome.status == 'blocked'
        assert 'after 2 retries' in (result.outcome.reason or '')

    async def test_a_rebase_that_re_verifies_green_reports_its_spend(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.rebase_after_main_moves({'docs/n.md': 'n\n'})]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert isinstance(result, DocsSettled) and result.outcome.status == 'done'
        assert ports.spent == [1]

    async def test_without_the_keyword_it_starts_from_nothing_spent(self, scene: _Scene) -> None:
        ports = scene.ports()
        ports.advances = [ports.lost_cas() for _ in range(3)]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=2)

        assert ports.names().count('advance') == 3
        assert ports.spent == [1, 2]
        assert isinstance(result, DocsSettled) and 'after 2 retries' in (result.outcome.reason or '')


class TestALandingThatRaisesDiscardsItsMerge:

    async def test_an_advance_that_raises_discards_the_merge_and_releases_the_host(self, scene: _Scene) -> None:
        async def raises(_merge: DocsMerge, _expected_main: str) -> AdvanceOutcome:
            raise RuntimeError('advance raised')
        ports = scene.ports()
        ports.advances = [ports.rebase_after_main_moves({'docs/n.md': 'n\n'}), raises]

        with pytest.raises(RuntimeError, match='advance raised'):
            await land_docs_request(ports, scene.request(), max_cas_retries=3)

        [merge] = ports.merges
        assert ports.names()[-2:] == ['discard', 'release_host']
        assert not merge.merge_wt.exists()

    async def test_a_landing_cancelled_during_its_verify_discards_the_merge(self, scene: _Scene) -> None:
        ports = scene.ports(stall_verify=True)
        landing = asyncio.ensure_future(land_docs_request(ports, scene.request(), max_cas_retries=3))
        await poll_responsive(lambda: 'verify' in ports.names(), timeout=_SETTLE_SECS, label='the verify to start')

        landing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await landing

        [merge] = ports.merges
        assert ports.names()[-2:] == ['discard', 'release_host']
        assert not merge.merge_wt.exists()


def _verified_leases(ports: _Ports) -> list[HostLease]:
    return [call[3] for call in ports.calls if call[0] == 'verify']


class TestARemoteThatGivesNoVerdictFallsBackToLocal:
    """The landing holds the host it leased; a remote with no usable verdict is swapped for local once (task 14033)."""

    async def test_the_verify_re_runs_on_the_local_lease_and_lands(self, scene: _Scene) -> None:
        unavailable = RunnerUnavailable('no evidence', kind='no_verdict')
        ports = scene.ports(leased=_REMOTE_LEASE, verdicts=[unavailable])

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        [merge] = ports.merges
        assert result == DocsSettled(MergeOutcome('done', merge_sha=merge.merge_sha))
        assert ports.names() == [
            'lease_host', 'main_sha', 'merge_onto', 'verify', 'fall_back_to_local', 'verify',
            'advance', 'settle', 'release_host',
        ]
        assert ('fall_back_to_local', _REMOTE_LEASE, unavailable) in ports.calls
        assert _verified_leases(ports) == [_REMOTE_LEASE, _LEASE]
        assert [call for call in ports.calls if call[0] == 'release_host'] == [('release_host', _LEASE)]

    async def test_a_runner_unavailable_on_the_local_lease_propagates(self, scene: _Scene) -> None:
        ports = scene.ports(verdicts=[RunnerUnavailable('local raised', kind='transport')])

        with pytest.raises(RunnerUnavailable, match='local raised'):
            await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert 'fall_back_to_local' not in ports.names()
        assert ports.names()[-2:] == ['discard', 'release_host']
        assert ports.calls[-1] == ('release_host', _LEASE)

    async def test_the_rebased_re_verify_after_a_fallback_runs_on_the_local_lease(self, scene: _Scene) -> None:
        ports = scene.ports(leased=_REMOTE_LEASE, verdicts=[RunnerUnavailable('gone', kind='transport')])
        ports.advances = [ports.rebase_after_main_moves({'docs/n.md': 'n\n'})]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert isinstance(result, DocsSettled) and result.outcome.status == 'done', result
        assert ports.names().count('fall_back_to_local') == 1
        assert _verified_leases(ports) == [_REMOTE_LEASE, _LEASE, _LEASE]
        assert ports.calls[-1] == ('release_host', _LEASE)

    async def test_a_landing_cancelled_while_waiting_for_local_releases_no_host_twice(self, scene: _Scene) -> None:
        # The port released the benched remote before it waited; the landing holds nothing to release.
        ports = scene.ports(
            leased=_REMOTE_LEASE, verdicts=[RunnerUnavailable('gone', kind='transport')], stall_fall_back=True,
        )
        landing = asyncio.ensure_future(land_docs_request(ports, scene.request(), max_cas_retries=3))
        await poll_responsive(
            lambda: 'fall_back_to_local' in ports.names(), timeout=_SETTLE_SECS, label='the wait for local',
        )

        landing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await landing

        assert 'release_host' not in ports.names()
        assert ports.names()[-1] == 'discard'


class TestAHaltHoldsTheLanding:

    async def test_a_halt_once_the_host_is_granted_holds_it_before_any_git_work(self, scene: _Scene) -> None:
        ports = scene.ports(halt_after='lease_host')

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert result == DocsHeld()
        assert ports.names() == ['lease_host', 'release_host']

    async def test_a_halt_after_the_merge_holds_it_before_the_verify(self, scene: _Scene) -> None:
        ports = scene.ports(halt_after='merge_onto')

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        [merge] = ports.merges
        assert result == DocsHeld()
        assert 'verify' not in ports.names()
        assert ('discard', merge.merge_sha) in ports.calls and ports.names()[-1] == 'release_host'
        assert not merge.merge_wt.exists()

    async def test_a_halt_during_the_verify_holds_it_before_the_advance(self, scene: _Scene) -> None:
        ports = scene.ports(halt_after='verify')

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert result == DocsHeld()
        assert 'advance' not in ports.names()
        assert 'discard' in ports.names() and ports.names()[-1] == 'release_host'

    async def test_a_halt_during_the_rebased_verify_holds_it_before_the_second_advance(self, scene: _Scene) -> None:
        ports = scene.ports(halt_after='verify', halt_after_nth=2)
        ports.advances = [ports.rebase_after_main_moves({'docs/n.md': 'n\n'})]

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        [merge] = ports.merges
        rebased_sha = [call[1] for call in ports.calls if call[0] == 'verify'][1]
        assert result == DocsHeld()
        assert ports.names().count('advance') == 1
        assert ('discard', rebased_sha) in ports.calls and ports.names()[-1] == 'release_host'
        assert not merge.merge_wt.exists()

    async def test_an_abandon_wins_over_a_halt(self, scene: _Scene) -> None:
        ports = scene.ports(abandon=True, halt_after='verify')

        result = await land_docs_request(ports, scene.request(), max_cas_retries=3)

        assert result == DocsAbandoned()
        assert 'advance' not in ports.names()


# ── the busy/idle rule ──────────────────────────────────────────────────────

_PICKED = 'req-d'


def _route(
    *, in_flight: tuple[str, ...] = (), waiting: dict[MergeLaneName, int] | None = None,
    halted: frozenset[MergeLaneName] = frozenset(),
) -> DocsRoute:
    return docs_route(
        picked_id=_PICKED, in_flight_ids=in_flight, waiting_by_lane=waiting or {},
        lane_halted=lambda lane: lane in halted,
    )


class TestTheDocsRouteRule:
    """A picked docs-lane request rides the pipeline while it is busy, and lands inline when it is idle (task 14035)."""

    async def test_the_route_values_are_inline_and_pipeline(self) -> None:
        assert [str(route) for route in DocsRoute] == ['inline', 'pipeline']

    @pytest.mark.parametrize(('in_flight', 'waiting'), [
        pytest.param((), {}, id='nothing-in-flight-nothing-waiting'),
        pytest.param((_PICKED,), {}, id='only-the-picked-request-in-flight'),
        pytest.param((), {'docs': 2, 'high': 0, 'normal': 0}, id='only-docs-waiting'),
    ])
    async def test_an_idle_lane_lands_it_inline(self, in_flight: tuple[str, ...], waiting: dict[MergeLaneName, int]) -> None:
        assert _route(in_flight=in_flight, waiting=waiting) is DocsRoute.INLINE

    @pytest.mark.parametrize(('in_flight', 'waiting'), [
        pytest.param(('req-a',), {}, id='another-request-in-flight'),
        pytest.param((_PICKED, 'req-a'), {}, id='the-picked-and-another-in-flight'),
        pytest.param((), {'normal': 1}, id='a-normal-request-waiting'),
        pytest.param((), {'high': 1}, id='a-high-request-waiting'),
    ])
    async def test_a_busy_lane_sends_it_down_the_pipeline(
        self, in_flight: tuple[str, ...], waiting: dict[MergeLaneName, int],
    ) -> None:
        assert _route(in_flight=in_flight, waiting=waiting) is DocsRoute.PIPELINE

    async def test_a_request_waiting_in_a_halted_lane_does_not_make_it_busy(self) -> None:
        assert _route(waiting={'normal': 1}, halted=frozenset({'normal'})) is DocsRoute.INLINE

    async def test_an_unhalted_lane_waiting_beside_a_halted_one_still_makes_it_busy(self) -> None:
        assert _route(waiting={'normal': 1, 'high': 1}, halted=frozenset({'normal'})) is DocsRoute.PIPELINE


# ── through the real worker ─────────────────────────────────────────────────

_SETTLE_SECS = 30.0
_CODE_CHANGE = {'pkg/src/pkg/added.py': 'added = 1\n'}


@dataclasses.dataclass
class _Lane:
    """A running lane on the scene's repo: local plus one remote host, every request submitted through the intake.

    *entered* holds each held task's event, set once its local verify is under way;
    *verifier* is the lane's own, and records the post-advance checks it was asked.
    """

    lane: MergeLane
    queue: asyncio.Queue[MergeRequest]
    repo: Path
    git_ops: GitOps
    config: OrchestratorConfig
    store: _RecordingEventStore
    recorder: NarrowGateRecorder
    entered: dict[str, asyncio.Event]
    verifier: FakeVerifier

    async def prepare(self, task_id: str, files: dict[str, str]) -> MergeRequest:
        """A request for *task_id*'s branch carrying *files*, not yet submitted."""
        worktree = (await self.git_ops.create_worktree(task_id)).path
        _commit(worktree, files, f'task {task_id}')
        return merge_request(self.config, task_id, worktree)

    async def enqueue(self, req: MergeRequest) -> None:
        await intake.enqueue_merge_request(self.queue, req, self.store)

    async def submit(self, task_id: str, files: dict[str, str]) -> MergeRequest:
        req = await self.prepare(task_id, files)
        await self.enqueue(req)
        return req

    def rows(self, kind: EventType, req: MergeRequest) -> list[dict[str, Any]]:
        return [
            record['data'] for name, record in self.store.events
            if name == str(kind) and record['task_id'] == req.task_id
        ]

    def state_of(self, req: MergeRequest) -> str | None:
        states = [e['state'] for e in self.lane.snapshot()['entries'] if e['request_id'] == req.request_id]
        return states[0] if states else None

    async def outcome(self, req: MergeRequest) -> MergeOutcome:
        return await wait_responsive(req.result, timeout=_SETTLE_SECS, label=f'{req.task_id} outcome')

    async def docs_waiting_for_the_local_host(self) -> tuple[MergeRequest, HostLease]:
        """Docs-only D submitted into an idle lane whose every host the test already holds.

        Nothing is in flight or waiting, so D takes the inline route; with no host
        free it waits for the local host (task 14033). The returned local lease is
        the test's, to release; the remote stays held.
        """
        allocator = self.lane.ensure_host_allocator(self.config)
        lease = allocator.acquire_local(object)
        assert lease is not None, 'the local host was not free'
        assert allocator.acquire_remote() is not None, 'the remote host was not free'
        req_d = await self.submit('dl-d', _DOCS_CHANGE)
        assert req_d.lane == 'docs'
        await poll_responsive(
            lambda: self.state_of(req_d) == 'awaiting_host', timeout=_SETTLE_SECS, label='D to wait for a host',
        )
        return req_d, lease

    def docs_routes(self, req: MergeRequest) -> list[str | None]:
        return [row['docs_route'] for row in self.rows(EventType.merge_dequeued, req)]

    async def held_back(self, req: MergeRequest) -> None:
        """Wait until *req*'s landing ends: requeued, or (wrongly) settled."""
        await poll_responsive(
            lambda: req.result.done() or self.state_of(req) in {'queued', 'lane_buffered'},
            timeout=_SETTLE_SECS, label=f'{req.task_id} held back',
        )

    def docs_lane_gates(self, req: MergeRequest) -> list[dict[str, Any]]:
        return [row for row in self.rows(EventType.merge_gate_resolution, req) if row['decided_by'] == 'docs_lane']


class _AdvanceHeldGitOps(GitOps):
    """GitOps whose main advance sets *advancing*, then waits for *release*."""

    def __init__(self, config: GitConfig, repo: Path, *, advancing: asyncio.Event, release: asyncio.Event) -> None:
        super().__init__(config, repo)
        self.advancing = advancing
        self.release = release

    async def advance_main(
        self,
        merge_sha: str,
        merge_worktree: Path | None = None,
        branch: str | None = None,
        max_attempts: int = 3,
        expected_main: str | None = None,
        reverify_on_rebase: bool = False,
    ) -> AdvanceOutcome:
        self.advancing.set()
        await self.release.wait()
        return await super().advance_main(
            merge_sha, merge_worktree=merge_worktree, branch=branch, max_attempts=max_attempts,
            expected_main=expected_main, reverify_on_rebase=reverify_on_rebase,
        )


class _MainReadHookGitOps(GitOps):
    """GitOps that runs *hook* once, at the first main read made while *armed* holds."""

    def __init__(self, config: GitConfig, repo: Path) -> None:
        super().__init__(config, repo)
        self.armed: Callable[[], bool] = lambda: False
        self.hook: Callable[[], Awaitable[None]] | None = None

    async def get_main_sha(self) -> str:
        hook = self.hook
        if hook is not None and self.armed():
            self.hook = None
            await hook()
        return await super().get_main_sha()


@contextlib.asynccontextmanager
async def _running_lane(
    scene: _Scene, *, enabled: bool = True, held: dict[str, asyncio.Event] | None = None,
    verify_host_policy: VerifyHostPolicy = 'prefer_local', remote_release: asyncio.Event | None = None,
    remote: Callable[[OrchestratorConfig], VerifyRunner] | None = None, **lane_options: Any,
) -> AsyncIterator[_Lane]:
    """The lane running over *scene*'s repo; each task in *held* verifies locally only once its event is set.

    The remote verifies at once, or, given *remote_release*, only once that is set; *remote*
    builds a different remote host from the lane's config instead.
    *lane_options* go to the ``MergeLane`` constructor.
    """
    recorder = NarrowGateRecorder()
    held = held or {}
    entered = {task_id: asyncio.Event() for task_id in held}
    verifier = FakeVerifier(delegates_to(recorder), scripts={
        task_id: VerifyScript(
            result=passes().result, release=release, entered=entered[task_id], delegate=recorder,
        )
        for task_id, release in held.items()
    })
    config = scene.config(
        enabled=enabled, merge_deep=MergeDeepConfig(chain_cap=0), merge_verify_breadth='full',
    ).model_copy(update={'verify_host_policy': verify_host_policy})
    remote_host = (
        FakeRemoteRunner('remote-docs-lane', release=remote_release) if remote is None else remote(config)
    )
    store = _RecordingEventStore()
    queue: asyncio.Queue[MergeRequest] = asyncio.Queue()
    lane = MergeLane(
        scene.git_ops, queue, verifier=verifier, event_store=store, remote_runners=[remote_host], **lane_options,
    )
    running = asyncio.ensure_future(lane.run())
    try:
        yield _Lane(lane, queue, scene.repo, scene.git_ops, config, store, recorder, entered, verifier)
    finally:
        if remote_release is not None:
            remote_release.set()
        for release in held.values():
            release.set()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(lane.stop(), timeout=_SETTLE_SECS)
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestADocsLaneRequestRidesBehindAVerifyingCodeRequest:
    """A docs-lane request picked while code verifies rides the pipeline, stacked on it (task 14035)."""

    async def test_it_is_stacked_on_the_code_request_and_lands_after_it(self, scene: _Scene) -> None:
        remote_release = asyncio.Event()
        release_d = asyncio.Event()
        async with _running_lane(
            scene, held={'dl-d': release_d}, verify_host_policy='prefer_remote', remote_release=remote_release,
        ) as run:
            seed = git(run.repo, 'rev-parse', 'main')
            req_a = await run.submit('dl-a', _CODE_CHANGE)
            await poll_responsive(lambda: run.state_of(req_a) == 'verifying', timeout=_SETTLE_SECS, label='A to verify')
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            await wait_responsive(
                run.entered['dl-d'].wait(), timeout=_SETTLE_SECS,
                label='D verifying on local while A is held on the remote',
            )

            assert not req_d.result.done()
            assert git(run.repo, 'rev-parse', 'main') == seed

            remote_release.set()
            outcome_a = await run.outcome(req_a)

            assert not req_d.result.done()
            assert outcome_a.vouched_by is None, outcome_a
            assert git(run.repo, 'rev-parse', 'main') == outcome_a.merge_sha

            release_d.set()
            outcome_d = await run.outcome(req_d)

        assert (outcome_a.status, outcome_d.status) == ('done', 'done'), (outcome_a, outcome_d)
        assert git(run.repo, 'rev-parse', 'main') == outcome_d.merge_sha
        assert run.docs_routes(req_d) == ['pipeline']
        assert run.docs_routes(req_a) == [None]
        [a_verify] = run.rows(EventType.merge_verify, req_a)
        assert a_verify['runner'] == 'remote-docs-lane'
        assert [row['base_sha'] for row in run.rows(EventType.speculative_merge, req_d)] == [a_verify['merge_sha']]
        assert 'docs_delta' not in [row['reason'] for row in run.rows(EventType.merge_reverify_gate, req_a)]
        assert run.docs_lane_gates(req_d) == []


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestADocsLandingVerifyingIsInTheSnapshot:
    """The landing verifies inline in the merger, on the local host it leased (task 5245)."""

    async def test_its_verify_is_verify_in_progress_and_occupies_local(self, scene: _Scene) -> None:
        release = asyncio.Event()
        async with _running_lane(scene, held={'dl-d': release}) as run:
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            await wait_responsive(run.entered['dl-d'].wait(), timeout=_SETTLE_SECS, label='D to verify on local')
            snap = run.lane.snapshot()
            release.set()
            outcome = await run.outcome(req_d)

        verifying = snap['verify_in_progress']
        assert verifying is not None, snap['occupancy']
        assert (verifying['task_id'], verifying['phase']) == ('dl-d', 'verifying')
        assert snap['occupancy']['inflight_by_host'] == {'local': ['dl-d']}
        assert snap['occupancy']['inflight_total'] == 1
        assert {host['name']: host['slot_state'] for host in snap['hosts']}['local'] == 'busy'
        drain = snap['restart_drain']['verifies_in_flight']
        assert [(r['host'], r['kind']) for r in drain if r['task_id'] == 'dl-d'] == [('local', 'merging')]
        assert outcome.status == 'done', outcome

    async def test_its_advance_after_the_verify_is_no_verify(self, scene: _Scene) -> None:
        advancing = asyncio.Event()
        release = asyncio.Event()
        advance_held_scene = dataclasses.replace(
            scene, git_ops=_AdvanceHeldGitOps(GIT_CONFIG, scene.repo, advancing=advancing, release=release),
        )
        async with _running_lane(advance_held_scene) as run:
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            await wait_responsive(advancing.wait(), timeout=_SETTLE_SECS, label='D advancing after its verify')
            snap = run.lane.snapshot()
            release.set()
            outcome = await run.outcome(req_d)

        assert snap['verify_in_progress'] is None, snap['occupancy']
        assert snap['occupancy']['inflight_total'] == 0
        assert snap['occupancy']['inflight_by_host'] == {}
        drain = snap['restart_drain']['verifies_in_flight']
        assert [(r['host'], r['kind']) for r in drain if r['task_id'] == 'dl-d'] == [(None, 'merging')]
        assert outcome.status == 'done', outcome


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestADocsLaneRequestWhoseMergeIsNotDocsOnlyIsReturned:

    async def test_it_goes_back_to_the_normal_lane_at_its_age_and_lands_there(self, scene: _Scene) -> None:
        async with _running_lane(scene) as run:
            run.lane.halt_admission('hold the docs request until its branch gains code')
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            first_enqueued_at = req_d.first_enqueued_at
            _commit(req_d.worktree, {SOURCE: '"""Module."""\nx = 2\n'}, 'code after intake')
            run.lane.resume_admission()

            outcome = await run.outcome(req_d)

        assert outcome.status == 'done', outcome
        [returned] = run.rows(EventType.merge_docs_lane_returned, req_d)
        assert returned['request_id'] == req_d.request_id
        assert returned['reason'] in {str(MissReason.NOT_ALLOWLISTED), str(MissReason.CODE_CHANGED)}
        assert [row['lane'] for row in run.rows(EventType.merge_dequeued, req_d)] == ['docs', 'normal']
        assert len(run.rows(EventType.merge_queued, req_d)) == 1
        assert (req_d.lane, req_d.first_enqueued_at) == ('normal', first_enqueued_at)
        assert 'docs_lane' not in [row['decided_by'] for row in run.rows(EventType.merge_gate_resolution, req_d)]


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestADocsLaneRequestPickedWithCodeWaitingIsStackedOn:
    """A docs-lane request picked while code waits rides the pipeline, and the code is stacked on it (task 14035)."""

    async def test_the_code_request_is_merged_onto_its_merge_commit(self, scene: _Scene) -> None:
        release_d = asyncio.Event()
        async with _running_lane(scene, held={'dl-d': release_d}) as run:
            run.lane.halt_admission('buffer both requests')
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            req_b = await run.submit('dl-b', _CODE_CHANGE)
            assert req_d.lane == 'docs'
            await poll_responsive(
                lambda: {req_d.request_id, req_b.request_id} <= set(run.lane.unfrozen_suffix()),
                timeout=_SETTLE_SECS, label='D and B to be buffered',
            )
            run.lane.resume_admission()
            await poll_responsive(
                lambda: run.rows(EventType.speculative_merge, req_b) != [],
                timeout=_SETTLE_SECS, label='B merged onto D while D verifies',
            )
            release_d.set()
            outcome_d = await run.outcome(req_d)
            outcome_b = await run.outcome(req_b)

        assert (outcome_d.status, outcome_b.status) == ('done', 'done'), (outcome_d, outcome_b)
        assert run.docs_routes(req_d) == ['pipeline']
        assert run.docs_routes(req_b) == [None]
        stacked_on = [row['base_sha'] for row in run.rows(EventType.speculative_merge, req_b)]
        assert outcome_d.merge_sha in stacked_on


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestADocsRiderIsVerifiedByTheFullGateOnItsLeasedHost:
    """A docs-lane request in the pipeline is offered no narrow base, so it runs the full gate where it leased (task 14035)."""

    async def test_it_verifies_on_the_remote_with_no_narrow_gate_decision(self, scene: _Scene) -> None:
        release_a = asyncio.Event()
        async with _running_lane(scene, held={'dl-a': release_a}) as run:
            req_a = await run.submit('dl-a', _CODE_CHANGE)
            await wait_responsive(run.entered['dl-a'].wait(), timeout=_SETTLE_SECS, label='A to verify on local')
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            await poll_responsive(
                lambda: run.rows(EventType.merge_verify, req_d) != [],
                timeout=_SETTLE_SECS, label='D verified on the remote while A holds local',
            )

            assert [row['runner'] for row in run.rows(EventType.merge_verify, req_d)] == ['remote-docs-lane']
            assert run.rows(EventType.merge_gate_resolution, req_d) == []

            release_a.set()
            outcome_a = await run.outcome(req_a)
            outcome_d = await run.outcome(req_d)

        assert (outcome_a.status, outcome_d.status) == ('done', 'done'), (outcome_a, outcome_d)
        assert run.docs_routes(req_d) == ['pipeline']
        assert git(run.repo, 'rev-parse', 'main') == outcome_d.merge_sha


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestAnIdleLaneLandsADocsRequestInline:
    """With nothing in flight and nothing waiting, a docs-lane request lands inline on the docs gate (task 10996)."""

    async def test_it_lands_with_one_docs_gate_decided_by_the_docs_lane(self, scene: _Scene) -> None:
        async with _running_lane(scene) as run:
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            outcome_d = await run.outcome(req_d)

        assert outcome_d.status == 'done', outcome_d
        assert run.docs_routes(req_d) == ['inline']
        [gate] = run.docs_lane_gates(req_d)
        assert gate['resolution'] == 'docs_gate'
        assert git(run.repo, 'rev-parse', 'main') == outcome_d.merge_sha
        assert [(call.task_id, call.advanced_sha) for call in run.verifier.equivalence_calls] == [
            (req_d.task_id, outcome_d.merge_sha)
        ]


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestACodeArrivalNotYetDrainedMakesTheLaneBusy:
    """Code submitted after the merger drained the queue, but before it picked the docs request, still counts (task 14035)."""

    async def test_the_docs_request_rides_the_pipeline(self, scene: _Scene) -> None:
        hooked = _MainReadHookGitOps(GIT_CONFIG, scene.repo)
        async with _running_lane(dataclasses.replace(scene, git_ops=hooked)) as run:
            req_d = await run.prepare('dl-d', _DOCS_CHANGE)
            req_b = await run.prepare('dl-b', _CODE_CHANGE)
            # The merger reads main between its queue drain and its pick: B arrives there.
            hooked.armed = lambda: req_d.request_id in run.lane.unfrozen_suffix()
            hooked.hook = lambda: run.enqueue(req_b)
            await run.enqueue(req_d)
            assert req_d.lane == 'docs'
            outcome_d = await run.outcome(req_d)
            outcome_b = await run.outcome(req_b)

        assert hooked.hook is None, 'B was never submitted between the drain and the pick'
        assert (outcome_d.status, outcome_b.status) == ('done', 'done'), (outcome_d, outcome_b)
        assert run.docs_routes(req_d) == ['pipeline']
        assert run.docs_lane_gates(req_d) == []


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestAnInlineLandingThatHasStartedIsNotSwitched:
    """Code arriving while an inline landing waits does not switch it: it lands on the docs gate first (task 14035)."""

    async def test_the_docs_request_lands_first_and_the_code_is_merged_onto_it(self, scene: _Scene) -> None:
        async with _running_lane(scene) as run:
            req_d, lease = await run.docs_waiting_for_the_local_host()
            req_b = await run.submit('dl-b', _CODE_CHANGE)
            await run.lane.ensure_host_allocator(run.config).release(lease)
            outcome_d = await run.outcome(req_d)
            outcome_b = await run.outcome(req_b)

        assert (outcome_d.status, outcome_b.status) == ('done', 'done'), (outcome_d, outcome_b)
        assert run.docs_routes(req_d) == ['inline']
        assert len(run.docs_lane_gates(req_d)) == 1
        assert run.docs_routes(req_b) == [None]
        assert git(run.repo, 'rev-parse', 'main') == outcome_b.merge_sha
        assert git(run.repo, 'rev-parse', 'main^1') == outcome_d.merge_sha


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestCodeWaitingInAHaltedLaneLeavesTheLaneIdle:
    """The worker reads its own lane halts into the rule: code held by a halt does not make the lane busy (task 14035)."""

    async def test_the_docs_request_lands_inline_and_the_code_lands_once_unhalted(self, scene: _Scene) -> None:
        async with _running_lane(scene) as run:
            run.lane.halt_lane('normal', 'hold the code request')
            req_b = await run.submit('dl-b', _CODE_CHANGE)
            await poll_responsive(
                lambda: req_b.request_id in run.lane.unfrozen_suffix(),
                timeout=_SETTLE_SECS, label='B to be buffered in the halted lane',
            )
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            outcome_d = await run.outcome(req_d)
            assert not req_b.result.done()
            run.lane.unhalt_lane('normal', 'release the code request')
            outcome_b = await run.outcome(req_b)

        assert (outcome_d.status, outcome_b.status) == ('done', 'done'), (outcome_d, outcome_b)
        assert run.docs_routes(req_d) == ['inline']
        assert len(run.docs_lane_gates(req_d)) == 1


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestWithTheNarrowGateOffThereIsNoDocsLane:

    async def test_a_docs_only_request_takes_the_normal_path(self, scene: _Scene) -> None:
        async with _running_lane(scene, enabled=False) as run:
            req_a = await run.submit('dl-a', _CODE_CHANGE)
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'normal'
            outcomes = [await run.outcome(req_a), await run.outcome(req_d)]

        assert [outcome.status for outcome in outcomes] == ['done', 'done']
        assert [row['lane'] for row in run.rows(EventType.merge_dequeued, req_d)] == ['normal']
        assert run.rows(EventType.merge_docs_lane_returned, req_d) == []
        assert run.rows(EventType.merge_gate_resolution, req_d) == []

    async def test_a_docs_only_request_overflowing_to_the_remote_host_takes_the_normal_path(
        self, scene: _Scene,
    ) -> None:
        release_a = asyncio.Event()
        async with _running_lane(scene, enabled=False, held={'dl-a': release_a}) as run:
            req_a = await run.submit('dl-a', _CODE_CHANGE)
            await wait_responsive(run.entered['dl-a'].wait(), timeout=_SETTLE_SECS, label='A to verify on local')
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'normal'
            await poll_responsive(
                lambda: run.rows(EventType.merge_verify, req_d) != [],
                timeout=_SETTLE_SECS, label='D verified on the remote while A holds local',
            )
            release_a.set()
            outcomes = [await run.outcome(req_a), await run.outcome(req_d)]

        assert [row['runner'] for row in run.rows(EventType.merge_verify, req_d)] == ['remote-docs-lane']
        assert [outcome.status for outcome in outcomes] == ['done', 'done']
        assert [row['lane'] for row in run.rows(EventType.merge_dequeued, req_d)] == ['normal']
        assert run.rows(EventType.merge_docs_lane_returned, req_d) == []
        assert run.rows(EventType.merge_gate_resolution, req_d) == []


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestAHaltHoldsADocsLandingWaitingForAHost:
    """The inline route waits for the local host; a halt that arrives meanwhile holds it back once granted (task 10996)."""

    async def test_an_operator_halt_sends_it_back_to_the_docs_lane_with_main_unmoved(self, scene: _Scene) -> None:
        async with _running_lane(scene) as run:
            seed = git(run.repo, 'rev-parse', 'main')
            req_d, lease = await run.docs_waiting_for_the_local_host()

            run.lane.operator_halt('main broke')
            await run.lane.ensure_host_allocator(run.config).release(lease)
            await run.held_back(req_d)

            assert not req_d.result.done()
            assert req_d.lane == 'docs'
            assert git(run.repo, 'rev-parse', 'main') == seed
            assert run.docs_lane_gates(req_d) == []

            run.lane.unhalt_all_lanes('main fixed')
            outcome_d = await run.outcome(req_d)

        assert outcome_d.status == 'done', outcome_d

    async def test_an_admission_halt_sends_it_back_with_main_unmoved(self, scene: _Scene) -> None:
        async with _running_lane(scene) as run:
            seed = git(run.repo, 'rev-parse', 'main')
            req_d, lease = await run.docs_waiting_for_the_local_host()

            run.lane.halt_admission('restart drain')
            await run.lane.ensure_host_allocator(run.config).release(lease)
            await run.held_back(req_d)

            assert not req_d.result.done()
            assert req_d.lane == 'docs'
            assert git(run.repo, 'rev-parse', 'main') == seed
            assert run.docs_lane_gates(req_d) == []

            run.lane.resume_admission()
            outcome_d = await run.outcome(req_d)

        assert outcome_d.status == 'done', outcome_d


@pytest.fixture
def runnable_scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    """A scene whose registered module's docs plan really runs: one whole-tree guard test under a bare pytest."""
    repo = seed_repo(tmp_path / 'repo', RepoSeed(
        files=(
            ('.gitignore', '.task/\n.pytest_cache/\n__pycache__/\ndata/\n'),
            ('README.md', '# Test\n'), ('docs/a.md', 'a\n'), *RUNNABLE_MODULE.items(),
        ),
        message='Initial commit',
    ))
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
    put_pytest_on_path(tmp_path, monkeypatch)
    return _Scene(tmp_path=tmp_path, repo=repo, git_ops=GitOps(GIT_CONFIG, repo))


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestAnIdleLaneLandsADocsRequestOnTheFastestFreeHost:
    """Task 14033 PROOF row 3: the inline landing takes the fastest free host, a real remote, not waiting for local."""

    async def test_with_local_held_it_lands_on_the_remote_without_waiting(self, runnable_scene: _Scene) -> None:
        hosts: list[NarrowRemoteHost] = []

        def remote(config: OrchestratorConfig) -> VerifyRunner:
            hosts.append(NarrowRemoteHost(runnable_scene.repo, config, name='verify-trial'))
            return hosts[0].runner

        async with _running_lane(runnable_scene, remote=remote, verify_host_policy='prefer_remote') as run:
            allocator = run.lane.ensure_host_allocator(run.config)
            local = allocator.acquire_local(object)
            assert local is not None, 'the local host was not free'
            # With local held, a landing that waited for local would never settle.
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            outcome_d = await run.outcome(req_d)
            assert allocator.is_busy(local.name), 'the held local lease was released under the test'
            await allocator.release(local)

        assert outcome_d.status == 'done', outcome_d
        assert run.docs_routes(req_d) == ['inline']
        [gate] = run.docs_lane_gates(req_d)
        assert (gate['resolution'], gate['runner']) == ('docs_gate', 'verify-trial')
        [host] = hosts
        [spec] = host.specs
        assert spec.narrow_gate is not None and spec.narrow_gate.resolution is MergeGateResolution.DOCS
        assert run.recorder.decisions == []
        assert git(run.repo, 'rev-parse', 'main') == outcome_d.merge_sha

    async def test_a_remote_verdict_without_its_evidence_benches_the_host_and_lands_on_local(
        self, runnable_scene: _Scene,
    ) -> None:
        hosts: list[NarrowRemoteHost] = []

        def remote(config: OrchestratorConfig) -> VerifyRunner:
            # The host runs the plan but answers without its per-command units.
            hosts.append(NarrowRemoteHost(
                runnable_scene.repo, config, name='verify-trial',
                answer=lambda verdict: dataclasses.replace(verdict, units=None),
            ))
            return hosts[0].runner

        async with _running_lane(runnable_scene, remote=remote, verify_host_policy='prefer_remote') as run:
            req_d = await run.submit('dl-d', _DOCS_CHANGE)
            assert req_d.lane == 'docs'
            outcome_d = await run.outcome(req_d)
            allocator = run.lane.ensure_host_allocator(run.config)
            [benched] = [row for row in run.lane.snapshot()['hosts'] if row['name'] == 'verify-trial']

        assert outcome_d.status == 'done', outcome_d
        [host] = hosts
        assert len(host.verdicts) == 1 and host.verdicts[0].passed, 'the remote ran the plan once'
        assert allocator.is_quarantined('verify-trial')
        assert not allocator.is_busy('verify-trial'), 'the benched remote kept its slot'
        assert (benched['kind'], benched['quarantined']) == ('no_verdict', True)
        assert 'narrow plan' in benched['reason']
        [gate] = run.docs_lane_gates(req_d)
        assert (gate['resolution'], gate['runner']) == ('docs_gate', 'local')
        assert len(run.recorder.decisions) == 1, 'the docs checks re-ran once on local'
        assert git(run.repo, 'rev-parse', 'main') == outcome_d.merge_sha

    async def test_with_every_host_held_it_waits_for_local(self, scene: _Scene) -> None:
        async with _running_lane(scene, verify_host_policy='prefer_remote') as run:
            req_d, lease = await run.docs_waiting_for_the_local_host()
            await run.lane.ensure_host_allocator(run.config).release(lease)
            outcome_d = await run.outcome(req_d)

        assert outcome_d.status == 'done', outcome_d
        [gate] = run.docs_lane_gates(req_d)
        assert (gate['resolution'], gate['runner']) == ('docs_gate', 'local')


@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestUnderLocalLastResortADocsLandingWaitsForARemote:
    """An idle-lane landing waits for the busy remote and leaves the free workstation alone (task 15764)."""

    async def _waiting(self, run: _Lane, sleeps: list[float]) -> MergeRequest:
        """Docs-only D, waiting for the remote through three polls of the lane's clock."""
        req_d = await run.submit('dl-d', _DOCS_CHANGE)
        assert req_d.lane == 'docs'
        await poll_responsive(
            lambda: sleeps.count(INLINE_HOST_POLL_SECS) >= 3, timeout=_SETTLE_SECS, label='D polls for a host',
        )
        assert run.state_of(req_d) == 'awaiting_host'
        assert not run.lane.ensure_host_allocator(run.config).is_busy('local')
        return req_d

    async def test_it_lands_on_the_remote_once_that_is_released(self, runnable_scene: _Scene) -> None:
        hosts: list[NarrowRemoteHost] = []

        def remote(config: OrchestratorConfig) -> VerifyRunner:
            hosts.append(NarrowRemoteHost(runnable_scene.repo, config, name='verify-trial'))
            return hosts[0].runner

        clock = healthy_verify_clock()
        async with _running_lane(
            runnable_scene, remote=remote, verify_host_policy='local_last_resort', clock=clock,
        ) as run:
            allocator = run.lane.ensure_host_allocator(run.config)
            held = allocator.acquire_remote()
            assert held is not None, 'the remote host was not free'
            req_d = await self._waiting(run, clock.sleeps)
            await allocator.release(held)
            outcome_d = await run.outcome(req_d)

        assert outcome_d.status == 'done', outcome_d
        [gate] = run.docs_lane_gates(req_d)
        assert (gate['resolution'], gate['runner']) == ('docs_gate', 'verify-trial')
        assert run.recorder.decisions == [], 'nothing ran on the workstation'
        assert git(run.repo, 'rev-parse', 'main') == outcome_d.merge_sha

    async def test_an_operator_halt_ends_the_wait_with_the_remote_still_held(self, scene: _Scene) -> None:
        clock = healthy_verify_clock()
        async with _running_lane(scene, verify_host_policy='local_last_resort', clock=clock) as run:
            seed = git(run.repo, 'rev-parse', 'main')
            allocator = run.lane.ensure_host_allocator(run.config)
            held = allocator.acquire_remote()
            assert held is not None, 'the remote host was not free'
            req_d = await self._waiting(run, clock.sleeps)

            run.lane.operator_halt('main broke')
            await run.held_back(req_d)

            assert not req_d.result.done()
            assert req_d.lane == 'docs'
            assert git(run.repo, 'rev-parse', 'main') == seed
            assert run.docs_lane_gates(req_d) == []
            assert allocator.is_busy(held.name) and not allocator.is_busy('local')
            await allocator.release(held)
