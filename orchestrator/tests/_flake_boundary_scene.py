"""Drive the flake ledger's producers and read its consumers over real stores.

:class:`FlakeBoundaryScene` is the wiring behind ``test_flake_ledger_boundary_gate.py``
(``plans/flake-ledger-prd.md`` §9, task λ). It builds a real project tree loaded
through ``config.load_config``, so the module registry is the one discovery finds:
``alpha`` and ``beta``, in the per-module command shape γ's suite proves the merge
gate maps node ids through. Beside it sit a real ``EventStore`` (outside
``data/orchestrator``, so a blocked ledger cannot take it down), a real
``EscalationQueue`` and the ledger's task-client fake.

The merge worktree, and the main-probe worktree the main-health classifier is handed,
hold ``alpha``'s, ``beta``'s and ``delta``'s test files; ``delta`` is on disk but
registered in no module, so a red naming it maps nowhere.

One thing is patched: ``orchestrator.verify.run_verification``, the isolated re-run
one layer below the ``VerifyPort``. Every re-run is recorded in :attr:`reruns`.

Imported by bare module name, like the other ``_``-prefixed helpers here.
"""

from __future__ import annotations

import contextlib
import dataclasses
import json
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import yaml
from _flake_ledger_fakes import FakeLedgerTaskClient
from _merge_lane_fakes import FakeVerifier, VerifyScript
from _merge_worker_drive import make_merge_request
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator import verify
from orchestrator.config import ModuleConfig, OrchestratorConfig, apply_reload, load_config
from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_debt_drain import (
    DebtResolutionSweep,
    DrainPassReport,
    ResolutionPassReport,
    run_drain_pass,
)
from orchestrator.flake_health import FlakeHealthSweep, HealthPassReport
from orchestrator.flake_ledger import (
    DebtRow,
    DueRow,
    FlakeCallSite,
    FlakeOccurrenceRow,
    FlakeSuppression,
    FlakeVerdict,
    ledger_db_path,
    read_debt,
    read_due_items,
    read_occurrences,
)
from orchestrator.flake_recorder import record_call_site_observations
from orchestrator.flake_report import FlakeLedgerReport, build_configured_report
from orchestrator.git_ops import EphemeralWorktreeError, GitOps, WorktreeKind
from orchestrator.merge_lane.main_health_probe import classify_main_health_red
from orchestrator.merge_lane.post_merge_verify import run_post_merge_verify
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import VerifyRunner, result_from_json, result_to_json

MERGE_SHA = 'd' * 40
MAIN_SHA = 'a' * 40
#: The head an offline-lane pass ran at.
LANE_HEAD_SHA = 'e' * 40
REMOTE = 'remote-lab-1'
PROJECT_ID = 'flake_boundary'
ROOT_CONFIG = 'dark-factory-orchestrator.yaml'

ALPHA_TEST = 'alpha/tests/test_a.py'
BETA_TEST = 'beta/tests/test_b.py'
DELTA_TEST = 'delta/tests/test_d.py'
ALPHA_ID = f'{ALPHA_TEST}::test_a'
BETA_ID = f'{BETA_TEST}::test_b'
DELTA_ID = f'{DELTA_TEST}::test_d'

#: The registered modules, in the order discovery yields them.
MODULES = ('alpha', 'beta')

#: plans/flake-ledger-prd.md §10's values, written out rather than left to defaults.
FLAKE_LEDGER_SETTINGS = {
    'enabled': True,
    'debt_age_escalate_days': 3,
    'gate_blind_rate_threshold': 0.25,
    'gate_blind_min_observations': 8,
    'gate_blind_window_hours': 168,
    'systemic_distinct_tests': 4,
    'systemic_window_minutes': 60,
    'health_sweep_interval_secs': 900.0,
}

#: Far enough ahead that every due item reads as due.
_DUE_HORIZON = timedelta(days=3650)


def passing_result() -> VerifyResult:
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='',
        summary='All checks passed',
    )


def failing_result(*node_ids: str) -> VerifyResult:
    """A merge-verify red naming *node_ids* in the ``FAILED <nodeid>`` shape the gate recovers."""
    return VerifyResult(
        passed=False,
        test_output=''.join(f'FAILED {node_id}\n' for node_id in node_ids),
        lint_output='',
        type_output='',
        summary='Failures: tests failed',
        category='test_failure',
        cause_hint='AssertionError: boom',
        failing_leg_categories=['test_failure'],
    )


def _failing_rerun_result() -> VerifyResult:
    """The isolated re-run failing too: a genuine red, not a load flake."""
    return VerifyResult(
        passed=False, test_output='FAILED again\n', lint_output='', type_output='',
        summary='Failures: tests failed', category='test_failure',
    )


def _over_the_wire(result: VerifyResult) -> VerifyResult:
    """*result* as a dispatcher reads it back from a remote host."""
    return result_from_json(result_to_json(result))


def _chronic_warning(member: str) -> str:
    """reify ``tests/infra/run_all.sh::_ra_flaky_chronic_check``'s WARNING line, byte for byte."""
    return (
        f'WARNING: chronic flaky member {member} (flaky in 4 of last 20 recorded runs; N=3) '
        f'-- run_all.sh serial retry-once is masking it; observability only, not '
        f'hard-failing (policy deferred, task #5142)'
    )


def _module_yaml(prefix: str) -> str:
    """*prefix*'s module config, in the ``uv run --project X --directory X`` shape."""
    return yaml.safe_dump({
        'test_command': f'uv run --project {prefix} --directory {prefix} pytest tests/ --tb=short -q',
        'lint_command': f'uv run --project {prefix} ruff check src/',
        'type_check_command': f'uv run --project {prefix} pyright src/',
    })


def _root_yaml(
    root: Path, *, breadth: Literal['scoped', 'full'], chronic_markers: bool,
    flake_ledger: dict,
) -> str:
    return yaml.safe_dump({
        'project_root': str(root),
        'merge_verify_breadth': breadth,
        'escalate_preexisting_main_break': True,
        'verify_cross_check_remote_green': False,
        'chronic_flake': {'enabled': chronic_markers},
        'flake_ledger': flake_ledger,
        'fused_memory': {'project_id': PROJECT_ID},
    })


def _materialize(worktree: Path) -> Path:
    """*worktree* holding each module's test file, so a node id maps by its file on disk."""
    for relpath in (ALPHA_TEST, BETA_TEST, DELTA_TEST):
        path = worktree / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('def test_x():\n    pass\n')
    return worktree


class _VirtualClock:
    """The health sweep's clock, set by each tick."""

    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now


@dataclasses.dataclass(frozen=True)
class ProbeWorktree:
    """One ``GitOps.ephemeral_worktree`` request: what kind, pinned where, seeded how."""

    kind: WorktreeKind
    sha: str
    warm_seed: bool


@dataclasses.dataclass(frozen=True)
class Rerun:
    """One isolated re-run: the worktree it ran in and the module it was handed."""

    worktree: Path
    module_config: ModuleConfig | None


class FlakeBoundaryScene:
    """One project, its stores, and the drivers and readers §9's rows use."""

    def __init__(
        self, *, root: Path, config_path: Path, config: OrchestratorConfig,
        event_store: EventStore, queue: EscalationQueue, merge_wt: Path, task_wt: Path,
        probe_wt: Path,
    ) -> None:
        self.root = root
        self.config_path = config_path
        self.config = config
        self.event_store = event_store
        self.queue = queue
        self.client = FakeLedgerTaskClient()
        self.resolution_sweep = DebtResolutionSweep()
        self.health_clock = _VirtualClock()
        #: Built once for the scene's lifetime, as the harness builds it: a reload reaches
        #: it through the config each tick reads, never through a rebuild.
        self.health_sweep = FlakeHealthSweep(clock=self.health_clock)
        self.merge_wt = merge_wt
        self.task_wt = task_wt
        self.probe_wt = probe_wt
        self.reruns: list[Rerun] = []
        self.worktrees: list[ProbeWorktree] = []
        #: The ``VerifyPort`` the latest local merge verified through.
        self.verifier = FakeVerifier()

    @classmethod
    def build(
        cls, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *,
        breadth: Literal['scoped', 'full'] = 'full', chronic_markers: bool = False,
    ) -> FlakeBoundaryScene:
        root = tmp_path / 'project'
        config_path = root / ROOT_CONFIG
        root.mkdir(parents=True)
        config_path.write_text(_root_yaml(
            root, breadth=breadth, chronic_markers=chronic_markers,
            flake_ledger=dict(FLAKE_LEDGER_SETTINGS),
        ))
        for prefix in MODULES:
            (root / prefix).mkdir()
            (root / prefix / 'orchestrator.yaml').write_text(_module_yaml(prefix))
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(root))
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
        config = load_config(config_path)
        assert tuple(config.module_configs_or_empty) == MODULES, config.module_configs_or_empty
        task_wt = tmp_path / 'task-wt'
        task_wt.mkdir()
        return cls(
            root=root, config_path=config_path, config=config,
            event_store=EventStore(tmp_path / 'events.db', run_id='flake-boundary'),
            queue=EscalationQueue(tmp_path / 'queue'),
            merge_wt=_materialize(tmp_path / 'merge-wt'),
            task_wt=task_wt,
            probe_wt=_materialize(tmp_path / 'probe-wt'),
        )

    @property
    def ledger(self) -> Path:
        return ledger_db_path(self.root)

    def module(self, prefix: str) -> ModuleConfig:
        return self.config.module_configs_or_empty[prefix]

    def registry(self) -> list[ModuleConfig]:
        return list(self.config.module_configs_or_empty.values())

    # -- producers ---------------------------------------------------------

    async def drive_merge(
        self, task_id: str, *, red_node_id: str = BETA_ID, rerun_passes: bool = True,
        runner: VerifyRunner | None = None, verifier: FakeVerifier | None = None,
    ) -> MergeOutcome | None:
        """The production ``run_post_merge_verify`` for a task touching alpha alone.

        On the local path (*runner* None) the scoped leg answers a red naming
        *red_node_id*, unless *verifier* scripts another answer; the production gate
        then re-runs it in isolation, passing or failing per *rerun_passes*. A remote
        *runner* answers on its own.
        """
        self.verifier = (
            FakeVerifier(VerifyScript(result=failing_result(red_node_id)))
            if verifier is None else verifier
        )
        with patch.object(verify, 'run_verification', new=self._recorded_rerun(rerun_passes)):
            return await run_post_merge_verify(
                self._git_ops(probe_fails=True), self._merge_request(task_id), self.merge_wt,
                timeouts={},
                enospc_retries={},
                max_timeouts=3,
                max_enospc=1,
                event_store=self.event_store,
                escalation_queue=self.queue,
                merge_sha=MERGE_SHA,
                runner=runner,
                verifier=self.verifier,
            )

    async def classify_main_probe(
        self, failing: VerifyResult, *, rerun_passes: bool, worktree_fails: bool = False,
        task_id: str = 'mu-fork',
    ) -> MergeOutcome | None:
        """The production main-health classifier on *failing*, main's baseline seeded
        with exactly its junit ids, so the mu fork's ids wholly match.

        The isolated re-run passes or fails per *rerun_passes*, in a probe worktree
        recorded in :attr:`worktrees`, or none can be made when *worktree_fails*.
        """
        assert failing.failing_test_ids is not None, 'the mu fork needs junit ids'
        verify.seed_main_baseline(MAIN_SHA, failing.failing_test_ids)
        with patch.object(verify, 'run_verification', new=self._recorded_rerun(rerun_passes)):
            return await classify_main_health_red(
                self._git_ops(probe_fails=worktree_fails), self._merge_request(task_id), failing,
                self.event_store, escalation_queue=self.queue,
            )

    def remote_runner(self, *results: VerifyResult, name: str = REMOTE) -> MagicMock:
        """A remote ``VerifyRunner`` answering each dispatch with the next of *results*;
        ``run_merge_verify.await_args`` holds the spec it was handed."""
        runner = MagicMock(spec=VerifyRunner)
        runner.name = name
        runner.is_local = False
        runner.run_merge_verify = AsyncMock(side_effect=list(results))
        return runner

    @staticmethod
    def suppressed_remote_result(
        test_id: str, *, observed_at: str,
        verdict: FlakeVerdict = FlakeVerdict.passes_in_isolation,
        psi: float | None = 88.0, reason: str | None = None,
    ) -> VerifyResult:
        """What a remote host sends after its merge gate observed *test_id*.

        A ``passes_in_isolation`` observation rides the suppressed pass
        ``verify.apply_merge_flake_suppression`` returns; any other rides the red. The
        discriminator stamps ``runner='local'`` wherever it ran.
        """
        observation = FlakeSuppression(
            verdict=verdict, test_ids=(test_id,), observed_at=observed_at,
            call_site=FlakeCallSite.merge_gate, runner='local',
            psi_cpu_some10=psi, unconfirmable_reason=reason,
        )
        carrier = (
            VerifyResult(
                passed=True, test_output=f'FAILED {test_id}\n', lint_output='', type_output='',
                summary='merge-verify flake suppressed (isolated re-run passed)',
                category='merge_flake_suppressed',
            )
            if verdict == FlakeVerdict.passes_in_isolation else failing_result(test_id)
        )
        return _over_the_wire(dataclasses.replace(carrier, flake_suppression=observation))

    @staticmethod
    def marker_green(member: str) -> VerifyResult:
        """A green verify whose output carries reify's chronic-flaky WARNING line for
        *member*: reify's own retry-once absorbed the red, so the merge gate had nothing
        to suppress. Wire round-tripped, so a remote can send it as is."""
        return _over_the_wire(dataclasses.replace(
            passing_result(),
            test_output=f'running tests/infra/run_all.sh\n{_chronic_warning(member)}\n',
        ))

    @staticmethod
    def old_remote_payload(result: VerifyResult) -> VerifyResult:
        """*result* as a remote from before the wire field sends it: the
        ``flake_suppression`` key ABSENT from the payload, not null."""
        payload = json.loads(result_to_json(result))
        del payload['flake_suppression']
        return result_from_json(json.dumps(payload))

    async def record_offline_lane(
        self, test_ids: Sequence[str], *, verdict: FlakeVerdict, observed_at: str,
        debt_eligible: bool = False, psi: float | None = 88.0,
    ) -> None:
        """The offline lane's own observation of *test_ids*, through its production entry
        point; *debt_eligible* puts each test on the due list."""
        observation = FlakeSuppression(
            verdict=verdict, test_ids=tuple(test_ids), observed_at=observed_at,
            call_site=FlakeCallSite.offline_lane, runner='local', psi_cpu_some10=psi,
            unconfirmable_reason=(
                'no recoverable node-id' if verdict == FlakeVerdict.unconfirmable else None
            ),
        )
        await record_call_site_observations(
            (observation,),
            call_site=FlakeCallSite.offline_lane,
            project_root=self.root,
            project_id=self.config.fused_memory.project_id,
            head_sha=LANE_HEAD_SHA,
            observed_at=observed_at,
            debt_eligible=dict.fromkeys(test_ids) if debt_eligible else {},
        )

    # -- debt consumers ----------------------------------------------------

    async def drain(self) -> DrainPassReport:
        """One drain pass over the due list. No git, so no stale-head check: whether an
        item re-enters is the ledger's call alone."""
        return await run_drain_pass(
            self.ledger, self.config.fused_memory.project_id,
            task_client=self.client, git=None, escalation_queue=self.queue,
        )

    async def resolve(self) -> ResolutionPassReport:
        """One pass of the scene's one resolution sweep, the eager path the harness runs."""
        return await self.resolution_sweep.run_pass(
            self.ledger, self.config.fused_memory.project_id, task_client=self.client,
        )

    # -- ledger health -----------------------------------------------------

    async def health_tick(self, at: datetime) -> HealthPassReport | None:
        """One harness tick of the health sweep at *at*, reading the scene's live
        ``flake_ledger`` settings, as ``harness.py::Harness._run_flake_ledger_health_tick``
        reads them."""
        self.health_clock.now = at
        return await self.health_sweep.run_tick(
            self.ledger, self.config.fused_memory.project_id, self.config.flake_ledger,
            task_client=self.client, escalation_queue=self.queue, filing_claimant_run_id=None,
        )

    def reload(self, **flake_ledger_leaves: object) -> dict[str, Any]:
        """Rewrite the yaml's ``flake_ledger`` block with *flake_ledger_leaves* and
        hot-apply it to the live config, as ``reload_config`` does."""
        document = yaml.safe_load(self.config_path.read_text())
        document['flake_ledger'] = {**document['flake_ledger'], **flake_ledger_leaves}
        self.config_path.write_text(yaml.safe_dump(document))
        return apply_reload(self.config, load_config(self.config_path))

    def block_ledger(self) -> None:
        """Make the ledger unwritable: a directory where its database belongs fails every
        sqlite open, and unlike a permission bit it holds for root too."""
        self.ledger.mkdir(parents=True)

    def unblock_ledger(self) -> None:
        self.ledger.rmdir()

    def _recorded_rerun(self, passes: bool) -> AsyncMock:
        answer = passing_result() if passes else _failing_rerun_result()

        async def rerun(
            worktree: Path, config: OrchestratorConfig, module_config: ModuleConfig | None = None,
            **_options: object,
        ) -> VerifyResult:
            self.reruns.append(Rerun(worktree, module_config))
            return answer

        return AsyncMock(side_effect=rerun)

    def _merge_request(self, task_id: str) -> MergeRequest:
        """A request for *task_id*, which touched alpha alone."""
        req = make_merge_request(
            task_id, f'{self.config.git.branch_prefix}{task_id}', self.task_wt, self.config,
        )
        req.module_configs = [self.module('alpha')]
        return req

    def _git_ops(self, *, probe_fails: bool) -> MagicMock:
        """Git at main ``MAIN_SHA``. Its probe worktree is :attr:`probe_wt`, or cannot be
        made when *probe_fails*; the merge path's main-health probe is never given one,
        so a merge red stays the task's fault without probing a real main."""
        git_ops = MagicMock(spec=GitOps)
        git_ops.project_root = self.root
        git_ops.cleanup_merge_worktree = AsyncMock(return_value=None)
        git_ops.get_main_sha = AsyncMock(return_value=MAIN_SHA)
        git_ops.ephemeral_worktree = self._probe_worktrees(fails=probe_fails)
        return git_ops

    def _probe_worktrees(
        self, *, fails: bool,
    ) -> Callable[..., contextlib.AbstractAsyncContextManager[Path]]:
        @contextlib.asynccontextmanager
        async def ephemeral_worktree(
            kind: WorktreeKind, sha: str, *, warm_seed: bool = False,
        ) -> AsyncIterator[Path]:
            self.worktrees.append(ProbeWorktree(kind, sha, warm_seed))
            if fails:
                raise EphemeralWorktreeError(f'no {kind} worktree at {sha} in this scene')
            yield self.probe_wt

        return ephemeral_worktree

    # -- readers -----------------------------------------------------------

    def occurrences(self) -> list[FlakeOccurrenceRow]:
        return read_occurrences(self.ledger)

    def debt(self, test_id: str) -> DebtRow | None:
        return read_debt(self.ledger, test_id)

    def due_items(self) -> list[DueRow]:
        items = read_due_items(self.ledger, now=datetime.now(UTC) + _DUE_HORIZON, limit=10_000)
        assert items is not None, 'the due list could not be read'
        return items

    def report(self, now: datetime | None = None) -> FlakeLedgerReport:
        """The operator report under the scene's live ``flake_ledger`` thresholds."""
        return build_configured_report(self.ledger, self.config.flake_ledger, now=now)

    def suppression_events(self) -> list[dict]:
        return self.event_store.fetch_events_by_type(EventType.merge_flake_suppressed)

    def escalations(self, category: str) -> list[Escalation]:
        """The pending escalations of *category*; never the whole queue, since the storm
        streak is process-global and may file during any row."""
        return [e for e in self.queue.get_pending() if e.category == category]
