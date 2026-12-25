"""A remote verify host runs exactly the narrow plan it was sent (task 14033, docs/narrow-merge-gate.md).

Driven through a real ``RemoteRunner`` whose ssh ``verify-merge`` is answered by
``_narrow_remote_host.NarrowRemoteHost``: the shipped ``--spec`` is decoded and run with
``verify_runner.run_merge_verify_on_worktree`` on a checkout of the pushed sha.
"""
from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

import pytest
from _narrow_remote_host import (
    DOCS_CHANGE,
    RUNNABLE_GUARD,
    RUNNABLE_MODULE,
    NarrowRemoteHost,
    SeededDecision,
    evidenced_verdict,
    seeded_decision,
)
from _verify_cache_fixtures import MARKERS_ENV, put_pytest_on_path

from orchestrator.config import OrchestratorConfig
from orchestrator.leg_timings import JunitReportRef
from orchestrator.narrow_gate_class import MergeGateResolution
from orchestrator.narrow_gate_plan import NarrowGateDecision
from orchestrator.narrow_gate_wire import NarrowGateWire
from orchestrator.verify import VerifyResult
from orchestrator.verify_plan import ScopeKind
from orchestrator.verify_runner import MergeVerifySpec, build_merge_verify_spec

pytestmark = pytest.mark.medium


class _ScopedRecorder:
    """A scoped verify recording the config and narrow decision it was handed; answers as the executor
    would, with a narrow verdict's per-command evidence."""

    def __init__(self) -> None:
        self.configs: list[OrchestratorConfig] = []
        self.decisions: list[NarrowGateDecision | None] = []

    async def __call__(self, worktree: Path, config: OrchestratorConfig, *_args: Any, **options: Any) -> VerifyResult:
        decision = options.get('narrow_gate')
        self.configs.append(config)
        self.decisions.append(decision)
        if decision is not None:
            # The remote rebuilds case_timings from the junit its legs wrote, so the pytest leg writes one.
            junit = worktree / 'pkg-junit.xml'
            junit.write_text(
                '<testsuites><testsuite name="pytest">'
                '<testcase classname="pkg.tests.test_guard" name="test_guard" time="0.25"/>'
                '</testsuite></testsuites>'
            )
            verdict = evidenced_verdict(NarrowGateWire.of(decision, []))
            return dataclasses.replace(verdict, junit_reports=(JunitReportRef(junit, 'pkg', None),))
        return VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='ok',
            failing_test_ids=[], skipped_test_ids=[],
        )


async def _no_unscoped_gate(*_args: Any, **_options: Any) -> Any:
    raise AssertionError('a narrow verify runs no unscoped type-check gate')


def _docs_only_spec(seeded: SeededDecision) -> tuple[MergeVerifySpec, NarrowGateWire]:
    """The spec a docs-only task ships: no module of its own, the narrow plan in narrow_gate."""
    wire = NarrowGateWire.of(seeded.decision, list(seeded.config.module_configs_or_empty.values()))
    spec = build_merge_verify_spec(seeded.config, [], tuple(seeded.decision.changed_paths))
    assert spec.verify_commands == ()
    return dataclasses.replace(spec, narrow_gate=wire), wire


@pytest.mark.asyncio
async def test_a_docs_only_spec_runs_the_wire_plan_over_the_wire_registry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    seeded = await seeded_decision(tmp_path, monkeypatch, DOCS_CHANGE)
    spec, wire = _docs_only_spec(seeded)
    recorder = _ScopedRecorder()
    host = NarrowRemoteHost(seeded.repo, seeded.config, run_scoped=recorder, run_unscoped=_no_unscoped_gate)

    await host.runner.run_merge_verify(seeded.merge_sha, spec)

    [decision] = recorder.decisions
    assert decision == wire.decision()
    [config] = recorder.configs
    assert set(config.module_configs_or_empty) == {module.prefix for module in wire.modules} == {'pkg'}


@pytest.mark.asyncio
async def test_the_remote_executes_exactly_the_planned_commands_and_writes_junit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    markers = tmp_path / 'markers'
    seeded = await seeded_decision(tmp_path, monkeypatch, DOCS_CHANGE, module={
        **RUNNABLE_MODULE,
        # Outside the whole-tree guard family: the full gate would run it, the docs plan must not.
        'pkg/tests/test_plain.py': (
            f"import os\n\n\ndef test_plain():\n    open(os.environ['{MARKERS_ENV}'], 'a').write('plain\\n')\n"
        ),
    })
    put_pytest_on_path(tmp_path, monkeypatch)
    monkeypatch.setenv(MARKERS_ENV, str(markers))
    plan = seeded.decision.plan
    assert plan is not None
    [pytest_run] = [run for run in plan.runs if run.cmd is not None]
    assert pytest_run.scoped_targets == (RUNNABLE_GUARD,)
    spec, _wire = _docs_only_spec(seeded)
    host = NarrowRemoteHost(seeded.repo, seeded.config, run_unscoped=_no_unscoped_gate)

    await host.runner.run_merge_verify(seeded.merge_sha, spec)

    [verdict] = host.verdicts
    assert verdict.passed, verdict.summary
    assert verdict.narrow_gate is MergeGateResolution.DOCS
    assert verdict.plan == plan.to_dict()
    assert not markers.exists(), 'a test outside the planned command ran'
    [timings] = [leg for leg in verdict.case_timings or () if leg.module_prefix == 'pkg']
    assert len(timings.table.cases) + timings.table.rows_below_floor == 1


def _with_a_missing_target(decision: NarrowGateDecision) -> NarrowGateDecision:
    assert decision.plan is not None
    runs = tuple(
        dataclasses.replace(run, scoped_targets=(*run.scoped_targets, 'pkg/tests/test_gone.py'))
        if run.scope_kind is ScopeKind.FILE_SCOPED else run
        for run in decision.plan.runs
    )
    return dataclasses.replace(decision, plan=dataclasses.replace(decision.plan, runs=runs))


@pytest.mark.asyncio
@pytest.mark.parametrize('miss', ['target_absent', 'head_is_not_the_merge'])
async def test_a_remote_whose_checkout_lacks_the_evidence_runs_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, miss: str,
) -> None:
    seeded = await seeded_decision(tmp_path, monkeypatch, DOCS_CHANGE)
    registry = list(seeded.config.module_configs_or_empty.values())
    spec, wire = _docs_only_spec(seeded)
    if miss == 'target_absent':
        wire = NarrowGateWire.of(_with_a_missing_target(seeded.decision), registry)
        spec = dataclasses.replace(spec, narrow_gate=wire)
    recorder = _ScopedRecorder()
    host = NarrowRemoteHost(
        seeded.repo, seeded.config, run_scoped=recorder, run_unscoped=_no_unscoped_gate,
        checkout_sha=seeded.base_sha if miss == 'head_is_not_the_merge' else None,
    )

    verdict = await host.verify_on_checkout(spec, seeded.merge_sha)

    assert recorder.decisions == []
    assert not verdict.passed
    assert verdict.narrow_gate is None
    assert 'narrow gate evidence absent' in verdict.summary
    assert ('pkg/tests/test_gone.py' if miss == 'target_absent' else seeded.merge_sha) in verdict.summary
