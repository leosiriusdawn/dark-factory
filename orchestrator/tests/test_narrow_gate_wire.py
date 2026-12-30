"""The wire form of a narrow merge-gate decision (task 14033, docs/narrow-merge-gate.md).

A remote verify host receives the narrow plan in ``MergeVerifySpec.narrow_gate``. These tests
drive ``orchestrator.narrow_gate_wire`` through its public codec: what is decoded on the remote
is the decision the dispatcher made, command for command.
"""
from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pytest
from _narrow_remote_host import COMMENTS_CHANGE, DOCS_CHANGE, seeded_decision

from orchestrator.config import ModuleConfig
from orchestrator.narrow_gate_class import (
    GateClassification,
    GateMiss,
    MergeGateResolution,
    MissReason,
)
from orchestrator.narrow_gate_plan import GLOBAL_FORM_PREFIX, NarrowGateDecision
from orchestrator.narrow_gate_wire import NarrowGateWire
from orchestrator.verify_cmd import parse_config_command, render
from orchestrator.verify_plan import PlannedRun, ScopeKind, ScreenNote, VerifyPlan
from orchestrator.verify_selection import (
    LegDisposition,
    LegSelection,
    SelectionReason,
    SelectorContext,
    SelectorMode,
    WouldFullReason,
)
from orchestrator.verify_spec_shared import VerifyCommand

pytestmark = pytest.mark.medium

_UNPLANNED = ModuleConfig(
    prefix='other', test_command='cd other && uv run pytest', lint_command='cd other && uv run ruff check',
)


def _over_the_wire(wire: NarrowGateWire) -> NarrowGateWire:
    return NarrowGateWire.from_dict(json.loads(json.dumps(wire.to_dict())))


@pytest.mark.asyncio
@pytest.mark.parametrize('change', [DOCS_CHANGE, COMMENTS_CHANGE], ids=['docs', 'comments'])
async def test_a_real_decision_survives_the_wire_with_the_modules_it_executes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: dict[str, str],
) -> None:
    seeded = await seeded_decision(tmp_path, monkeypatch, change)
    registry = [*seeded.config.module_configs_or_empty.values(), _UNPLANNED]

    wire = NarrowGateWire.of(seeded.decision, registry)
    decoded = _over_the_wire(wire)

    assert decoded == wire
    assert decoded.decision() == seeded.decision
    assert decoded.modules == (VerifyCommand.from_module_config(seeded.config.module_configs_or_empty['pkg']),)


@pytest.mark.asyncio
async def test_the_comments_decision_keeps_its_file_scoped_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    seeded = await seeded_decision(tmp_path, monkeypatch, COMMENTS_CHANGE)
    assert seeded.decision.resolution is MergeGateResolution.COMMENTS
    assert seeded.decision.plan is not None

    decoded = _over_the_wire(NarrowGateWire.of(seeded.decision, list(seeded.config.module_configs_or_empty.values())))

    assert [render(run.cmd) for run in decoded.plan.runs if run.cmd is not None] == [
        render(run.cmd) for run in seeded.decision.plan.runs if run.cmd is not None
    ]
    assert any(run.scope_kind is ScopeKind.FILE_SCOPED and run.reason.startswith('lint:') for run in decoded.plan.runs)


def _every_shape_plan() -> VerifyPlan:
    npx = parse_config_command('npx pyright@1.1.408 pkg/src/pkg/mod.py')
    assert npx.tool_version == '1.1.408'
    chain = parse_config_command('cd a && uv run pytest tests && cd ../b && uv run pytest tests')
    assert chain.raw is not None
    return VerifyPlan(
        runs=(
            PlannedRun('pkg', npx, ScopeKind.FILE_SCOPED, 'pyright: comments_gate: one', scoped_targets=('pkg/src/pkg/mod.py',)),
            PlannedRun('pkg', chain, ScopeKind.FULL_SUITE, 'pytest: docs_gate: chain'),
            PlannedRun('pkg', None, ScopeKind.SKIPPED, 'lint: docs_gate: nothing'),
            PlannedRun(
                'pkg', parse_config_command('cd pkg && uv run pytest tests/test_a.py tests/test_b.py'),
                ScopeKind.FILE_SCOPED, 'pytest: kept',
                scoped_targets=('pkg/tests/test_a.py', 'pkg/tests/test_b.py'),
                kept_by=(('pkg/tests/test_b.py', SelectionReason.WINDOW_KEPT),),
            ),
            PlannedRun(
                'lib', parse_config_command('cd lib && uv run pytest --ignore=tests/test_c.py'),
                ScopeKind.SCHEDULED, 'pytest: scheduled',
                excluded_targets=('lib/tests/test_c.py',), trimmed_exclusions=3,
            ),
            PlannedRun(
                'env', parse_config_command('FOO=1 uv run --project env pytest -x'),
                ScopeKind.FULL_SUITE, 'pytest: env',
            ),
        ),
        needs_pipeline_guard_check=True,
        screen_notes=(ScreenNote('check-a', 'could not run'),),
        selector=SelectorContext(
            'task-c1-v1', SelectorMode.LOG, 'g' * 40, 'r' * 64, 28,
            (LegSelection('pkg', LegDisposition.RAN_FULL),), {'pkg': WouldFullReason.PLAN_FULL},
        ),
    )


def test_every_plan_shape_round_trips_losslessly() -> None:
    plan = _every_shape_plan()
    decision = NarrowGateDecision(GateClassification(MergeGateResolution.COMMENTS), plan, ('pkg/src/pkg/mod.py',))

    decoded = _over_the_wire(NarrowGateWire.of(decision, [])).decision()

    assert decoded == decision
    assert decoded.plan is not None
    for original, back in zip(plan.runs, decoded.plan.runs, strict=True):
        assert (render(back.cmd) if back.cmd else None) == (render(original.cmd) if original.cmd else None)
        assert back.kept_by == original.kept_by
        assert all(isinstance(reason, SelectionReason) for _target, reason in back.kept_by)
    assert decoded.plan.runs[0].cmd is not None and decoded.plan.runs[0].cmd.tool_version == '1.1.408'


def test_a_global_form_decision_carries_no_modules() -> None:
    plan = VerifyPlan(runs=(
        PlannedRun(GLOBAL_FORM_PREFIX, parse_config_command('make docs-check'), ScopeKind.FULL_SUITE, 'pytest: docs_gate: declared'),
    ))
    decision = NarrowGateDecision(GateClassification(MergeGateResolution.DOCS), plan, ('docs/x.md',))

    wire = NarrowGateWire.of(decision, [])

    assert wire.modules == ()
    assert _over_the_wire(wire).decision() == decision


def test_a_full_gate_decision_has_no_wire_form() -> None:
    with pytest.raises(ValueError, match='full_gate'):
        NarrowGateWire.of(NarrowGateDecision.full(GateMiss(MissReason.CODE_CHANGED)), [])


def test_the_wire_carries_every_field_of_a_plan_and_its_runs() -> None:
    # PlannedRun and VerifyPlan are encoded field by field: a field added to either class must be
    # carried, or the remote decodes its default and its plan hash no longer matches the one sent.
    record = NarrowGateWire.of(
        NarrowGateDecision(GateClassification(MergeGateResolution.COMMENTS), _every_shape_plan(), ('pkg/x.py',)), [],
    ).to_dict()

    assert set(record['plan']) == {field.name for field in dataclasses.fields(VerifyPlan)}
    for run in record['plan']['runs']:
        assert set(run) == {field.name for field in dataclasses.fields(PlannedRun)}


@pytest.mark.parametrize('where', ['plan', 'run', 'cmd'])
def test_a_wire_field_the_class_lacks_is_refused(where: str) -> None:
    record = NarrowGateWire.of(
        NarrowGateDecision(GateClassification(MergeGateResolution.COMMENTS), _every_shape_plan(), ('pkg/x.py',)), [],
    ).to_dict()
    target = {
        'plan': record['plan'], 'run': record['plan']['runs'][0], 'cmd': record['plan']['runs'][0]['cmd'],
    }[where]
    target['from_the_future'] = 1

    with pytest.raises(ValueError, match='from_the_future'):
        NarrowGateWire.from_dict(record)
