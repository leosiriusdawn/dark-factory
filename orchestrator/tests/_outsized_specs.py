"""Verify specs whose JSON is larger than Linux lets one argv word be (task 15705)."""

from __future__ import annotations

import dataclasses
from pathlib import Path

from _task_verify_fixtures import task_verify_spec

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.narrow_gate_class import GateClassification, MergeGateResolution
from orchestrator.narrow_gate_plan import NarrowGateDecision
from orchestrator.narrow_gate_wire import NarrowGateWire
from orchestrator.task_selector import TaskSelectorInput
from orchestrator.task_verify_spec import TaskVerifySpec
from orchestrator.verify_cmd import parse_config_command
from orchestrator.verify_plan import PlannedRun, ScopeKind, VerifyPlan
from orchestrator.verify_runner import MergeVerifySpec, build_merge_verify_spec
from orchestrator.verify_selection import SelectorMode

#: Linux's MAX_ARG_STRLEN: execve refuses an argv word of this many bytes or more with E2BIG.
MAX_ARG_STRLEN = 131_072


def outsized_task_spec(sha: str, test_command: str) -> TaskVerifySpec:
    """A task spec running *test_command*, whose selector input names 4,000 hot test files."""
    selector = TaskSelectorInput(
        mode=SelectorMode.LOG, graph_sha=None, registry_sha='r' * 40, wf_days=28,
        new_files=frozenset(), fresh_modules=frozenset(), reachable=frozenset(), blanket={},
        hot=frozenset(f'orchestrator/tests/test_a_hot_module_{index:04d}.py' for index in range(4_000)),
    )
    return dataclasses.replace(task_verify_spec(sha, test_command), task_selector=selector)


def outsized_narrow_spec() -> MergeVerifySpec:
    """A docs-only merge spec carrying a narrow plan of 33 runs over 11 modules and 1,100 test targets."""
    prefixes = [f'package{index:02d}' for index in range(11)]
    slots = [(prefix, slot) for prefix in prefixes for slot in range(3)]
    runs = []
    for index, (prefix, slot) in enumerate(slots):
        scoped = tuple(
            f'{prefix}/tests/test_whole_tree_guard_family_{slot}_{case:04d}.py'
            for case in range(index, 1_100, len(slots))
        )
        runs.append(PlannedRun(
            prefix, parse_config_command(f'cd {prefix} && uv run pytest {" ".join(t.split("/", 1)[1] for t in scoped)}'),
            ScopeKind.FILE_SCOPED, f'pytest: docs_gate: the whole-tree guard family {slot}', scoped_targets=scoped,
        ))
    decision = NarrowGateDecision(GateClassification(MergeGateResolution.DOCS), VerifyPlan(runs=tuple(runs)), ('docs/x.md',))
    registry = [
        ModuleConfig(
            prefix=prefix, test_command=f'cd {prefix} && uv run pytest',
            lint_command=f'cd {prefix} && uv run ruff check', type_check_command=f'cd {prefix} && uv run pyright',
        )
        for prefix in prefixes
    ]
    spec = build_merge_verify_spec(OrchestratorConfig(project_root=Path('/repo')), [], ('docs/x.md',))
    return dataclasses.replace(spec, narrow_gate=NarrowGateWire.of(decision, registry))
