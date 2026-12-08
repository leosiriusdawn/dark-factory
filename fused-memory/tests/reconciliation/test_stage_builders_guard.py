"""Only ``reconciliation/stage_builders.py`` may construct, configure or run a reconciliation stage in these tests.

One helper makes a stage interface change a one-file edit
(plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md
γ0). The module set is discovered, not hand-listed, and the check is AST-based,
so prose naming a stage or its inputs cannot trip it.
"""

from __future__ import annotations

import ast
import enum
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import MappingProxyType

import pytest
from _ast_guard import parse_python_module
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

from reconciliation.stage_builders import PIPELINE_STAGES

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

TESTS_ROOT = Path(__file__).resolve().parent.parent
SELF = Path(__file__).resolve()
HELPER = 'reconciliation/stage_builders.py'

STAGE_CLASSES = frozenset({'BaseStage', 'MemoryConsolidator', 'TaskKnowledgeSync', 'IntegrityCheck'})
STAGE_INPUTS = frozenset().union(
    *(entry.harness_set_inputs for entry in PIPELINE_STAGES.values()),
    {'known_projects', '_escalation_url', '_escalation_queue', '_current_run_id'},
)
# Same-named attributes of TierConfig, ReconReportState and ReconciliationHarness, not of a stage.
NON_STAGE_WRITES = frozenset({
    ('tier', 'episode_limit'),
    ('tier', 'memory_limit'),
    ('state', 'known_projects'),
    ('harness', '_escalation_url'),
    ('harness', '_escalation_queue'),
})
_PREFILTER_TOKENS = (*STAGE_CLASSES, *STAGE_INPUTS, 'assemble_payload', '.run(')


class Rule(enum.Enum):
    construct = 'construct'
    write = 'write'
    assemble = 'assemble'
    run = 'run'


@dataclass(frozen=True, order=True)
class Site:
    path: str
    line: int
    rule: Rule

    def __str__(self) -> str:
        return f'{self.path}:{self.line} {self.rule.value}'


# Temporary migration scaffolding (task 9788): each test step removes a group, each impl step migrates it.
_NOT_YET_MIGRATED: Mapping[str, frozenset[Rule]] = MappingProxyType({
    'reconciliation/consolidator_fixtures.py': frozenset({Rule.construct, Rule.write}),
    'reconciliation/stage_fixtures.py': frozenset({Rule.construct, Rule.write}),
    'reconciliation/test_assemble_payload_snapshot_filter.py': frozenset({Rule.write}),
    'reconciliation/test_base_stage_cutover.py': frozenset({Rule.construct}),
    'reconciliation/test_cutover_end_to_end.py': frozenset({Rule.construct}),
    'reconciliation/test_degenerate_lock_busy_streak.py': frozenset({Rule.write}),
    'reconciliation/test_episode_freshness_cursor.py': frozenset({Rule.construct, Rule.write}),
    'reconciliation/test_flag_dedup_project_qualified_marker.py': frozenset({Rule.write}),
    'reconciliation/test_harness_prefix_resolver_wiring.py': frozenset({Rule.write}),
    'reconciliation/test_integrity_check_dangling_citation_scan.py': frozenset({Rule.construct}),
    'reconciliation/test_known_projects_section.py': frozenset({Rule.construct}),
    'reconciliation/test_live_workflow_section.py': frozenset({Rule.write}),
    'reconciliation/test_orphaned_recon_escalation_sweep.py': frozenset({Rule.construct, Rule.write}),
    'reconciliation/test_overreach_flags_section.py': frozenset({Rule.write}),
    'reconciliation/test_parked_queue_warnings.py': frozenset({Rule.write}),
    'reconciliation/test_recon_prompt_consistency.py': frozenset({Rule.construct, Rule.write}),
    'reconciliation/test_recon_stage_escalation_read_boundary.py': frozenset({Rule.write}),
    'reconciliation/test_stage1.py': frozenset({Rule.construct, Rule.write, Rule.assemble, Rule.run}),
    'reconciliation/test_stage1_assembled_budget.py': frozenset({Rule.write}),
    'reconciliation/test_stage1_auto_consolidation_wiring.py': frozenset({Rule.write}),
    'reconciliation/test_stage1_child_memories.py': frozenset({Rule.write}),
    'reconciliation/test_stage1_payload_section_parity.py': frozenset({Rule.write}),
    'reconciliation/test_stage1_run_failure_isolation.py': frozenset({Rule.write}),
    'reconciliation/test_stage1_unlanded_path_wiring.py': frozenset({Rule.write}),
    'reconciliation/test_stage2_flag_carry_forward.py': frozenset({Rule.construct}),
    'reconciliation/test_stage2_recon_report_channel.py': frozenset({Rule.construct, Rule.write}),
    'reconciliation/test_stage_agent_outcome.py': frozenset({Rule.construct}),
    'reconciliation/test_standing_decision_growth_sweep.py': frozenset({Rule.construct, Rule.write}),
    'reconciliation/test_task_count_snapshot_retired.py': frozenset({Rule.construct}),
    'reconciliation/test_task_knowledge_sync_citation_verify.py': frozenset({Rule.construct, Rule.write}),
    'test_auto_consolidation_e2e.py': frozenset({Rule.write}),
    'test_harness.py': frozenset({Rule.construct, Rule.write}),
    'test_recon_amend_tool_advertisement.py': frozenset({Rule.construct}),
    'test_recon_gate_closure_guidance.py': frozenset({Rule.construct, Rule.write}),
    'test_stage2_stats_audit.py': frozenset({Rule.construct}),
    'test_stage2_tasks_created_accounting.py': frozenset({Rule.construct}),
    'test_stages.py': frozenset({Rule.construct, Rule.write, Rule.assemble, Rule.run}),
})


def _terminal_name(node: ast.expr) -> str | None:
    while True:
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Attribute):
            return node.attr
        if isinstance(node, ast.Subscript):
            node = node.value
        elif isinstance(node, ast.Call):
            node = node.func
        else:
            return None


def _stage_class_names(tree: ast.Module) -> frozenset[str]:
    names = set(STAGE_CLASSES)
    classes = [node for node in ast.walk(tree) if isinstance(node, ast.ClassDef)]
    grew = True
    while grew:
        grew = False
        for cls in classes:
            if cls.name not in names and any(_terminal_name(base) in names for base in cls.bases):
                names.add(cls.name)
                grew = True
    return frozenset(names)


def _attribute_targets(target: ast.expr) -> Iterator[ast.Attribute]:
    if isinstance(target, (ast.Tuple, ast.List)):
        for element in target.elts:
            yield from _attribute_targets(element)
    elif isinstance(target, ast.Starred):
        yield from _attribute_targets(target.value)
    elif isinstance(target, ast.Attribute):
        yield target


def _writes_stage_input(receiver: ast.expr, attr: str) -> bool:
    return attr in STAGE_INPUTS and (_terminal_name(receiver), attr) not in NON_STAGE_WRITES


def _assignment_targets(node: ast.AST) -> list[ast.expr]:
    if isinstance(node, ast.Assign):
        return node.targets
    if isinstance(node, ast.AugAssign) or (isinstance(node, ast.AnnAssign) and node.value is not None):
        return [node.target]
    return []


def _is_named_attribute_set(call: ast.Call) -> bool:
    """``setattr(recv, '<name>', v)``, ``<x>.setattr(recv, '<name>', v)`` or ``patch.object(recv, '<name>', ...)``."""
    func = call.func
    named_setter = (isinstance(func, ast.Name) and func.id == 'setattr') or (
        isinstance(func, ast.Attribute)
        and (func.attr == 'setattr' or (func.attr == 'object' and _terminal_name(func.value) == 'patch'))
    )
    if not named_setter or len(call.args) < 2:
        return False
    receiver, key = call.args[0], call.args[1]
    return (
        not isinstance(receiver, ast.Constant)
        and isinstance(key, ast.Constant)
        and isinstance(key.value, str)
        and _writes_stage_input(receiver, key.value)
    )


def _call_rules(call: ast.Call, stage_classes: frozenset[str]) -> Iterator[Rule]:
    func = call.func
    if isinstance(func, ast.Name) and func.id in stage_classes:
        yield Rule.construct
    elif isinstance(func, ast.Attribute):
        if func.attr in stage_classes or (func.attr == '__new__' and _terminal_name(func.value) in stage_classes):
            yield Rule.construct
        elif func.attr == 'assemble_payload':
            yield Rule.assemble
        elif func.attr == 'run' and (_terminal_name(func.value) or '').startswith('stage'):
            yield Rule.run
    if _is_named_attribute_set(call):
        yield Rule.write


def stage_handling_sites(tree: ast.Module, path: str = '<snippet>') -> list[Site]:
    stage_classes = _stage_class_names(tree)
    sites: list[Site] = []
    for node in ast.walk(tree):
        for target in _assignment_targets(node):
            sites.extend(
                Site(path, node.lineno, Rule.write)
                for attribute in _attribute_targets(target)
                if _writes_stage_input(attribute.value, attribute.attr)
            )
        if isinstance(node, ast.Call):
            sites.extend(Site(path, node.lineno, rule) for rule in _call_rules(node, stage_classes))
    return sorted(sites)


@cache
def _discover_sites() -> tuple[Site, ...]:
    found: list[Site] = []
    for path in sorted(TESTS_ROOT.glob('**/*.py')):
        if path.resolve() == SELF:
            continue
        if not any(token in path.read_text() for token in _PREFILTER_TOKENS):
            continue
        found.extend(stage_handling_sites(parse_python_module(path), path.relative_to(TESTS_ROOT).as_posix()))
    return tuple(found)


def _rules_of(source: str) -> set[Rule]:
    return {site.rule for site in stage_handling_sites(ast.parse(source))}


@pytest.mark.parametrize(
    ('source', 'rule'),
    [
        ('MemoryConsolidator(StageId.memory_consolidator, **deps)', Rule.construct),
        ('stages.TaskKnowledgeSync(StageId.task_knowledge_sync, **deps)', Rule.construct),
        ('BaseStage(StageId.memory_consolidator, **deps)', Rule.construct),
        ('TaskKnowledgeSync.__new__(TaskKnowledgeSync)', Rule.construct),
        ('class _S(BaseStage):\n    pass\n\n_S(stage_id, **deps)', Rule.construct),
        ('class _S(IntegrityCheck):\n    pass\n\nclass _T(_S):\n    pass\n\n_T(stage_id, **deps)', Rule.construct),
        ('stage.filtered_task_tree = tree', Rule.write),
        ('self.stage.remediation_mode = True', Rule.write),
        ('stage.memory, stage.episode_limit = m, 5', Rule.write),
        ('stage.memory_limit += 1', Rule.write),
        ('stage.index_health: dict = {}', Rule.write),
        ("setattr(stage, 'known_projects', {})", Rule.write),
        ("monkeypatch.setattr(stage, '_escalation_queue', queue)", Rule.write),
        ("patch.object(stage, '_current_run_id', 'r')", Rule.write),
        ("mock.patch.object(stage, '_escalation_url', 'u')", Rule.write),
        ('stage._current_run_id = run_id', Rule.write),
        ('await stage.assemble_payload([], watermark, [])', Rule.assemble),
        ('await self.assemble_payload([], watermark, [])', Rule.assemble),
        ("await stage.run([], watermark, [], 'r')", Rule.run),
        ("await self.stage.run([], watermark, [], 'r')", Rule.run),
        ("await stages[0].run([], watermark, [], 'r')", Rule.run),
        ("await stage1.run([], watermark, [], 'r')", Rule.run),
    ],
)
def test_each_forbidden_shape_yields_its_rule(source, rule):
    assert _rules_of(source) == {rule}


@pytest.mark.parametrize(
    'source',
    [
        'isinstance(stage, MemoryConsolidator)',
        "patch.object(MemoryConsolidator, 'run', fake_run)",
        'tier.episode_limit = 5',
        'self.tier.memory_limit = 10',
        'state.known_projects = {}',
        'harness._escalation_url = url',
        'harness._escalation_queue = queue',
        'await iterator.run(page)',
        'build_stage(MemoryConsolidator, deps, filtered_task_tree=tree)',
        "await run_stage(stage, [], watermark, [], run_id='r')",
        "await assemble(stage, [], watermark, [], run_id='r')",
        'set_stage_inputs(stage, episode_limit=0)',
        'stage.memory.x = 1',
        'stage.scope = scope',
        '"""Never write ``stage.filtered_task_tree = x`` by hand."""',
        "monkeypatch.setattr('fused_memory.x', 'known_projects')",
    ],
)
def test_each_allowed_shape_yields_nothing(source):
    assert _rules_of(source) == set()


def test_discovery_finds_the_shared_helper():
    helper_rules = {site.rule for site in _discover_sites() if site.path == HELPER}
    assert {Rule.write, Rule.assemble, Rule.run} <= helper_rules, (
        f'discovery finds {sorted(rule.value for rule in helper_rules) or "nothing"} in {HELPER}, which '
        f'writes, assembles and runs a stage. The discriminator has gone stale; fix it, and do NOT weaken '
        f'this floor, or the guard below silently checks nothing.'
    )


def test_only_the_shared_helper_handles_a_stage():
    offenders = sorted(
        site
        for site in _discover_sites()
        if site.path != HELPER and site.rule not in _NOT_YET_MIGRATED.get(site.path, frozenset())
    )
    assert not offenders, (
        'These sites construct, configure or run a reconciliation stage directly:\n'
        + '\n'.join(f'  {site}' for site in offenders)
        + '\nUse reconciliation.stage_builders: build_stage / set_stage_inputs / run_stage / assemble.'
    )
