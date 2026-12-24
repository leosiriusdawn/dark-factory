"""Guard: nothing reads the result of an ``update_task`` call (task 9191, PRD contract C2).

``Scheduler.update_task`` returns None and raises ``MetadataWriteFailed`` when
a write does not land. A caller that reads its result, by testing it, binding
it or handing the un-awaited call to ``asyncio.gather``, reads a value that
carries nothing: every write looks failed, or a refusal looks landed. The one
allowed shape is ``await <...>.update_task(...)`` as a statement of its own.

AST, not text grep: the allowed shape is a property of the call's parent nodes.

What it cannot see: a read through a callable alias of ``update_task``, such as
``recut_ruling``'s ``persist`` ``functools.partial`` and the injected
``TaskMetadataWriter``, ``MarkerWriter`` and ``skew_tripwire`` ``update_task``
callables. A green run is no proof that those have no reader; what closes them
is their ``-> None`` / ``Awaitable[None]`` typing.
"""

from __future__ import annotations

import ast
import functools
from pathlib import Path

import pytest
from _tree_scan import (
    ORCHESTRATOR_SRC_DIR,
    REPO_ROOT,
    TREE_PASS_XDIST_GROUP,
    ParsedModule,
    TreeAnalysis,
    TreePass,
    python_files,
)

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]

_METHOD = 'update_task'
_SEEDED = Path(__file__).parent / 'fixtures' / 'update_task_result_read_seeded.py'

Offender = tuple[str, int]


def _names_update_task(call: ast.Call) -> bool:
    func = call.func
    if isinstance(func, ast.Attribute):
        return func.attr == _METHOD
    return isinstance(func, ast.Name) and func.id == _METHOD


def _awaited_as_a_statement(tree: ast.Module) -> frozenset[int]:
    """``id`` of every call that is the operand of an ``await`` standing alone as a statement."""
    return frozenset(
        id(node.value.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Await)
        and isinstance(node.value.value, ast.Call)
    )


class _ResultReads(ast.NodeVisitor):
    def __init__(self, allowed: frozenset[int]) -> None:
        self._allowed = allowed
        self._scope: list[str] = []
        self.offenders: list[Offender] = []

    def _visit_scope(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> None:
        self._scope.append(node.name)
        self.generic_visit(node)
        self._scope.pop()

    visit_FunctionDef = _visit_scope
    visit_AsyncFunctionDef = _visit_scope
    visit_ClassDef = _visit_scope

    def visit_Call(self, node: ast.Call) -> None:
        if _names_update_task(node) and id(node) not in self._allowed:
            self.offenders.append(('.'.join(self._scope) or '<module>', node.lineno))
        self.generic_visit(node)


def result_reads(tree: ast.Module) -> tuple[Offender, ...]:
    """``(enclosing qualname, line)`` of every ``update_task`` call not awaited as a statement."""
    visitor = _ResultReads(_awaited_as_a_statement(tree))
    visitor.visit(tree)
    return tuple(visitor.offenders)


def _module_result_reads(module: ParsedModule) -> tuple[Offender, ...]:
    if not module.may_name(_METHOD):
        return ()
    return result_reads(module.tree)


ANALYSIS = TreeAnalysis(
    name=Path(__file__).stem,
    files=functools.partial(python_files, ORCHESTRATOR_SRC_DIR.parent, REPO_ROOT / 'escalation' / 'src'),
    extract=_module_result_reads,
)
TREE_ANALYSES = (ANALYSIS,)


def test_the_detector_flags_exactly_the_seeded_reads():
    offenders = result_reads(ast.parse(_SEEDED.read_text(), filename=str(_SEEDED)))

    assert [name for name, _line in offenders] == ['reads_the_result', 'gathers_the_result']


def test_no_update_task_result_is_read(tree_pass: TreePass):
    """Every ``update_task`` call in orchestrator/src and escalation/src is a bare awaited statement."""
    facts = tree_pass.facts(ANALYSIS)
    assert facts, 'the analysis scanned no files: the guard would pass vacuously'

    found = [
        f'{path}::{name} (line {line})'
        for path, offenders in facts.items()
        for name, line in offenders
    ]
    assert not found, (
        'update_task returns None and raises MetadataWriteFailed when a write does not '
        'land; await it as a statement and catch the exception instead of reading its '
        'result:\n  ' + '\n  '.join(found)
    )
