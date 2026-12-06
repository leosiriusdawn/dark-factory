"""The auto skill's cancel-children residue recipe promotes, as written.

Task 12874, INV-10 tier 1 (docs/legibility/design-invariants.md). The one
fenced block in skills/escalation-watcher-auto/SKILL.md that opens with
``is_residue = ...`` is parsed and RUN: its predicate is evaluated over the
rows a live server returns for the drain's FULL level-1 read, and its
``mcp__escalation__promote_to_l2`` call is sent over HTTP under the watcher's
capability headers. A residue record is one per cancelled parent whose
children were never dispositioned; closing it, or folding it into a cluster
another resolution closes, leaves those children undecided. So the recipe
must mint a 1-member L2 per parent and leave the record pending at L1, for an
``info`` record as much as a ``blocking`` one.
"""

from __future__ import annotations

import ast
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeGuard

import pytest
from _escalation_http import escalation_http_call, escalation_http_rows
from _escalation_seed import seed_escalation
from shared.cancel_dispositions import ChildRelation, ChildRow, rows_to_json
from shared.task_statuses import TaskStatus

from escalation.models import Escalation
from escalation.queue import EscalationQueue

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_SKILL = Path(__file__).resolve().parents[2] / 'skills' / 'escalation-watcher-auto' / 'SKILL.md'
_PREDICATE = 'is_residue'
_PROMOTE = 'mcp__escalation__promote_to_l2'
_WATCHER_HEADERS = {'levels': '0,1', 'identity': 'orchestrator-escalation-watcher-auto'}
_EVAL_BUILTINS = {'str': str, 'len': len, 'bool': bool, 'sorted': sorted}
_PARENT = '91001'
_OTHER_PARENT = '91002'


@dataclass(frozen=True)
class _Recipe:
    line: int
    predicate: ast.expr
    promote_kwargs: dict[str, ast.expr]

    def is_residue(self, row: dict[str, Any]) -> Any:
        return _evaluate(self.predicate, row)

    def promote_kwargs_for(self, row: dict[str, Any]) -> dict[str, Any]:
        return {name: _evaluate(node, row) for name, node in self.promote_kwargs.items()}


def _evaluate(node: ast.expr, row: dict[str, Any]) -> Any:
    code = compile(ast.Expression(body=node), str(_SKILL), 'eval')
    return eval(code, {'__builtins__': _EVAL_BUILTINS, 'esc': row})


def _fenced_blocks(text: str) -> list[tuple[int, str]]:
    """(first body line number, dedented body) of every fenced block, indented or not."""
    blocks: list[tuple[int, str]] = []
    fence, body, start = '', [], 0
    for number, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if fence:
            if stripped == fence:
                blocks.append((start, textwrap.dedent('\n'.join(body))))
                fence = ''
            else:
                body.append(line)
        elif stripped.startswith('```'):
            fence, body, start = stripped[:len(stripped) - len(stripped.lstrip('`'))], [], number + 1
    assert not fence, f'{_SKILL.name}: a fence opened before line {start} never closes'
    return blocks


def _python_module(source: str) -> ast.Module | None:
    try:
        return ast.parse(source)
    except SyntaxError:
        return None


def _assigns(statement: ast.stmt, name: str) -> TypeGuard[ast.Assign]:
    return (
        isinstance(statement, ast.Assign)
        and len(statement.targets) == 1
        and isinstance(statement.targets[0], ast.Name)
        and statement.targets[0].id == name
    )


def _recipe() -> _Recipe:
    candidates = [
        (start, module)
        for start, source in _fenced_blocks(_SKILL.read_text(encoding='utf-8'))
        if (module := _python_module(source)) is not None and module.body and _assigns(module.body[0], _PREDICATE)
    ]
    assert len(candidates) == 1, (
        f'{_SKILL.name}: want exactly one fenced block opening with `{_PREDICATE} = ...`, found '
        f'{len(candidates)} (body lines {[start for start, _ in candidates]})'
    )
    start, module = candidates[0]
    where = f'{_SKILL.name} block at line {start}'
    assert len(module.body) == 2, f'{where}: want exactly two statements, found {len(module.body)}'
    predicate, promote = module.body
    assert _assigns(predicate, _PREDICATE) and _assigns(promote, 'result'), (
        f'{where}: the second statement is not `result = ...`'
    )
    call = promote.value
    assert isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == _PROMOTE, (
        f'{where}: `result` is not assigned a {_PROMOTE}(...) call'
    )
    assert not call.args, f'{where}: positional arguments; every argument must be a keyword'
    assert all(keyword.arg is not None for keyword in call.keywords), f'{where}: a **mapping splat'
    return _Recipe(start, predicate.value, {keyword.arg: keyword.value for keyword in call.keywords if keyword.arg})


@pytest.fixture
def recipe() -> _Recipe:
    return _recipe()


@pytest.fixture
def served(tmp_path: Path, serve_escalation_mcp) -> tuple[str, EscalationQueue]:
    base_url, _port, queue = serve_escalation_mcp(tmp_path / 'escalations')
    return base_url, queue


def _live_child(task_id: int, relation: ChildRelation) -> ChildRow:
    return ChildRow(
        id=task_id,
        project_id='dark_factory',
        title=f'live child {task_id}',
        status=TaskStatus.PENDING,
        relation=relation,
        declared_files_total=0,
        declared_files_missing_from_main=(),
        declared_files_missing_from_main_total=0,
        depends_on_superseder=False,
        named_superseder=False,
        has_live_children=False,
    )


def _seed_residue(queue: EscalationQueue, parent: str, *, severity: str = 'blocking') -> Escalation:
    first_child = int(parent) * 10
    return seed_escalation(
        queue,
        level=1,
        task_id=parent,
        agent_role='reconciliation',
        category='scope_violation',
        severity=severity,
        summary=f'cancelled task {parent} left live children undispositioned',
        detail=f'Task {parent} is cancelled and its children were never dispositioned.',
        suggested_action=f'/cancel-with-children {parent} --late',
        cancel_children=rows_to_json([
            _live_child(first_child + 1, ChildRelation.SPAWNED_FROM),
            _live_child(first_child + 2, ChildRelation.DEPENDENT),
        ]),
    )


async def _drain(base_url: str) -> dict[str, dict[str, Any]]:
    rows = await escalation_http_rows(base_url, 'get_pending_escalations', **_WATCHER_HEADERS, level=1)
    return {row['id']: row for row in rows}


async def _promote(base_url: str, recipe: _Recipe, row: dict[str, Any]) -> dict[str, Any]:
    return await escalation_http_call(
        base_url, 'promote_to_l2', **_WATCHER_HEADERS, **recipe.promote_kwargs_for(row),
    )


async def test_the_predicate_matches_a_residue_row_and_no_ordinary_scope_violation(served, recipe):
    base_url, queue = served
    residue = _seed_residue(queue, _PARENT)
    ordinary = seed_escalation(queue, level=1, task_id='91003', category='scope_violation')

    rows = await _drain(base_url)

    assert recipe.is_residue(rows[residue.id]) is True
    assert recipe.is_residue(rows[ordinary.id]) is False


@pytest.mark.parametrize('severity', ['info', 'blocking'])
async def test_the_promote_mints_a_one_member_l2_and_leaves_the_residue_pending(served, recipe, severity):
    base_url, queue = served
    residue = _seed_residue(queue, _PARENT, severity=severity)
    row = (await _drain(base_url))[residue.id]

    result = await _promote(base_url, recipe, row)

    assert 'error' not in result, result
    assert result['status'] == 'created', result
    l2 = queue.get(result['id'])
    assert l2 is not None
    assert (l2.level, l2.status, l2.members, l2.task_id) == (2, 'pending', [residue.id], _PARENT)
    still = queue.get(residue.id)
    assert still is not None
    assert (still.level, still.status) == (1, 'pending')


async def test_two_parents_get_two_l2s(served, recipe):
    base_url, queue = served
    first, second = _seed_residue(queue, _PARENT), _seed_residue(queue, _OTHER_PARENT)
    rows = await _drain(base_url)

    first_l2 = await _promote(base_url, recipe, rows[first.id])
    second_l2 = await _promote(base_url, recipe, rows[second.id])

    assert (first_l2.get('status'), second_l2.get('status')) == ('created', 'created'), (first_l2, second_l2)
    assert first_l2['id'] != second_l2['id']
    for result, residue in ((first_l2, first), (second_l2, second)):
        l2 = queue.get(result['id'])
        assert l2 is not None
        assert l2.members == [residue.id]
