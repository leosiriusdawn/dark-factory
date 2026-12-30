"""The whole-tree guard family's membership: a test module enrols by carrying a module-level ``pytest.mark.whole_tree_guard``.

Task-role verify runs the touched tests plus this family
(``orchestrator/src/orchestrator/verify_plan.py::whole_tree_guard_family``), so
a member runs on every production diff in its leg, whatever the diff touches:
it reads the repository beyond its own imports, and its outcome can change on a
diff it does not import.  Enrolment sets no timeout.  A member that sweeps a
tree carries the sweep ceiling as well, by need:
``shared/src/shared/testing_ceiling_anchors.py::WHOLE_TREE_SCAN_TEST_TIMEOUT``.

Pure stdlib plus ``shared.pytest_mark_grammar``, which owns the reading of
``pytestmark`` syntax.  Nothing here raises.
"""

from __future__ import annotations

import ast
import hashlib

from shared.pytest_mark_grammar import marker_name, pytestmark_elements

__all__ = [
    'WHOLE_TREE_GUARD_MARKER',
    'is_whole_tree_guard_ast',
    'is_whole_tree_guard_module',
]

#: The module-level marker that enrols a test module in the family.
WHOLE_TREE_GUARD_MARKER = 'whole_tree_guard'

_MAX_REMEMBERED_VERDICTS = 4096
#: Verdict by content digest. Unlocked: each dict operation is atomic, and threads that miss together agree.
_VERDICT_BY_DIGEST: dict[bytes, bool] = {}


def _parse(source: str | None) -> ast.Module | None:
    if not source:
        return None
    try:
        return ast.parse(source)
    except (SyntaxError, ValueError):
        return None


def _names_the_enrolment_marker(element: ast.expr) -> bool:
    if marker_name(element) == WHOLE_TREE_GUARD_MARKER:
        return True
    bare = element.func if isinstance(element, ast.Call) else element
    return (
        isinstance(bare, ast.Attribute)
        and bare.attr == WHOLE_TREE_GUARD_MARKER
        and isinstance(bare.value, ast.Name)
        and bare.value.id == 'mark'
    )


def is_whole_tree_guard_ast(tree: ast.Module) -> bool:
    """True iff the parsed module *tree*'s module-level ``pytestmark`` carries the enrolment marker.

    Both ``pytest.mark.whole_tree_guard`` and the ``from pytest import mark``
    spelling ``mark.whole_tree_guard`` count; a marker on a class or function
    does not.
    """
    return any(_names_the_enrolment_marker(element) for element in pytestmark_elements(tree.body))


def is_whole_tree_guard_module(source: str | None) -> bool:
    """:func:`is_whole_tree_guard_ast` over module *source*; unparseable or absent source is no member.

    The verdict is remembered by content, so a process parses an unchanged module once.
    """
    if not source or WHOLE_TREE_GUARD_MARKER not in source:
        return False
    digest = hashlib.sha256(source.encode('utf-8', 'surrogatepass')).digest()
    verdict = _VERDICT_BY_DIGEST.get(digest)
    if verdict is None:
        tree = _parse(source)
        verdict = tree is not None and is_whole_tree_guard_ast(tree)
        if len(_VERDICT_BY_DIGEST) >= _MAX_REMEMBERED_VERDICTS:
            _VERDICT_BY_DIGEST.clear()
        _VERDICT_BY_DIGEST[digest] = verdict
    return verdict
